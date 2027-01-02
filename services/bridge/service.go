package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"dipl/bridge/pb"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/livekit/protocol/auth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func validUUID(s string) bool {
	u, err := uuid.Parse(s)
	return err == nil && u != uuid.Nil && s == u.String()
}

func validRef(r *pb.LinkRef) bool {
	return idPattern.MatchString(r.GetMeetingId()) && validUUID(r.LinkId) && validUUID(r.InstanceId)
}

// Compare endpoints, not URL paths or schemes. DNS aliases belong to the registry.
func endpoint(raw string, local bool) (string, bool) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(raw, "?#") ||
		u.Scheme != "wss" && !(local && u.Scheme == "ws") || strings.HasSuffix(u.Host, ":") {
		return "", false
	}
	port := 443
	if u.Scheme == "ws" {
		port = 80
	}
	if u.Port() != "" {
		port, err = strconv.Atoi(u.Port())
		if err != nil || port < 1 || port > 65535 {
			return "", false
		}
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if addr, err := netip.ParseAddr(host); err == nil {
		host = addr.Unmap().String()
	} else if host == "" || strings.Contains(host, ":") {
		return "", false
	}
	return host + ":" + strconv.Itoa(port), true
}

type bridgeClaims struct {
	jwt.RegisteredClaims
	auth.ClaimGrants
	Network json.RawMessage `json:"vks_network"`
}

// The destination SFU verifies the signature; Bridge has no signing keys.
func tokenNetwork(raw, node string, ref *pb.LinkRef) (string, bool) {
	var c bridgeClaims
	t, _, err := jwt.NewParser().ParseUnverified(raw, &c)
	if err != nil || len(t.Signature) == 0 || t.Method == jwt.SigningMethodNone ||
		jwt.NewValidator(jwt.WithExpirationRequired()).Validate(&c) != nil {
		return "", false
	}
	v := c.Video
	_, session := c.Attributes["vks_session_id"]
	if c.Subject != "bridge:"+node || c.Attributes["vks_link_id"] != ref.LinkId || session ||
		c.Kind != "" && !strings.EqualFold(c.Kind, "standard") || v == nil || !v.RoomJoin || v.Room != ref.MeetingId ||
		!v.GetCanPublish() || !v.GetCanSubscribe() || v.GetCanPublishData() || v.GetCanUpdateOwnMetadata() ||
		v.Hidden || v.Recorder || len(v.CanPublishSources) != 0 {
		return "", false
	}
	var network string
	if json.Unmarshal(c.Network, &network) != nil || network != "internal" && network != "local" {
		network = "external"
	}
	return network, true
}

type runLink func(ctx context.Context, spec linkSpec, connected func(), fail func(error))

type linkSpec struct {
	meeting, linkID, node, remoteNode                     string
	localURL, remoteURL, localToken, remoteToken, network string
}

type attempt struct{ meeting, id string }

type link struct {
	key                            attempt
	remoteNode, remoteURL, network string
	expires                        int64
	state                          pb.State
	cancel                         context.CancelFunc
	timer                          *time.Timer
	started, done                  chan struct{}
	startErr                       error // immutable once started closes
}

type service struct {
	pb.UnimplementedBridgeServiceServer
	node, instance, localURL, localEndpoint string
	run                                     runLink
	mu                                      sync.Mutex
	ready                                   bool
	links                                   map[string]*link
	finished                                map[attempt]time.Time
}

func newService(node, localURL string, run runLink) *service {
	host, _ := endpoint(localURL, true)
	return &service{node: node, instance: uuid.NewString(), localURL: localURL, localEndpoint: host, run: run,
		links: make(map[string]*link), finished: make(map[attempt]time.Time)}
}

func (s *service) setReady(v bool) {
	s.mu.Lock()
	s.ready = v
	s.mu.Unlock()
}

func (s *service) snapshot(l *link, state pb.State) *pb.Link {
	return &pb.Link{Ref: &pb.LinkRef{MeetingId: l.key.meeting, LinkId: l.key.id, InstanceId: s.instance}, RemoteNodeId: l.remoteNode, State: state}
}

func (s *service) Inspect(_ context.Context, r *pb.InspectRequest) (*pb.InspectResponse, error) {
	meeting := r.GetMeetingId()
	if meeting != "" && !idPattern.MatchString(meeting) {
		return nil, status.Error(codes.InvalidArgument, "invalid meeting_id")
	}
	result := &pb.InspectResponse{NodeId: s.node, InstanceId: s.instance}
	s.mu.Lock()
	defer s.mu.Unlock()
	if meeting == "" {
		for _, l := range s.links {
			result.Links = append(result.Links, s.snapshot(l, l.state))
		}
	} else if l := s.links[meeting]; l != nil {
		result.Links = []*pb.Link{s.snapshot(l, l.state)}
	}
	return result, nil
}

func (s *service) Start(ctx context.Context, r *pb.StartRequest) (*pb.Link, error) {
	ref := r.GetRef()
	host, ok := endpoint(r.GetRemoteUrl(), false)
	if !ok || !validRef(ref) || !idPattern.MatchString(r.RemoteNodeId) {
		return nil, status.Error(codes.InvalidArgument, "invalid link or remote endpoint")
	}
	if ref.InstanceId != s.instance || r.RemoteNodeId == s.node || host == s.localEndpoint {
		return nil, status.Error(codes.FailedPrecondition, "stale instance or self connection")
	}
	local, ok := tokenNetwork(r.LocalToken, s.node, ref)
	network, valid := tokenNetwork(r.RemoteToken, s.node, ref)
	if !ok || !valid || local != "local" || network == "local" {
		return nil, status.Error(codes.InvalidArgument, "invalid bridge grants")
	}
	l, err := s.reserve(r, network)
	if err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-l.started:
		if l.startErr != nil {
			return nil, l.startErr
		}
		return s.snapshot(l, pb.State_STATE_CONNECTED), nil
	}
}

func (s *service) reserve(r *pb.StartRequest, network string) (*link, error) {
	key := attempt{r.Ref.MeetingId, r.Ref.LinkId}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ready {
		return nil, status.Error(codes.Unavailable, "not accepting links")
	}
	now := time.Now()
	if now.Before(s.finished[key]) {
		return nil, status.Error(codes.FailedPrecondition, "attempt ended")
	}
	if l := s.links[key.meeting]; l != nil {
		if l.key != key {
			return nil, status.Error(codes.AlreadyExists, "meeting occupied")
		}
		if l.state == pb.State_STATE_STOPPING || l.remoteNode != r.RemoteNodeId || l.remoteURL != r.RemoteUrl || l.network != network {
			return nil, status.Error(codes.FailedPrecondition, "attempt stopping or destination changed")
		}
		return l, nil
	}
	if r.ExpiresAtUnix <= now.Unix() || r.ExpiresAtUnix > now.Unix()+60 {
		return nil, status.Error(codes.FailedPrecondition, "outside admission window")
	}
	ctx, cancel := context.WithCancel(context.Background())
	l := &link{key: key, remoteNode: r.RemoteNodeId, remoteURL: r.RemoteUrl, network: network, expires: r.ExpiresAtUnix,
		state: pb.State_STATE_STARTING, cancel: cancel, started: make(chan struct{}), done: make(chan struct{})}
	s.links[key.meeting] = l
	l.timer = time.AfterFunc(20*time.Second, func() { s.stop(l, codes.DeadlineExceeded, "startup timed out") })
	spec := linkSpec{meeting: key.meeting, linkID: key.id, node: s.node, remoteNode: l.remoteNode, localURL: s.localURL, remoteURL: l.remoteURL,
		localToken: r.LocalToken, remoteToken: r.RemoteToken, network: network}
	go s.execute(ctx, l, spec)
	return l, nil
}

func (s *service) execute(ctx context.Context, l *link, spec linkSpec) {
	connected := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.links[l.key.meeting] == l && l.state == pb.State_STATE_STARTING {
			l.timer.Stop()
			l.state = pb.State_STATE_CONNECTED
			close(l.started)
		}
	}
	fail := func(err error) {
		if status.Code(err) == codes.ResourceExhausted || errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) || errors.Is(err, syscall.ENOMEM) || errors.Is(err, syscall.ENOBUFS) || errors.Is(err, syscall.EADDRNOTAVAIL) {
			s.stop(l, codes.ResourceExhausted, "local resources exhausted")
			return
		}
		var reason linkFailure
		if !errors.As(err, &reason) {
			reason = "transport failed"
		}
		s.stop(l, codes.Unavailable, string(reason))
	}
	s.run(ctx, spec, connected, fail)
	s.stop(l, codes.Unavailable, "transport exited")
	s.mu.Lock()
	if s.links[l.key.meeting] == l {
		delete(s.links, l.key.meeting)
		s.remember(l.key)
	}
	s.mu.Unlock()
	close(l.done)
}

// Only fixed, locally defined reasons may reach logs or RPC responses.
type linkFailure string

func (f linkFailure) Error() string { return string(f) }

func (s *service) stop(l *link, code codes.Code, reason string) {
	s.mu.Lock()
	if s.links[l.key.meeting] != l || l.state == pb.State_STATE_STOPPING || code == codes.DeadlineExceeded && l.state != pb.State_STATE_STARTING {
		s.mu.Unlock()
		return
	}
	l.timer.Stop()
	if l.state == pb.State_STATE_STARTING {
		l.startErr = status.Error(code, reason)
		close(l.started)
	}
	l.state = pb.State_STATE_STOPPING
	s.mu.Unlock()
	l.cancel()
	log.Printf("meeting=%s link=%s remote=%s: %s", l.key.meeting, l.key.id, l.remoteNode, reason)
}

// Caller holds mu. A repeated Stop extends the guard, never shortens it.
func (s *service) remember(key attempt) {
	until := time.Now().Add(time.Minute)
	s.finished[key] = until
	time.AfterFunc(time.Minute, func() {
		s.mu.Lock()
		if s.finished[key] == until {
			delete(s.finished, key)
		}
		s.mu.Unlock()
	})
}

func (s *service) Stop(ctx context.Context, r *pb.StopRequest) (*pb.StopResponse, error) {
	ref := r.GetRef()
	if !validRef(ref) {
		return nil, status.Error(codes.InvalidArgument, "invalid ref")
	}
	if ref.InstanceId != s.instance {
		return nil, status.Error(codes.FailedPrecondition, "stale instance")
	}
	s.mu.Lock()
	l := s.links[ref.MeetingId]
	if l == nil {
		s.remember(attempt{ref.MeetingId, ref.LinkId})
	}
	s.mu.Unlock()
	if l != nil {
		if l.key.id != ref.LinkId {
			return nil, status.Error(codes.FailedPrecondition, "different link owns meeting")
		}
		s.stop(l, codes.Canceled, "stopped")
		select {
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-l.done:
		}
	}
	return &pb.StopResponse{}, nil
}

func (s *service) shutdown() {
	s.mu.Lock()
	s.ready = false
	links := make([]*link, 0, len(s.links))
	for _, l := range s.links {
		links = append(links, l)
	}
	s.mu.Unlock()
	for _, l := range links {
		s.stop(l, codes.Canceled, "shutdown")
	}
	for _, l := range links {
		<-l.done
	}
}
