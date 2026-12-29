package signaling

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"dipl/api/internal/identifier"
	"dipl/api/internal/meetings"
	"dipl/api/internal/routing"
	"dipl/api/internal/tokens"
	"github.com/gorilla/websocket"
)

type Registry interface {
	Resource(string) (routing.Resource, bool)
	Resources() map[string]routing.Resource
	Validate(context.Context, string, routing.Node) error
}

type sessionRepository interface {
	Check(context.Context, meetings.SessionRequest) (meetings.Session, error)
	Claim(context.Context, meetings.SessionRequest) (*meetings.Attempt, error)
}
type relayAttempt interface {
	Bind(context.Context, string) error
	Check(context.Context) error
	Abort(context.Context) error
}

type Proxy struct {
	registry Registry
	keys     map[string]tokens.LiveKitKey
	sessions sessionRepository
	upgrader websocket.Upgrader
	dialer   websocket.Dialer
	http     *http.Client
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	closed   bool
	requests sync.WaitGroup
}

// New accepts only operator-configured destinations; neither JWTs nor telemetry
// can supply a host. No request URLs or tokens are logged by this handler.
func New(registry Registry, keys map[string]tokens.LiveKitKey, sessions *meetings.SessionStore, allowedOrigins []string) (*Proxy, error) {
	if registry == nil || sessions == nil {
		return nil, errors.New("missing signaling dependencies")
	}
	for id, r := range registry.Resources() {
		if !identifier.Valid(id) {
			return nil, errors.New("invalid signaling resource")
		}
		if _, err := trustedURL(r.SignalingURL, "/rtc"); err != nil {
			return nil, err
		}
		if keys[id].APIKey == "" || len(keys[id].Secret) == 0 {
			return nil, errors.New("missing signaling key")
		}
	}
	origins := make(map[string]bool, len(allowedOrigins))
	for _, o := range allowedOrigins {
		u, err := url.Parse(o)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, errors.New("invalid signaling origin")
		}
		origins[o] = true
	}
	p := &Proxy{registry: registry, keys: keys, sessions: sessions}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.upgrader = websocket.Upgrader{ReadBufferSize: 4096, WriteBufferSize: 4096, HandshakeTimeout: 10 * time.Second, CheckOrigin: func(r *http.Request) bool { o := r.Header.Get("Origin"); return o == "" || origins[o] }, Error: func(w http.ResponseWriter, _ *http.Request, status int, _ error) { reject(w, status) }}
	p.dialer = websocket.Dialer{HandshakeTimeout: 10 * time.Second, ReadBufferSize: 4096, WriteBufferSize: 4096}
	p.http = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{Proxy: nil, MaxIdleConns: 32, MaxIdleConnsPerHost: 8, IdleConnTimeout: 90 * time.Second}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return p, nil
}

// Close fences new requests, cancels and joins all hijacked signaling sessions,
// and waits for exact transport cleanup before returning.
func (p *Proxy) Close() error {
	p.mu.Lock()
	p.closed = true
	p.cancel()
	p.mu.Unlock()
	p.requests.Wait()
	p.http.CloseIdleConnections()
	return nil
}

func trustedURL(raw, path string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid signaling destination")
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	case "ws", "wss":
	default:
		return nil, errors.New("invalid signaling destination")
	}
	u.Path = strings.TrimRight(u.Path, "/") + path
	u.RawPath = ""
	return u, nil
}

func reject(w http.ResponseWriter, status int) {
	w.Header().Set("Cache-Control", "no-store")
	http.Error(w, http.StatusText(status), status)
}

func identityMatches(c tokens.HumanClaims, s meetings.Session) bool {
	yes := func(v bool) string {
		if v {
			return "true"
		}
		return "false"
	}
	i := s.Identity
	return c.Name == i.Name && c.Attributes["vks_is_host"] == yes(i.IsHost) && c.Attributes["vks_default_microphone"] == yes(i.DefaultMicrophone) && c.Attributes["vks_default_camera"] == yes(i.DefaultCamera) && c.Attributes["vks_default_screen"] == yes(i.DefaultScreen)
}

func (p *Proxy) check(ctx context.Context, node string, c tokens.HumanClaims, req meetings.SessionRequest) error {
	if err := p.registry.Validate(ctx, c.Room(), routing.Node{ID: node, RootID: c.RootID(), RootStartedAt: c.RootStartedAt(), BridgeSession: c.BridgeSession()}); err != nil {
		return err
	}
	s, err := p.sessions.Check(ctx, req)
	if err != nil {
		return err
	}
	if !identityMatches(c, s) {
		return tokens.ErrSignalingToken
	}
	return nil
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		reject(w, http.StatusServiceUnavailable)
		return
	}
	p.requests.Add(1)
	p.mu.Unlock()
	defer p.requests.Done()
	requestCtx, requestCancel := context.WithCancel(r.Context())
	defer requestCancel()
	stopShutdown := context.AfterFunc(p.ctx, requestCancel)
	defer stopShutdown()
	r = r.WithContext(requestCtx)
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet {
		reject(w, http.StatusMethodNotAllowed)
		return
	}
	if len(r.URL.RawQuery) > 1<<20 || r.ContentLength > 0 {
		reject(w, http.StatusBadRequest)
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/signal/"), "/")
	if !strings.HasPrefix(r.URL.Path, "/signal/") || len(parts) < 2 || !identifier.Valid(parts[0]) {
		reject(w, http.StatusNotFound)
		return
	}
	node := parts[0]
	path := "/" + strings.Join(parts[1:], "/")
	validate := false
	v1 := false
	switch path {
	case "/rtc":
	case "/rtc/v1":
		v1 = true
	case "/rtc/validate":
		validate = true
	case "/rtc/v1/validate":
		validate = true
		v1 = true
	default:
		reject(w, http.StatusNotFound)
		return
	}
	resource, ok := p.registry.Resource(node)
	if !ok {
		reject(w, http.StatusNotFound)
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		reject(w, http.StatusBadRequest)
		return
	}
	params, err := parseConnect(q, v1)
	if err != nil {
		reject(w, http.StatusBadRequest)
		return
	}
	// An Authorization header may be used by non-browser SDKs, but never together
	// with a query credential and never ambiguously.
	if values := r.Header.Values("Authorization"); len(values) > 0 {
		if _, queryBearer := q["access_token"]; len(values) != 1 || queryBearer || !strings.HasPrefix(values[0], "Bearer ") || strings.ContainsAny(strings.TrimPrefix(values[0], "Bearer "), " \t\r\n") {
			reject(w, http.StatusUnauthorized)
			return
		}
		params.token = strings.TrimPrefix(values[0], "Bearer ")
	}
	claims, err := p.keys[node].VerifyHuman(params.token)
	if err != nil {
		reject(w, http.StatusUnauthorized)
		return
	}
	if params.sid != "" && (!strings.HasPrefix(params.sid, "PA_") || !identifier.Valid(params.sid)) {
		reject(w, http.StatusBadRequest)
		return
	}
	req := meetings.SessionRequest{MeetingID: claims.Room(), UserID: claims.Subject, SessionID: claims.SessionID(), NodeID: node, RootID: claims.RootID(), RootStartedAt: claims.RootStartedAt(), BridgeSession: claims.BridgeSession(), SID: params.sid, Reconnect: params.reconnect, TokenExpiresAt: claims.ExpiresAt.Time}
	if err = p.check(r.Context(), node, claims, req); err != nil {
		reject(w, http.StatusForbidden)
		return
	}
	upstream, err := trustedURL(resource.SignalingURL, path)
	if err != nil {
		reject(w, http.StatusServiceUnavailable)
		return
	}
	// The signed bearer is carried in a header on the private hop, not a URL.
	q.Del("access_token")
	upstream.RawQuery = q.Encode()
	header := http.Header{"Authorization": []string{"Bearer " + params.token}}
	if validate {
		p.validate(w, r, upstream, header)
		return
	}
	if !websocket.IsWebSocketUpgrade(r) {
		reject(w, http.StatusBadRequest)
		return
	}
	if !p.upgrader.CheckOrigin(r) {
		reject(w, http.StatusForbidden)
		return
	}
	attempt, err := p.sessions.Claim(r.Context(), req)
	if err != nil {
		reject(w, http.StatusConflict)
		return
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = attempt.Finish(ctx)
	}()
	ctx, cancel := context.WithCancel(attempt.Context())
	defer cancel()
	stopRequest := context.AfterFunc(r.Context(), cancel)
	defer stopRequest()
	// Claim may wait for an old transport's exact-close barrier. Recheck after
	// that wait so an expired token or replaced route never opens an upstream.
	if _, err = p.keys[node].VerifyHuman(params.token); err == nil {
		err = p.check(ctx, node, claims, req)
	}
	if err != nil {
		reject(w, http.StatusForbidden)
		return
	}
	upstreamConn, response, err := p.dialer.DialContext(ctx, upstream.String(), header)
	if response != nil && response.Body != nil {
		response.Body.Close()
	}
	if err != nil {
		reject(w, http.StatusBadGateway)
		return
	}
	stopUpstream := context.AfterFunc(ctx, func() { upstreamConn.Close() })
	defer stopUpstream()
	upstreamConn.SetReadLimit(maxFrame)
	_ = upstreamConn.SetReadDeadline(time.Now().Add(10 * time.Second))
	_ = upstreamConn.SetWriteDeadline(time.Time{})
	downstream, err := p.upgrader.Upgrade(w, r, nil)
	if err != nil {
		upstreamConn.Close()
		return
	}
	downstream.SetReadLimit(maxFrame)
	_ = downstream.SetReadDeadline(time.Time{})
	_ = downstream.SetWriteDeadline(time.Time{})
	p.relay(ctx, cancel, downstream, upstreamConn, attempt, node, claims, req)
}

func (p *Proxy) validate(w http.ResponseWriter, r *http.Request, u *url.URL, h http.Header) {
	if u.Scheme == "wss" {
		u.Scheme = "https"
	} else {
		u.Scheme = "http"
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, u.String(), nil)
	if err != nil {
		reject(w, http.StatusBadGateway)
		return
	}
	req.Header = h
	res, err := p.http.Do(req)
	if err != nil {
		reject(w, http.StatusBadGateway)
		return
	}
	defer res.Body.Close()
	// Never reflect upstream redirect locations, error messages, addresses or JWTs.
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		reject(w, http.StatusForbidden)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (p *Proxy) relay(ctx context.Context, cancel context.CancelFunc, client, server *websocket.Conn, attempt relayAttempt, node string, claims tokens.HumanClaims, req meetings.SessionRequest) {
	var workers sync.WaitGroup
	stop := context.AfterFunc(ctx, func() { client.Close(); server.Close() })
	defer stop()
	defer client.Close()
	defer server.Close()
	var protocolFailure bool
	// Control frames use WriteControl, which gorilla permits concurrently with a
	// data writer. Each destination otherwise has precisely one writer.
	controls := func(src, dst *websocket.Conn) {
		src.SetPingHandler(func(s string) error {
			return dst.WriteControl(websocket.PingMessage, []byte(s), time.Now().Add(5*time.Second))
		})
		src.SetPongHandler(func(s string) error {
			return dst.WriteControl(websocket.PongMessage, []byte(s), time.Now().Add(5*time.Second))
		})
		src.SetCloseHandler(func(code int, _ string) error {
			return dst.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second))
		})
	}
	controls(client, server)
	controls(server, client)
	workers.Add(1)
	go func() {
		defer workers.Done()
		defer cancel()
		var buffer [4096]byte
		for {
			kind, reader, err := client.NextReader()
			if err != nil {
				return
			}
			_ = server.SetWriteDeadline(time.Now().Add(10 * time.Second))
			writer, err := server.NextWriter(kind)
			if err != nil {
				return
			}
			_, copyErr := io.CopyBuffer(writer, reader, buffer[:])
			closeErr := writer.Close()
			if copyErr != nil || closeErr != nil {
				return
			}
		}
	}()
	bound := req.Reconnect
	for {
		kind, b, err := server.ReadMessage()
		if err != nil {
			break
		}
		event, err := parseSignal(kind, b)
		if err != nil || event.denied {
			slog.Warn("signaling upstream rejected", "reason", "invalid_frame_or_migration")
			protocolFailure = true
			break
		}
		if event.joined {
			if event.sid == "" || !strings.HasPrefix(event.sid, "PA_") || !identifier.Valid(event.sid) || event.user != claims.Subject || event.room != claims.Room() || (req.Reconnect && event.sid != req.SID) {
				slog.Warn("signaling upstream rejected", "reason", "join_binding_mismatch")
				protocolFailure = true
				break
			}
			if bound && !req.Reconnect {
				protocolFailure = true
				break
			}
			if err = attempt.Bind(ctx, event.sid); err != nil {
				slog.Warn("signaling upstream rejected", "reason", "session_bind_failed")
				protocolFailure = true
				break
			}
			bound = true
			_ = server.SetReadDeadline(time.Time{})
		}
		if event.resumed {
			if !req.Reconnect {
				protocolFailure = true
				break
			}
			_ = server.SetReadDeadline(time.Time{})
		}
		if event.refresh != "" {
			refreshed, e := p.keys[node].VerifyHuman(event.refresh)
			if e != nil {
				slog.Warn("signaling upstream rejected", "reason", "invalid_refresh_credentials")
				protocolFailure = true
				break
			}
			if !claims.SameAdmission(refreshed) {
				slog.Warn("signaling upstream rejected", "reason", "refresh_admission_changed",
					"subject_changed", claims.Subject != refreshed.Subject,
					"room_changed", claims.Room() != refreshed.Room(),
					"name_changed", claims.Name != refreshed.Name,
					"attribute_count_changed", len(claims.Attributes) != len(refreshed.Attributes),
					"session_changed", claims.SessionID() != refreshed.SessionID(),
					"root_changed", claims.RootID() != refreshed.RootID(),
					"root_epoch_changed", claims.Attributes["vks_root_started_at"] != refreshed.Attributes["vks_root_started_at"],
					"bridge_changed", claims.BridgeSession() != refreshed.BridgeSession(),
					"role_changed", claims.Attributes["vks_is_host"] != refreshed.Attributes["vks_is_host"],
					"microphone_default_changed", claims.Attributes["vks_default_microphone"] != refreshed.Attributes["vks_default_microphone"],
					"camera_default_changed", claims.Attributes["vks_default_camera"] != refreshed.Attributes["vks_default_camera"],
					"screen_default_changed", claims.Attributes["vks_default_screen"] != refreshed.Attributes["vks_default_screen"])
				protocolFailure = true
				break
			}
			refreshedRequest := req
			refreshedRequest.TokenExpiresAt = refreshed.ExpiresAt.Time
			if e = p.check(ctx, node, refreshed, refreshedRequest); e != nil {
				slog.Warn("signaling upstream rejected", "reason", "refresh_session_invalid")
				protocolFailure = true
				break
			}
		}
		if !bound && !event.joined { // No signaling may escape before SID ownership is established.
			protocolFailure = true
			break
		}
		if event.joined || event.resumed {
			if err = attempt.Check(ctx); err != nil {
				slog.Warn("signaling upstream rejected", "reason", "session_no_longer_current")
				protocolFailure = true
				break
			}
		}
		_ = client.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if client.WriteMessage(kind, b) != nil {
			break
		}
	}
	cancel()
	client.Close()
	server.Close()
	workers.Wait()
	if protocolFailure || p.ctx.Err() != nil {
		cleanup, c := context.WithTimeout(context.Background(), 15*time.Second)
		defer c()
		_ = attempt.Abort(cleanup)
	}
}
