package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"dipl/bridge/pb"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const serviceTestNode = "mr_local"
const serviceTestURL = "ws://local.example:7880"

type serviceTestAttempt struct {
	spec      linkSpec
	connected func()
	fail      func(error)
	canceled  chan struct{}
	release   chan struct{}
	once      sync.Once
}

func (a *serviceTestAttempt) finish() { a.once.Do(func() { close(a.release) }) }

type serviceTestRunner struct {
	attempts chan *serviceTestAttempt
	calls    atomic.Int32
	hold     bool
}

func (r *serviceTestRunner) run(ctx context.Context, spec linkSpec, connected func(), fail func(error)) {
	a := &serviceTestAttempt{spec: spec, connected: connected, fail: fail,
		canceled: make(chan struct{}), release: make(chan struct{})}
	r.calls.Add(1)
	r.attempts <- a
	<-ctx.Done()
	close(a.canceled)
	if r.hold {
		<-a.release
	}
}

func serviceTestNew(t *testing.T, hold bool) (*service, *serviceTestRunner, string) {
	t.Helper()
	r := &serviceTestRunner{attempts: make(chan *serviceTestAttempt, 16), hold: hold}
	s := newService(serviceTestNode, serviceTestURL, r.run)
	s.setReady(true)
	view := serviceTestInspect(t, s, "")
	if view.NodeId != serviceTestNode {
		t.Fatalf("Inspect node = %q", view.NodeId)
	}
	id, err := uuid.Parse(view.InstanceId)
	if err != nil || id == uuid.Nil || id.String() != view.InstanceId {
		t.Fatalf("Inspect returned noncanonical instance UUID %q", view.InstanceId)
	}
	return s, r, view.InstanceId
}

func serviceTestClaims(req *pb.StartRequest, network string) jwt.MapClaims {
	return jwt.MapClaims{
		"sub":  "bridge:" + serviceTestNode,
		"exp":  time.Now().Add(time.Hour).Unix(),
		"nbf":  time.Now().Add(-time.Minute).Unix(),
		"iat":  time.Now().Unix(),
		"kind": "standard",
		"video": map[string]any{"room": req.Ref.MeetingId, "roomJoin": true,
			"canPublish": true, "canSubscribe": true, "canPublishData": false,
			"canUpdateOwnMetadata": false},
		"attributes":  map[string]any{"vks_link_id": req.Ref.LinkId},
		"vks_network": network,
	}
}

func serviceTestSign(t *testing.T, claims jwt.MapClaims, key string) string {
	t.Helper()
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(key))
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func serviceTestRequest(t *testing.T, instance, meeting string) *pb.StartRequest {
	t.Helper()
	req := &pb.StartRequest{
		Ref:          &pb.LinkRef{MeetingId: meeting, LinkId: uuid.NewString(), InstanceId: instance},
		RemoteNodeId: "mr_remote", RemoteUrl: "wss://remote.example:7880",
		ExpiresAtUnix: time.Now().Add(time.Minute).Unix(),
	}
	req.LocalToken = serviceTestSign(t, serviceTestClaims(req, "local"), "local-signing-key")
	req.RemoteToken = serviceTestSign(t, serviceTestClaims(req, "internal"), "remote-signing-key")
	return req
}

func serviceTestClone(req *pb.StartRequest) *pb.StartRequest {
	return proto.Clone(req).(*pb.StartRequest)
}

func serviceTestCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("RPC code = %s, want %s (error: %v)", got, want, err)
	}
}

func serviceTestInspect(t *testing.T, s *service, meeting string) *pb.InspectResponse {
	t.Helper()
	view, err := s.Inspect(context.Background(), &pb.InspectRequest{MeetingId: meeting})
	serviceTestCode(t, err, codes.OK)
	return view
}

func serviceTestState(t *testing.T, s *service, req *pb.StartRequest, want pb.State) {
	t.Helper()
	view := serviceTestInspect(t, s, req.Ref.MeetingId)
	if len(view.Links) != 1 {
		t.Fatalf("Inspect(%q) returned %d links, want one", req.Ref.MeetingId, len(view.Links))
	}
	link := view.Links[0]
	if !proto.Equal(link.Ref, req.Ref) || link.RemoteNodeId != req.RemoteNodeId || link.State != want {
		t.Fatalf("Inspect link = %v, want ref %v, node %q, state %s", link, req.Ref, req.RemoteNodeId, want)
	}
}

type serviceTestStartResult struct {
	link *pb.Link
	err  error
}

func serviceTestStart(s *service, ctx context.Context, req *pb.StartRequest) <-chan serviceTestStartResult {
	result := make(chan serviceTestStartResult, 1)
	go func() {
		link, err := s.Start(ctx, req)
		result <- serviceTestStartResult{link: link, err: err}
	}()
	return result
}

func serviceTestStop(s *service, ctx context.Context, ref *pb.LinkRef) <-chan error {
	result := make(chan error, 1)
	go func() {
		_, err := s.Stop(ctx, &pb.StopRequest{Ref: ref})
		result <- err
	}()
	return result
}

func serviceTestPending[T any](t *testing.T, result <-chan T) {
	t.Helper()
	synctest.Wait()
	select {
	case <-result:
		t.Fatal("RPC returned before its lifecycle operation completed")
	default:
	}
}

func serviceTestConnected(t *testing.T, result <-chan serviceTestStartResult, req *pb.StartRequest) *pb.Link {
	t.Helper()
	got := <-result
	serviceTestCode(t, got.err, codes.OK)
	if got.link == nil || !proto.Equal(got.link.Ref, req.Ref) || got.link.RemoteNodeId != req.RemoteNodeId || got.link.State != pb.State_STATE_CONNECTED {
		t.Fatalf("Start returned %v, want connected %v", got.link, req.Ref)
	}
	return got.link
}

func TestServiceRequestValidation(t *testing.T) {
	tests := []struct {
		name string
		edit func(*pb.StartRequest)
		code codes.Code
	}{
		{"missing ref", func(r *pb.StartRequest) { r.Ref = nil }, codes.InvalidArgument},
		{"empty meeting", func(r *pb.StartRequest) { r.Ref.MeetingId = "" }, codes.InvalidArgument},
		{"invalid meeting", func(r *pb.StartRequest) { r.Ref.MeetingId = "meeting/x" }, codes.InvalidArgument},
		{"long meeting", func(r *pb.StartRequest) { r.Ref.MeetingId = strings.Repeat("a", 129) }, codes.InvalidArgument},
		{"empty link", func(r *pb.StartRequest) { r.Ref.LinkId = "" }, codes.InvalidArgument},
		{"nil link UUID", func(r *pb.StartRequest) { r.Ref.LinkId = uuid.Nil.String() }, codes.InvalidArgument},
		{"noncanonical link UUID", func(r *pb.StartRequest) { r.Ref.LinkId = strings.ReplaceAll(r.Ref.LinkId, "-", "") }, codes.InvalidArgument},
		{"uppercase link UUID", func(r *pb.StartRequest) { r.Ref.LinkId = "ABCDEFAB-CDEF-4ABC-8DEF-ABCDEFABCDEF" }, codes.InvalidArgument},
		{"empty instance", func(r *pb.StartRequest) { r.Ref.InstanceId = "" }, codes.InvalidArgument},
		{"nil instance UUID", func(r *pb.StartRequest) { r.Ref.InstanceId = uuid.Nil.String() }, codes.InvalidArgument},
		{"invalid instance UUID", func(r *pb.StartRequest) { r.Ref.InstanceId = "not-a-uuid" }, codes.InvalidArgument},
		{"old instance", func(r *pb.StartRequest) { r.Ref.InstanceId = uuid.NewString() }, codes.FailedPrecondition},
		{"empty remote node", func(r *pb.StartRequest) { r.RemoteNodeId = "" }, codes.InvalidArgument},
		{"invalid remote node", func(r *pb.StartRequest) { r.RemoteNodeId = "bridge:other" }, codes.InvalidArgument},
		{"long remote node", func(r *pb.StartRequest) { r.RemoteNodeId = strings.Repeat("a", 129) }, codes.InvalidArgument},
		{"same node", func(r *pb.StartRequest) { r.RemoteNodeId = serviceTestNode }, codes.FailedPrecondition},
		{"missing URL", func(r *pb.StartRequest) { r.RemoteUrl = "" }, codes.InvalidArgument},
		{"relative URL", func(r *pb.StartRequest) { r.RemoteUrl = "/rtc" }, codes.InvalidArgument},
		{"plaintext remote", func(r *pb.StartRequest) { r.RemoteUrl = "ws://remote.example:7880" }, codes.InvalidArgument},
		{"HTTPS remote", func(r *pb.StartRequest) { r.RemoteUrl = "https://remote.example" }, codes.InvalidArgument},
		{"missing host", func(r *pb.StartRequest) { r.RemoteUrl = "wss:///rtc" }, codes.InvalidArgument},
		{"userinfo", func(r *pb.StartRequest) { r.RemoteUrl = "wss://user:password@remote.example" }, codes.InvalidArgument},
		{"query", func(r *pb.StartRequest) { r.RemoteUrl += "?secret=value" }, codes.InvalidArgument},
		{"empty query", func(r *pb.StartRequest) { r.RemoteUrl += "?" }, codes.InvalidArgument},
		{"fragment", func(r *pb.StartRequest) { r.RemoteUrl += "#secret" }, codes.InvalidArgument},
		{"empty fragment", func(r *pb.StartRequest) { r.RemoteUrl += "#" }, codes.InvalidArgument},
		{"zero port", func(r *pb.StartRequest) { r.RemoteUrl = "wss://remote.example:0" }, codes.InvalidArgument},
		{"large port", func(r *pb.StartRequest) { r.RemoteUrl = "wss://remote.example:65536" }, codes.InvalidArgument},
		{"same SFU different scheme", func(r *pb.StartRequest) { r.RemoteUrl = "wss://LOCAL.example:7880/rtc" }, codes.FailedPrecondition},
		{"expired command", func(r *pb.StartRequest) { r.ExpiresAtUnix = time.Now().Unix() - 1 }, codes.FailedPrecondition},
		{"zero command deadline", func(r *pb.StartRequest) { r.ExpiresAtUnix = 0 }, codes.FailedPrecondition},
		{"current command deadline", func(r *pb.StartRequest) { r.ExpiresAtUnix = time.Now().Unix() }, codes.FailedPrecondition},
		{"61 second deadline", func(r *pb.StartRequest) { r.ExpiresAtUnix = time.Now().Unix() + 61 }, codes.FailedPrecondition},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, runner, instance := serviceTestNew(t, false)
				defer s.shutdown()
				req := serviceTestRequest(t, instance, "meeting")
				tc.edit(req)
				// Keep token-bound fields consistent, so this tests the requested field.
				if req.Ref != nil {
					req.LocalToken = serviceTestSign(t, serviceTestClaims(req, "local"), "key")
					req.RemoteToken = serviceTestSign(t, serviceTestClaims(req, "internal"), "key")
				}
				_, err := s.Start(context.Background(), req)
				serviceTestCode(t, err, tc.code)
				if runner.calls.Load() != 0 || len(serviceTestInspect(t, s, "").Links) != 0 {
					t.Fatal("rejected command reserved or launched a link")
				}
			})
		})
	}
}

func TestServiceJWTValidation(t *testing.T) {
	tests := []struct {
		name string
		edit func(jwt.MapClaims)
	}{
		{"missing expiration", func(c jwt.MapClaims) { delete(c, "exp") }},
		{"expired", func(c jwt.MapClaims) { c["exp"] = time.Now().Unix() - 1 }},
		{"expires now", func(c jwt.MapClaims) { c["exp"] = time.Now().Unix() }},
		{"invalid expiration", func(c jwt.MapClaims) { c["exp"] = "tomorrow" }},
		{"not yet valid", func(c jwt.MapClaims) { c["nbf"] = time.Now().Unix() + 1 }},
		{"invalid not before", func(c jwt.MapClaims) { c["nbf"] = "yesterday" }},
		{"missing subject", func(c jwt.MapClaims) { delete(c, "sub") }},
		{"user subject", func(c jwt.MapClaims) { c["sub"] = "alice" }},
		{"other bridge subject", func(c jwt.MapClaims) { c["sub"] = "bridge:mr_remote" }},
		{"missing grant", func(c jwt.MapClaims) { delete(c, "video") }},
		{"wrong grant type", func(c jwt.MapClaims) { c["video"] = "grant" }},
		{"wrong room", func(c jwt.MapClaims) { c["video"].(map[string]any)["room"] = "other" }},
		{"no join", func(c jwt.MapClaims) { c["video"].(map[string]any)["roomJoin"] = false }},
		{"no publish", func(c jwt.MapClaims) { c["video"].(map[string]any)["canPublish"] = false }},
		{"no subscribe", func(c jwt.MapClaims) { c["video"].(map[string]any)["canSubscribe"] = false }},
		{"publish data", func(c jwt.MapClaims) { c["video"].(map[string]any)["canPublishData"] = true }},
		{"implicit publish data", func(c jwt.MapClaims) { delete(c["video"].(map[string]any), "canPublishData") }},
		{"update metadata", func(c jwt.MapClaims) { c["video"].(map[string]any)["canUpdateOwnMetadata"] = true }},
		{"hidden", func(c jwt.MapClaims) { c["video"].(map[string]any)["hidden"] = true }},
		{"recorder", func(c jwt.MapClaims) { c["video"].(map[string]any)["recorder"] = true }},
		{"source restriction", func(c jwt.MapClaims) { c["video"].(map[string]any)["canPublishSources"] = []string{"microphone"} }},
		{"agent kind", func(c jwt.MapClaims) { c["kind"] = "agent" }},
		{"unknown kind", func(c jwt.MapClaims) { c["kind"] = "unknown" }},
		{"egress kind", func(c jwt.MapClaims) { c["kind"] = "egress" }},
		{"missing attributes", func(c jwt.MapClaims) { delete(c, "attributes") }},
		{"missing link", func(c jwt.MapClaims) { delete(c["attributes"].(map[string]any), "vks_link_id") }},
		{"other link", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_link_id"] = uuid.NewString() }},
		{"user session", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_session_id"] = "session" }},
		{"empty user session", func(c jwt.MapClaims) { c["attributes"].(map[string]any)["vks_session_id"] = "" }},
	}
	for _, side := range []string{"local", "remote"} {
		for _, tc := range tests {
			t.Run(side+"/"+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					s, runner, instance := serviceTestNew(t, false)
					defer s.shutdown()
					req := serviceTestRequest(t, instance, "meeting")
					network := "local"
					if side == "remote" {
						network = "internal"
					}
					claims := serviceTestClaims(req, network)
					tc.edit(claims)
					token := serviceTestSign(t, claims, "key")
					if side == "local" {
						req.LocalToken = token
					} else {
						req.RemoteToken = token
					}
					_, err := s.Start(context.Background(), req)
					serviceTestCode(t, err, codes.InvalidArgument)
					if strings.Contains(err.Error(), token) || runner.calls.Load() != 0 {
						t.Fatal("invalid JWT was disclosed or admitted")
					}
				})
			})
		}
	}
}

func TestServiceMalformedJWT(t *testing.T) {
	for _, side := range []string{"local", "remote"} {
		for _, token := range []string{"", "secret-token", "e30.e30.", "e30.e30.invalid.extra", "@@@.@@@.@@@"} {
			t.Run(side+"/"+token, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					s, runner, instance := serviceTestNew(t, false)
					defer s.shutdown()
					req := serviceTestRequest(t, instance, "meeting")
					if side == "local" {
						req.LocalToken = token
					} else {
						req.RemoteToken = token
					}
					_, err := s.Start(context.Background(), req)
					serviceTestCode(t, err, codes.InvalidArgument)
					if runner.calls.Load() != 0 {
						t.Fatal("malformed JWT launched a link")
					}
				})
			})
		}
	}
}

func TestServiceNetworkClaims(t *testing.T) {
	tests := []struct {
		name    string
		local   any
		remote  any
		missing bool
		want    string
		code    codes.Code
	}{
		{"internal", "local", "internal", false, "internal", codes.OK},
		{"external", "local", "external", false, "external", codes.OK},
		{"unknown remote", "local", "future-network", false, "external", codes.OK},
		{"absent remote", "local", nil, true, "external", codes.OK},
		{"null remote", "local", nil, false, "external", codes.OK},
		{"malformed remote", "local", map[string]any{"network": "internal"}, false, "external", codes.OK},
		{"local remote", "local", "local", false, "", codes.InvalidArgument},
		{"nonlocal local", "internal", "internal", false, "", codes.InvalidArgument},
		{"null local", nil, "internal", false, "", codes.InvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, runner, instance := serviceTestNew(t, false)
				defer s.shutdown()
				req := serviceTestRequest(t, instance, "meeting")
				local := serviceTestClaims(req, "local")
				local["vks_network"] = tc.local
				remote := serviceTestClaims(req, "internal")
				remote["vks_network"] = tc.remote
				if tc.missing {
					delete(remote, "vks_network")
				}
				// Attributes are not the trusted network claim.
				remote["attributes"].(map[string]any)["vks_network"] = "internal"
				req.LocalToken = serviceTestSign(t, local, "key")
				req.RemoteToken = serviceTestSign(t, remote, "key")
				result := serviceTestStart(s, context.Background(), req)
				if tc.code != codes.OK {
					serviceTestCode(t, (<-result).err, tc.code)
					if runner.calls.Load() != 0 {
						t.Fatal("invalid network claim launched a link")
					}
					return
				}
				attempt := <-runner.attempts
				if attempt.spec.network != tc.want {
					t.Fatalf("transport network = %q, want %q", attempt.spec.network, tc.want)
				}
				attempt.connected()
				serviceTestConnected(t, result, req)
			})
		})
	}
}

func TestServiceEffectiveOptionalPermissions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, false)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, strings.Repeat("a", 128))
		for _, network := range []string{"local", "internal"} {
			claims := serviceTestClaims(req, network)
			delete(claims, "kind")
			delete(claims, "nbf")
			video := claims["video"].(map[string]any)
			delete(video, "canPublish")
			delete(video, "canSubscribe")
			delete(video, "canUpdateOwnMetadata")
			if network == "local" {
				req.LocalToken = serviceTestSign(t, claims, "key")
			} else {
				req.RemoteToken = serviceTestSign(t, claims, "key")
			}
		}
		result := serviceTestStart(s, context.Background(), req)
		attempt := <-runner.attempts
		attempt.connected()
		serviceTestConnected(t, result, req)
	})
}

func TestServiceConcurrentStartsAndReissuedTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, false)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, "meeting")
		results := make([]<-chan serviceTestStartResult, 20)
		for i := range results {
			retry := serviceTestClone(req)
			for _, network := range []string{"local", "internal"} {
				claims := serviceTestClaims(req, network)
				claims["iat"] = time.Now().Unix() - int64(i)
				claims["exp"] = time.Now().Add(time.Hour + time.Duration(i)*time.Minute).Unix()
				token := serviceTestSign(t, claims, "reissued-signing-key-"+string(rune('a'+i)))
				if network == "local" {
					retry.LocalToken = token
				} else {
					retry.RemoteToken = token
				}
			}
			// The admission deadline is not part of the destination.
			retry.ExpiresAtUnix = time.Now().Unix() + int64(i+1)
			results[i] = serviceTestStart(s, context.Background(), retry)
		}
		attempt := <-runner.attempts
		synctest.Wait()
		if runner.calls.Load() != 1 {
			t.Fatalf("concurrent retries launched %d transports", runner.calls.Load())
		}
		serviceTestState(t, s, req, pb.State_STATE_STARTING)
		for _, result := range results {
			serviceTestPending(t, result)
		}
		attempt.connected()
		attempt.connected()
		for _, result := range results {
			serviceTestConnected(t, result, req)
		}
		time.Sleep(21 * time.Second)
		serviceTestState(t, s, req, pb.State_STATE_CONNECTED)
		select {
		case <-attempt.canceled:
			t.Fatal("startup timer stopped a connected link")
		default:
		}
	})
}

func TestServiceDestinationConflicts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, false)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, "meeting")
		result := serviceTestStart(s, context.Background(), req)
		attempt := <-runner.attempts
		for _, edit := range []func(*pb.StartRequest){
			func(r *pb.StartRequest) { r.RemoteNodeId = "mr_other" },
			func(r *pb.StartRequest) { r.RemoteUrl = "wss://other.example:7880" },
			func(r *pb.StartRequest) { r.RemoteToken = serviceTestSign(t, serviceTestClaims(r, "external"), "key") },
		} {
			retry := serviceTestClone(req)
			edit(retry)
			_, err := s.Start(context.Background(), retry)
			serviceTestCode(t, err, codes.FailedPrecondition)
		}
		other := serviceTestRequest(t, instance, "meeting")
		_, err := s.Start(context.Background(), other)
		serviceTestCode(t, err, codes.AlreadyExists)
		_, err = s.Stop(context.Background(), &pb.StopRequest{Ref: other.Ref})
		serviceTestCode(t, err, codes.FailedPrecondition)
		serviceTestState(t, s, req, pb.State_STATE_STARTING)
		attempt.connected()
		serviceTestConnected(t, result, req)
		if runner.calls.Load() != 1 {
			t.Fatal("conflicting request launched a second transport")
		}
	})
}

func TestServiceRPCCancellationDoesNotOwnLink(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		name := "cancel"
		if timeout {
			name = "deadline"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, runner, instance := serviceTestNew(t, false)
				defer s.shutdown()
				req := serviceTestRequest(t, instance, "meeting")
				ctx, cancel := context.WithCancel(context.Background())
				want := codes.Canceled
				if timeout {
					cancel()
					ctx, cancel = context.WithTimeout(context.Background(), time.Second)
					want = codes.DeadlineExceeded
				}
				defer cancel()
				result := serviceTestStart(s, ctx, req)
				attempt := <-runner.attempts
				if timeout {
					time.Sleep(time.Second)
				} else {
					cancel()
				}
				serviceTestCode(t, (<-result).err, want)
				serviceTestState(t, s, req, pb.State_STATE_STARTING)
				select {
				case <-attempt.canceled:
					t.Fatal("RPC cancellation canceled transport")
				default:
				}
				retry := serviceTestStart(s, context.Background(), serviceTestClone(req))
				attempt.connected()
				serviceTestConnected(t, retry, req)
				if runner.calls.Load() != 1 {
					t.Fatal("new RPC did not reuse the original attempt")
				}
			})
		})
	}
}

func TestServiceCommandDeadlineIsNotLease(t *testing.T) {
	for _, seconds := range []int64{1, 60} {
		t.Run((time.Duration(seconds) * time.Second).String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, runner, instance := serviceTestNew(t, false)
				defer s.shutdown()
				req := serviceTestRequest(t, instance, "meeting")
				req.ExpiresAtUnix = time.Now().Unix() + seconds
				result := serviceTestStart(s, context.Background(), req)
				attempt := <-runner.attempts
				attempt.connected()
				serviceTestConnected(t, result, req)
				time.Sleep(time.Duration(seconds+1) * time.Second)
				serviceTestConnected(t, serviceTestStart(s, context.Background(), serviceTestClone(req)), req)
				serviceTestState(t, s, req, pb.State_STATE_CONNECTED)
				if runner.calls.Load() != 1 {
					t.Fatal("retry after admission deadline launched a new attempt")
				}
			})
		})
	}
}

func TestServiceStartupTimeoutWaitsForCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, true)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, "meeting")
		result := serviceTestStart(s, context.Background(), req)
		attempt := <-runner.attempts
		defer attempt.finish()
		time.Sleep(19 * time.Second)
		serviceTestPending(t, result)
		time.Sleep(time.Second)
		serviceTestCode(t, (<-result).err, codes.DeadlineExceeded)
		<-attempt.canceled
		serviceTestState(t, s, req, pb.State_STATE_STOPPING)
		attempt.connected()
		serviceTestState(t, s, req, pb.State_STATE_STOPPING)
		_, err := s.Start(context.Background(), serviceTestClone(req))
		serviceTestCode(t, err, codes.FailedPrecondition)
		other := serviceTestRequest(t, instance, "meeting")
		_, err = s.Start(context.Background(), other)
		serviceTestCode(t, err, codes.AlreadyExists)
		stopped := serviceTestStop(s, context.Background(), req.Ref)
		serviceTestPending(t, stopped)
		attempt.finish()
		serviceTestCode(t, <-stopped, codes.OK)
		if len(serviceTestInspect(t, s, "").Links) != 0 {
			t.Fatal("completed cleanup remains visible")
		}
		_, err = s.Start(context.Background(), serviceTestClone(req))
		serviceTestCode(t, err, codes.FailedPrecondition)
	})
}

func TestServiceStopBeforeReadyAndCanceledWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, true)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, "meeting")
		result := serviceTestStart(s, context.Background(), req)
		attempt := <-runner.attempts
		defer attempt.finish()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		first := serviceTestStop(s, ctx, req.Ref)
		<-attempt.canceled
		serviceTestCode(t, (<-result).err, codes.Canceled)
		serviceTestState(t, s, req, pb.State_STATE_STOPPING)
		second := serviceTestStop(s, context.Background(), req.Ref)
		serviceTestPending(t, first)
		serviceTestPending(t, second)
		cancel()
		serviceTestCode(t, <-first, codes.Canceled)
		serviceTestPending(t, second)
		attempt.finish()
		serviceTestCode(t, <-second, codes.OK)
		_, err := s.Stop(context.Background(), &pb.StopRequest{Ref: req.Ref})
		serviceTestCode(t, err, codes.OK)
		if len(serviceTestInspect(t, s, "").Links) != 0 {
			t.Fatal("Stop returned before releasing the record")
		}
	})
}

func TestServiceTransportFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"transport", errors.New("SDK secret-token at wss://user:password@secret.example"), codes.Unavailable},
		{"resources", status.Error(codes.ResourceExhausted, "secret resource details"), codes.ResourceExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, runner, instance := serviceTestNew(t, true)
				defer s.shutdown()
				req := serviceTestRequest(t, instance, "meeting")
				first := serviceTestStart(s, context.Background(), req)
				attempt := <-runner.attempts
				defer attempt.finish()
				second := serviceTestStart(s, context.Background(), serviceTestClone(req))
				survivor := serviceTestRequest(t, instance, "survivor")
				surviving := serviceTestStart(s, context.Background(), survivor)
				other := <-runner.attempts
				defer other.finish()
				other.connected()
				serviceTestConnected(t, surviving, survivor)
				synctest.Wait()
				attempt.fail(tc.err)
				for _, result := range []<-chan serviceTestStartResult{first, second} {
					got := <-result
					serviceTestCode(t, got.err, tc.code)
					if strings.Contains(got.err.Error(), "secret") || strings.Contains(got.err.Error(), "password") {
						t.Fatalf("transport error disclosed SDK details: %v", got.err)
					}
				}
				<-attempt.canceled
				serviceTestState(t, s, req, pb.State_STATE_STOPPING)
				stopped := serviceTestStop(s, context.Background(), req.Ref)
				serviceTestPending(t, stopped)
				attempt.finish()
				serviceTestCode(t, <-stopped, codes.OK)
				serviceTestState(t, s, survivor, pb.State_STATE_CONNECTED)
			})
		})
	}
}

func TestServiceStopBeforeStartTombstone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, false)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, "meeting")
		_, err := s.Stop(context.Background(), &pb.StopRequest{Ref: req.Ref})
		serviceTestCode(t, err, codes.OK)
		_, err = s.Start(context.Background(), serviceTestClone(req))
		serviceTestCode(t, err, codes.FailedPrecondition)
		time.Sleep(59 * time.Second)
		req.ExpiresAtUnix = time.Now().Add(time.Minute).Unix()
		_, err = s.Start(context.Background(), serviceTestClone(req))
		serviceTestCode(t, err, codes.FailedPrecondition)
		time.Sleep(time.Second)
		req.ExpiresAtUnix = time.Now().Add(time.Minute).Unix()
		result := serviceTestStart(s, context.Background(), req)
		attempt := <-runner.attempts
		attempt.connected()
		serviceTestConnected(t, result, req)
		if runner.calls.Load() != 1 {
			t.Fatal("Stop-before-Start admitted a late command during its tombstone")
		}
	})
}

func TestServiceCleanupStartsTombstoneAndOldCallbacksAreHarmless(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, true)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, "meeting")
		first := serviceTestStart(s, context.Background(), req)
		old := <-runner.attempts
		defer old.finish()
		old.connected()
		serviceTestConnected(t, first, req)
		stopped := serviceTestStop(s, context.Background(), req.Ref)
		<-old.canceled
		time.Sleep(61 * time.Second)
		serviceTestState(t, s, req, pb.State_STATE_STOPPING)
		old.finish()
		serviceTestCode(t, <-stopped, codes.OK)
		req.ExpiresAtUnix = time.Now().Add(time.Minute).Unix()
		_, err := s.Start(context.Background(), serviceTestClone(req))
		serviceTestCode(t, err, codes.FailedPrecondition)
		time.Sleep(60 * time.Second)
		req.ExpiresAtUnix = time.Now().Add(time.Minute).Unix()
		second := serviceTestStart(s, context.Background(), serviceTestClone(req))
		current := <-runner.attempts
		defer current.finish()
		old.connected()
		old.fail(errors.New("late old failure"))
		serviceTestState(t, s, req, pb.State_STATE_STARTING)
		current.connected()
		serviceTestConnected(t, second, req)
		old.fail(errors.New("another old failure"))
		serviceTestState(t, s, req, pb.State_STATE_CONNECTED)
		select {
		case <-current.canceled:
			t.Fatal("stale callback canceled the replacement attempt")
		default:
		}
	})
}

func TestServiceMeetingsAreIndependentAndInspectCopies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, false)
		defer s.shutdown()
		one := serviceTestRequest(t, instance, "one")
		first := serviceTestStart(s, context.Background(), one)
		a := <-runner.attempts
		two := serviceTestRequest(t, instance, "two")
		second := serviceTestStart(s, context.Background(), two)
		b := <-runner.attempts
		if a.spec.meeting != one.Ref.MeetingId || a.spec.linkID != one.Ref.LinkId || a.spec.node != serviceTestNode || a.spec.remoteNode != one.RemoteNodeId || a.spec.localURL != serviceTestURL || a.spec.remoteURL != one.RemoteUrl || a.spec.localToken != one.LocalToken || a.spec.remoteToken != one.RemoteToken {
			t.Fatal("transport did not receive the accepted immutable specification")
		}
		if len(serviceTestInspect(t, s, "").Links) != 2 || len(serviceTestInspect(t, s, "missing").Links) != 0 {
			t.Fatal("Inspect did not list/filter active meetings")
		}
		view := serviceTestInspect(t, s, "one")
		view.Links[0].Ref.LinkId = uuid.NewString()
		view.Links[0].State = pb.State_STATE_STOPPING
		view.Links[0].RemoteNodeId = "mutated"
		serviceTestState(t, s, one, pb.State_STATE_STARTING)
		a.connected()
		link := serviceTestConnected(t, first, one)
		link.Ref.MeetingId = "mutated"
		link.State = pb.State_STATE_STOPPING
		serviceTestState(t, s, one, pb.State_STATE_CONNECTED)
		b.connected()
		serviceTestConnected(t, second, two)
		a.fail(errors.New("one meeting failed"))
		synctest.Wait()
		if len(serviceTestInspect(t, s, "one").Links) != 0 {
			t.Fatal("failed meeting remained after cleanup")
		}
		serviceTestState(t, s, two, pb.State_STATE_CONNECTED)
		three := serviceTestRequest(t, instance, "three")
		third := serviceTestStart(s, context.Background(), three)
		c := <-runner.attempts
		c.connected()
		serviceTestConnected(t, third, three)
	})
}

func TestServiceDoesNotRetainRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, false)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, "meeting")
		original := serviceTestClone(req)
		ctx, cancel := context.WithCancel(context.Background())
		result := serviceTestStart(s, ctx, req)
		attempt := <-runner.attempts
		cancel()
		serviceTestCode(t, (<-result).err, codes.Canceled)
		req.Ref.MeetingId = "mutated"
		req.Ref.LinkId = uuid.NewString()
		req.RemoteNodeId = "mutated"
		req.RemoteUrl = "wss://mutated.example"
		req.LocalToken, req.RemoteToken = "mutated", "mutated"
		serviceTestState(t, s, original, pb.State_STATE_STARTING)
		if attempt.spec.meeting != original.Ref.MeetingId || attempt.spec.localToken != original.LocalToken || attempt.spec.remoteToken != original.RemoteToken {
			t.Fatal("caller mutation changed transport specification")
		}
		attempt.connected()
		serviceTestConnected(t, serviceTestStart(s, context.Background(), original), original)
	})
}

func TestServiceShutdownStopsAllLinksBeforeReturning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, true)
		defer s.shutdown()
		one := serviceTestRequest(t, instance, "one")
		first := serviceTestStart(s, context.Background(), one)
		a := <-runner.attempts
		defer a.finish()
		a.connected()
		serviceTestConnected(t, first, one)
		two := serviceTestRequest(t, instance, "two")
		second := serviceTestStart(s, context.Background(), two)
		b := <-runner.attempts
		defer b.finish()
		done := make(chan struct{})
		go func() { s.shutdown(); close(done) }()
		<-a.canceled
		<-b.canceled
		serviceTestCode(t, (<-second).err, codes.Canceled)
		serviceTestState(t, s, one, pb.State_STATE_STOPPING)
		serviceTestState(t, s, two, pb.State_STATE_STOPPING)
		serviceTestPending(t, done)
		_, err := s.Start(context.Background(), serviceTestRequest(t, instance, "three"))
		serviceTestCode(t, err, codes.Unavailable)
		a.finish()
		serviceTestPending(t, done)
		b.finish()
		<-done
		if len(serviceTestInspect(t, s, "").Links) != 0 {
			t.Fatal("shutdown returned with links still registered")
		}
		_, err = s.Start(context.Background(), serviceTestClone(one))
		serviceTestCode(t, err, codes.Unavailable)
	})
}

func TestServiceRejectsStartBeforeReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runner := &serviceTestRunner{attempts: make(chan *serviceTestAttempt, 1)}
		s := newService(serviceTestNode, serviceTestURL, runner.run)
		defer s.shutdown()
		instance := serviceTestInspect(t, s, "").InstanceId
		_, err := s.Start(context.Background(), serviceTestRequest(t, instance, "meeting"))
		serviceTestCode(t, err, codes.Unavailable)
		if runner.calls.Load() != 0 {
			t.Fatal("unready service launched a link")
		}
	})
}

func TestServiceEffectiveSFUEndpoint(t *testing.T) {
	for _, tc := range []struct {
		name, local, remote string
		code                codes.Code
	}{
		{"default WSS", "wss://local.example", "wss://LOCAL.example:443/rtc", codes.FailedPrecondition},
		{"default WS cross scheme", "ws://local.example", "wss://local.example:80", codes.FailedPrecondition},
		{"explicit default port", "wss://local.example:443", "wss://local.example", codes.FailedPrecondition},
		{"different port", "ws://local.example:7880", "wss://local.example:7881", codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runner := &serviceTestRunner{attempts: make(chan *serviceTestAttempt, 1)}
				s := newService(serviceTestNode, tc.local, runner.run)
				defer s.shutdown()
				s.setReady(true)
				req := serviceTestRequest(t, serviceTestInspect(t, s, "").InstanceId, "meeting")
				req.RemoteUrl = tc.remote
				result := serviceTestStart(s, context.Background(), req)
				if tc.code != codes.OK {
					serviceTestCode(t, (<-result).err, tc.code)
					if runner.calls.Load() != 0 {
						t.Fatal("self-connection launched a transport")
					}
					return
				}
				attempt := <-runner.attempts
				attempt.connected()
				serviceTestConnected(t, result, req)
			})
		})
	}
}

func TestServiceRequiresCompactJWTSignature(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, false)
		defer s.shutdown()
		for _, side := range []string{"local", "remote"} {
			req := serviceTestRequest(t, instance, "meeting")
			token := req.LocalToken
			if side == "remote" {
				token = req.RemoteToken
			}
			token = token[:strings.LastIndexByte(token, '.')+1]
			if side == "local" {
				req.LocalToken = token
			} else {
				req.RemoteToken = token
			}
			_, err := s.Start(context.Background(), req)
			serviceTestCode(t, err, codes.InvalidArgument)
		}
		if runner.calls.Load() != 0 {
			t.Fatal("unsigned token launched a transport")
		}
	})
}

func TestServiceExpiredCommandCanFinishStarting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, false)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, "meeting")
		req.ExpiresAtUnix = time.Now().Unix() + 1
		first := serviceTestStart(s, context.Background(), req)
		attempt := <-runner.attempts
		time.Sleep(2 * time.Second)
		second := serviceTestStart(s, context.Background(), serviceTestClone(req))
		serviceTestPending(t, second)
		serviceTestState(t, s, req, pb.State_STATE_STARTING)
		attempt.connected()
		serviceTestConnected(t, first, req)
		serviceTestConnected(t, second, req)
		if runner.calls.Load() != 1 {
			t.Fatal("expired accepted command did not retain its attempt")
		}
	})
}

func TestServiceStopRPCDeadlineDoesNotEndCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, true)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, "meeting")
		started := serviceTestStart(s, context.Background(), req)
		attempt := <-runner.attempts
		defer attempt.finish()
		attempt.connected()
		serviceTestConnected(t, started, req)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		first := serviceTestStop(s, ctx, req.Ref)
		<-attempt.canceled
		time.Sleep(time.Second)
		serviceTestCode(t, <-first, codes.DeadlineExceeded)
		serviceTestState(t, s, req, pb.State_STATE_STOPPING)
		second := serviceTestStop(s, context.Background(), req.Ref)
		serviceTestPending(t, second)
		attempt.finish()
		serviceTestCode(t, <-second, codes.OK)
	})
}

func TestServiceRepeatedStopRefreshesTombstone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, runner, instance := serviceTestNew(t, false)
		defer s.shutdown()
		req := serviceTestRequest(t, instance, "meeting")
		_, err := s.Stop(context.Background(), &pb.StopRequest{Ref: req.Ref})
		serviceTestCode(t, err, codes.OK)
		time.Sleep(30 * time.Second)
		_, err = s.Stop(context.Background(), &pb.StopRequest{Ref: req.Ref})
		serviceTestCode(t, err, codes.OK)
		// The first timer must not remove the refreshed guard.
		time.Sleep(30 * time.Second)
		req.ExpiresAtUnix = time.Now().Add(time.Minute).Unix()
		_, err = s.Start(context.Background(), serviceTestClone(req))
		serviceTestCode(t, err, codes.FailedPrecondition)
		time.Sleep(30 * time.Second)
		req.ExpiresAtUnix = time.Now().Add(time.Minute).Unix()
		result := serviceTestStart(s, context.Background(), req)
		attempt := <-runner.attempts
		attempt.connected()
		serviceTestConnected(t, result, req)
	})
}

func TestServiceInstanceChangesAfterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, _, oldInstance := serviceTestNew(t, false)
		first.shutdown()
		second, runner, newInstance := serviceTestNew(t, false)
		defer second.shutdown()
		if oldInstance == newInstance {
			t.Fatal("new process service retained its old instance")
		}
		_, err := second.Start(context.Background(), serviceTestRequest(t, oldInstance, "meeting"))
		serviceTestCode(t, err, codes.FailedPrecondition)
		if runner.calls.Load() != 0 || len(serviceTestInspect(t, second, "").Links) != 0 {
			t.Fatal("restarted service admitted a command for its previous instance")
		}
	})
}

func TestServiceStopAndInspectValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _, instance := serviceTestNew(t, false)
		defer s.shutdown()
		for _, tc := range []struct {
			ref  *pb.LinkRef
			code codes.Code
		}{
			{nil, codes.InvalidArgument},
			{&pb.LinkRef{}, codes.InvalidArgument},
			{&pb.LinkRef{MeetingId: "bad/id", LinkId: uuid.NewString(), InstanceId: instance}, codes.InvalidArgument},
			{&pb.LinkRef{MeetingId: "meeting", LinkId: uuid.Nil.String(), InstanceId: instance}, codes.InvalidArgument},
			{&pb.LinkRef{MeetingId: "meeting", LinkId: uuid.NewString(), InstanceId: uuid.NewString()}, codes.FailedPrecondition},
		} {
			_, err := s.Stop(context.Background(), &pb.StopRequest{Ref: tc.ref})
			serviceTestCode(t, err, tc.code)
		}
		for _, meeting := range []string{"bad/id", strings.Repeat("a", 129)} {
			_, err := s.Inspect(context.Background(), &pb.InspectRequest{MeetingId: meeting})
			serviceTestCode(t, err, codes.InvalidArgument)
		}
	})
}
