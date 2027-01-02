//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"dipl/bridge/pb"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// These tests deliberately fail, rather than skip, when an integration dependency
// is missing. LIVEKIT_BIN and BRIDGE_BIN must be built from this checkout.
type e2eHarness struct {
	t               *testing.T
	ctx             context.Context
	root, dir       string
	livekit, bridge string
	testCertificates
	eventDescriptor protoreflect.MessageDescriptor
}

type e2eProcess struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
	log  string
	once sync.Once
}

type e2eSFU struct {
	h                           *e2eHarness
	ID, URL, WSSURL, MetricsURL string
	Key, Secret                 string
	ICEPort, TurnPort           int
	process                     *e2eProcess
}

type e2eBridge struct {
	h                       *e2eHarness
	Node, GRPCAddr, HTTPURL string
	local                   *e2eSFU
	process                 *e2eProcess
}

type e2eEvent struct {
	Kind, UserID, Text string
	Users              []string
	Raised             bool
}

type e2eClient struct {
	h      *e2eHarness
	Room   *lksdk.Room
	Events chan e2eEvent
	errors chan error
	cancel context.CancelFunc
	done   chan struct{}
}

func newE2E(t *testing.T) *e2eHarness {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("locate integration source")
	}
	h := &e2eHarness{t: t, root: filepath.Clean(filepath.Join(filepath.Dir(file), "../..")), dir: t.TempDir()}
	h.ctx = t.Context()
	h.livekit = e2eBinary(t, "LIVEKIT_BIN")
	h.bridge = e2eBinary(t, "BRIDGE_BIN")
	for _, name := range []string{"grpcurl", "protoc"} {
		if _, err := exec.LookPath(name); err != nil {
			t.Fatalf("required integration dependency %s: %v", name, err)
		}
	}
	h.testCertificates = issueTestCertificates(t, h.dir)
	// Use the checked-in client protocol only in the test process. Bridge never
	// imports it or interprets a room-control frame.
	descriptor := filepath.Join(h.dir, "client.pb")
	h.command("protoc", nil, "-I", filepath.Join(h.root, "services/livekit/room-control/api/proto"), "--descriptor_set_out="+descriptor, "client.proto")
	data, err := os.ReadFile(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	set := new(descriptorpb.FileDescriptorSet)
	if err = proto.Unmarshal(data, set); err != nil {
		t.Fatal(err)
	}
	files, err := protodesc.NewFiles(set)
	if err != nil {
		t.Fatal(err)
	}
	d, err := files.FindDescriptorByName("vks.client.v3.Event")
	if err != nil {
		t.Fatal(err)
	}
	h.eventDescriptor = d.(protoreflect.MessageDescriptor)
	return h
}

func e2eBinary(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is required; build the current checkout as described in the integration plan", name)
	}
	path, err := exec.LookPath(value)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	path, err = filepath.Abs(path)
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func (h *e2eHarness) command(name string, input []byte, args ...string) []byte {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.ctx, 35*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = h.root
	cmd.Stdin = bytes.NewReader(input)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		h.t.Fatalf("%s failed: %v: %s", filepath.Base(name), err, stderr.String())
	}
	return out
}

func e2ePort(t *testing.T, network string) int {
	t.Helper()
	if network == "udp" {
		p, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		return p.LocalAddr().(*net.UDPAddr).Port
	}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func e2eUDPRange(t *testing.T, count int) (int, int) {
	t.Helper()
	for range 100 {
		first := e2ePort(t, "udp")
		if first+count > 65535 {
			continue
		}
		var sockets []net.PacketConn
		for port := first; port < first+count; port++ {
			c, err := net.ListenPacket("udp4", fmt.Sprintf("127.0.0.1:%d", port))
			if err != nil {
				break
			}
			sockets = append(sockets, c)
		}
		for _, c := range sockets {
			_ = c.Close()
		}
		if len(sockets) == count {
			return first, first + count - 1
		}
	}
	t.Fatal("reserve a free TURN relay port range")
	return 0, 0
}

func (h *e2eHarness) process(name, binary string, env map[string]string) *e2eProcess {
	h.t.Helper()
	logPath := filepath.Join(h.dir, name+".log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		h.t.Fatal(err)
	}
	cmd := exec.Command(binary)
	cmd.Dir = h.dir
	// Explicitly replace inherited settings: the operator's LiveKit/Bridge
	// environment must not affect isolated children.
	cmd.Env = slices.DeleteFunc(os.Environ(), func(v string) bool {
		key, _, _ := strings.Cut(v, "=")
		_, exists := env[key]
		return exists || strings.HasPrefix(key, "LIVEKIT_") || key == "RESOURCE_CONTROL_TOKEN"
	})
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		h.t.Fatalf("start %s: %v", name, err)
	}
	p := &e2eProcess{cmd: cmd, done: make(chan struct{}), log: logPath}
	go func() { p.err = cmd.Wait(); _ = logFile.Close(); close(p.done) }()
	h.t.Cleanup(func() { p.stop(h.t, false) })
	return p
}

func (p *e2eProcess) stop(t *testing.T, requireClean bool) {
	t.Helper()
	p.once.Do(func() {
		select {
		case <-p.done:
		default:
			_ = p.cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-p.done:
			case <-time.After(12 * time.Second):
				_ = p.cmd.Process.Kill()
				<-p.done
				t.Errorf("child did not finish cleanup after SIGTERM; log: %s", p.log)
			}
		}
	})
	if p.err != nil && (requireClean || strings.HasPrefix(filepath.Base(p.log), "bridge-")) {
		t.Errorf("child exit: %v; log: %s", p.err, p.log)
	}
	if t.Failed() && !requireClean && strings.HasPrefix(filepath.Base(p.log), "bridge-") {
		data, _ := os.ReadFile(p.log)
		t.Logf("%s: %s", filepath.Base(p.log), data)
	}
}

func (h *e2eHarness) startSFU(id string) *e2eSFU {
	h.t.Helper()
	s := &e2eSFU{h: h, ID: id, Key: "e2e-" + id, Secret: uuid.NewString() + uuid.NewString(), ICEPort: e2ePort(h.t, "udp"), TurnPort: e2ePort(h.t, "udp")}
	port, metricsPort, tcpPort := e2ePort(h.t, "tcp"), e2ePort(h.t, "tcp"), e2ePort(h.t, "tcp")
	lo, hi := e2eUDPRange(h.t, 32)
	s.URL = fmt.Sprintf("ws://127.0.0.1:%d", port)
	s.MetricsURL = fmt.Sprintf("http://127.0.0.1:%d/metrics", metricsPort)
	config := fmt.Sprintf(`port: %d
bind_addresses: [127.0.0.1]
prometheus:
  port: %d
rtc:
  node_ip: 127.0.0.1
  interfaces:
    includes: [lo]
  tcp_port: %d
  udp_port: %d
  use_external_ip: false
  enable_loopback_candidate: true
  advertise_internal_ip: true
turn:
  enabled: true
  bind_addresses: [127.0.0.1]
  domain: localhost
  udp_port: %d
  tls_port: 0
  relay_range_start: %d
  relay_range_end: %d
  allow_restricted_peer_cidrs: [127.0.0.1/32]
audio:
  update_interval: 100
room:
  enabled_codecs:
    - mime: audio/opus
    - mime: video/vp9
logging:
  level: warn
`, port, metricsPort, tcpPort, s.ICEPort, s.TurnPort, lo, hi)
	s.process = h.process("sfu-"+id, h.livekit, map[string]string{"LIVEKIT_CONFIG": config, "LIVEKIT_KEYS": fmt.Sprintf("%q: %q\n", s.Key, s.Secret), "NODE_ID": id, "RESOURCE_CONTROL_TOKEN": uuid.NewString()})
	h.awaitProcessHTTP(s.process, strings.Replace(s.URL, "ws://", "http://", 1)+"/")
	target, err := url.Parse(strings.Replace(s.URL, "ws://", "http://", 1))
	if err != nil {
		h.t.Fatal(err)
	}
	proxy := httptest.NewUnstartedServer(httputil.NewSingleHostReverseProxy(target))
	proxy.TLS = &tls.Config{Certificates: []tls.Certificate{h.proxyCertificate}, MinVersion: tls.VersionTLS12}
	proxy.StartTLS()
	h.t.Cleanup(proxy.Close)
	s.WSSURL = strings.Replace(proxy.URL, "https://", "wss://", 1)
	return s
}

func (h *e2eHarness) awaitProcessHTTP(p *e2eProcess, address string) {
	h.t.Helper()
	waitE2E(h.t, 15*time.Second, "listener "+address, func() bool {
		select {
		case <-p.done:
			h.t.Fatalf("child exited before readiness: %v; log: %s", p.err, p.log)
		default:
		}
		return e2eHTTPStatus(address) == http.StatusOK
	})
}

func e2eHTTPStatus(address string) int {
	client := &http.Client{Timeout: 250 * time.Millisecond}
	r, err := client.Get(address)
	if err != nil {
		return 0
	}
	defer r.Body.Close()
	_, _ = io.Copy(io.Discard, r.Body)
	return r.StatusCode
}

func waitE2E(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if condition() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", description, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (h *e2eHarness) startBridge(node string, local *e2eSFU) *e2eBridge {
	h.t.Helper()
	b := &e2eBridge{h: h, Node: node, local: local, GRPCAddr: fmt.Sprintf("127.0.0.1:%d", e2ePort(h.t, "tcp")), HTTPURL: fmt.Sprintf("http://127.0.0.1:%d", e2ePort(h.t, "tcp"))}
	b.launch()
	return b
}

func (b *e2eBridge) launch() {
	b.process = b.h.process("bridge-"+b.Node+"-"+uuid.NewString(), b.h.bridge, map[string]string{
		"NODE_ID": b.Node, "LIVEKIT_URL": b.local.URL, "GRPC_ADDR": b.GRPCAddr, "HTTP_ADDR": strings.TrimPrefix(b.HTTPURL, "http://"),
		"TLS_CERT_FILE": b.h.serverCert, "TLS_KEY_FILE": b.h.serverKey, "TLS_CA_FILE": b.h.apiCA, "SSL_CERT_FILE": b.h.serverCA,
	})
	b.h.awaitProcessHTTP(b.process, b.HTTPURL+"/health")
	client, conn := b.client(b.h.t)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(b.h.ctx, 3*time.Second)
	defer cancel()
	if _, err := client.Inspect(ctx, &pb.InspectRequest{}); err != nil {
		b.h.t.Fatalf("ready gRPC listener: %v", err)
	}
}

func (b *e2eBridge) client(t *testing.T) (pb.BridgeServiceClient, *grpc.ClientConn) {
	t.Helper()
	ca, err := os.ReadFile(b.h.serverCA)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		t.Fatal("parse integration server CA")
	}
	cert, err := tls.LoadX509KeyPair(b.h.clientCert, b.h.clientKey)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(b.GRPCAddr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewBridgeServiceClient(conn), conn
}

func (b *e2eBridge) inspect(t *testing.T, meeting string) *pb.InspectResponse {
	t.Helper()
	client, conn := b.client(t)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(b.h.ctx, 3*time.Second)
	defer cancel()
	result, err := client.Inspect(ctx, &pb.InspectRequest{MeetingId: meeting})
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	return result
}

func (b *e2eBridge) request(t *testing.T, remote *e2eSFU, meeting, network string) *pb.StartRequest {
	t.Helper()
	ref := &pb.LinkRef{MeetingId: meeting, LinkId: uuid.NewString(), InstanceId: b.inspect(t, "").InstanceId}
	attrs := map[string]string{"vks_link_id": ref.LinkId}
	return &pb.StartRequest{Ref: ref, RemoteNodeId: remote.ID, RemoteUrl: remote.WSSURL, LocalToken: b.h.token(b.local, meeting, "bridge:"+b.Node, attrs, "local", true), RemoteToken: b.h.token(remote, meeting, "bridge:"+b.Node, attrs, network, true), ExpiresAtUnix: time.Now().Unix() + 60}
}

func (b *e2eBridge) start(t *testing.T, request *pb.StartRequest) *pb.Link {
	t.Helper()
	client, conn := b.client(t)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(b.h.ctx, 25*time.Second)
	defer cancel()
	link, err := client.Start(ctx, request)
	if err != nil {
		t.Fatalf("Start %s: %v; log: %s", request.Ref.MeetingId, err, b.process.log)
	}
	if link.State != pb.State_STATE_CONNECTED {
		t.Fatalf("Start state: %s", link.State)
	}
	return link
}

func (b *e2eBridge) stop(t *testing.T, ref *pb.LinkRef) {
	t.Helper()
	client, conn := b.client(t)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(b.h.ctx, 15*time.Second)
	defer cancel()
	if _, err := client.Stop(ctx, &pb.StopRequest{Ref: ref}); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func (b *e2eBridge) terminate(t *testing.T) { t.Helper(); b.process.stop(t, true) }
func (b *e2eBridge) restart(t *testing.T)   { t.Helper(); b.terminate(t); b.launch() }

func e2eMetrics(t *testing.T, address string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		t.Fatal(err)
	}
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	data, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	if r.StatusCode != http.StatusOK {
		t.Fatalf("metrics status: %d", r.StatusCode)
	}
	return string(data)
}
func (s *e2eSFU) metrics(t *testing.T) string    { return e2eMetrics(t, s.MetricsURL) }
func (b *e2eBridge) metrics(t *testing.T) string { return e2eMetrics(t, b.HTTPURL+"/metrics") }

func (h *e2eHarness) token(sfu *e2eSFU, meeting, identity string, attrs map[string]string, network string, bridge bool) string {
	h.t.Helper()
	video := &auth.VideoGrant{RoomJoin: true, Room: meeting}
	video.SetCanPublish(true)
	video.SetCanSubscribe(true)
	video.SetCanPublishData(!bridge)
	video.SetCanUpdateOwnMetadata(false)
	// Marshal the public auth grant to preserve its exact JSON contract; JWTs
	// are signed only by this test client, never by Bridge.
	grant, err := json.Marshal(&auth.ClaimGrants{Video: video, Attributes: attrs, Name: identity})
	if err != nil {
		h.t.Fatal(err)
	}
	claims := jwt.MapClaims{}
	if err := json.Unmarshal(grant, &claims); err != nil {
		h.t.Fatal(err)
	}
	claims["iss"], claims["sub"] = sfu.Key, identity
	claims["nbf"], claims["exp"] = time.Now().Add(-time.Minute).Unix(), time.Now().Add(10*time.Minute).Unix()
	if network != "" {
		claims["vks_network"] = network
	}
	encoded, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(sfu.Secret))
	if err != nil {
		h.t.Fatal(err)
	}
	return encoded
}

func (h *e2eHarness) join(sfu *e2eSFU, meeting, identity string, host bool) *e2eClient {
	return h.joinWith(sfu, meeting, identity, host, nil)
}

func (h *e2eHarness) joinWith(sfu *e2eSFU, meeting, identity string, host bool, callback *lksdk.RoomCallback, opts ...lksdk.ConnectOption) *e2eClient {
	h.t.Helper()
	ctx, cancel := context.WithCancel(h.ctx)
	c := &e2eClient{h: h, Events: make(chan e2eEvent, 256), errors: make(chan error, 1), cancel: cancel, done: make(chan struct{})}
	frames := make(chan []byte, 256)
	cb := lksdk.NewRoomCallback()
	if callback != nil {
		cb.Merge(callback)
	}
	original := cb.OnDataPacket
	cb.OnDataPacket = func(packet lksdk.DataPacket, params lksdk.DataReceiveParams) {
		if original != nil {
			original(packet, params)
		}
		if params.Topic != "vks.control.state.v3" || params.SenderIdentity != "vks:control" {
			return
		}
		u, ok := packet.(*lksdk.UserDataPacket)
		if !ok {
			return
		}
		select {
		case frames <- bytes.Clone(u.Payload):
		case <-ctx.Done():
		default:
			c.report(fmt.Errorf("control event input queue overflow"))
		}
	}
	go func() {
		defer close(c.done)
		for {
			select {
			case <-ctx.Done():
				return
			case frame := <-frames:
				event, err := h.decodeEvent(ctx, frame)
				if err != nil {
					if ctx.Err() == nil {
						c.report(err)
					}
					return
				}
				select {
				case c.Events <- event:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	c.Room = lksdk.NewRoom(cb)
	h.t.Cleanup(func() {
		c.Room.Disconnect()
		cancel()
		<-c.done
		select {
		case <-c.Room.Done():
		case <-time.After(5 * time.Second):
			h.t.Error("client Room did not finish closing")
		}
		select {
		case err := <-c.errors:
			h.t.Error(err)
		default:
		}
	})
	attrs := map[string]string{"vks_session_id": uuid.NewString(), "vks_is_host": strconv.FormatBool(host), "vks_default_microphone": "true", "vks_default_camera": "true", "vks_default_screen": "true"}
	joinCtx, joinCancel := context.WithTimeout(ctx, 15*time.Second)
	defer joinCancel()
	options := append([]lksdk.ConnectOption{lksdk.WithAutoSubscribe(true), lksdk.WithDisableRegionDiscovery(), lksdk.WithConnectTimeout(15 * time.Second)}, opts...)
	if err := c.Room.JoinWithContextAndToken(joinCtx, sfu.URL, h.token(sfu, meeting, identity, attrs, "", false), options...); err != nil {
		h.t.Fatalf("join %s at %s: %v", identity, sfu.ID, err)
	}
	if err := c.Room.LocalParticipant.EnsurePublisherConnected(joinCtx); err != nil {
		h.t.Fatalf("publisher %s: %v", identity, err)
	}
	return c
}

func (c *e2eClient) report(err error) {
	select {
	case c.errors <- err:
	default:
	}
}

func (h *e2eHarness) decodeEvent(ctx context.Context, data []byte) (e2eEvent, error) {
	cmd := exec.CommandContext(ctx, "protoc", "-I", filepath.Join(h.root, "services/livekit/room-control/api/proto"), "--decode=vks.client.v3.Event", "client.proto")
	cmd.Dir, cmd.Stdin = h.root, bytes.NewReader(data)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	text, err := cmd.Output()
	if err != nil {
		return e2eEvent{}, fmt.Errorf("protoc client event: %w: %s", err, stderr.String())
	}
	message := dynamicpb.NewMessage(h.eventDescriptor)
	if err := prototext.Unmarshal(text, message); err != nil {
		return e2eEvent{}, fmt.Errorf("decoded client event: %w", err)
	}
	field := message.WhichOneof(h.eventDescriptor.Oneofs().ByName("payload"))
	if field == nil {
		return e2eEvent{}, fmt.Errorf("client event has no payload")
	}
	e := e2eEvent{Kind: string(field.Name()), Text: string(text)}
	payload := message.Get(field).Message()
	fields := payload.Descriptor().Fields()
	if f := fields.ByName("user_id"); f != nil {
		e.UserID = payload.Get(f).String()
	}
	if f := fields.ByName("raised"); f != nil {
		e.Raised = payload.Get(f).Bool()
	}
	if f := fields.ByName("participants"); f != nil {
		rows := payload.Get(f).List()
		for i := range rows.Len() {
			row := rows.Get(i).Message()
			e.Users = append(e.Users, row.Get(row.Descriptor().Fields().ByName("user_id")).String())
		}
	}
	if f := fields.ByName("user_ids"); f != nil {
		rows := payload.Get(f).List()
		for i := range rows.Len() {
			e.Users = append(e.Users, rows.Get(i).String())
		}
	}
	return e, nil
}

func (c *e2eClient) setHand(t *testing.T, raised bool) {
	t.Helper()
	data := c.h.command("protoc", []byte(fmt.Sprintf("set_hand { raised: %t }", raised)), "-I", filepath.Join(c.h.root, "services/livekit/room-control/api/proto"), "--encode=vks.client.v3.Request", "client.proto")
	if err := c.Room.LocalParticipant.PublishDataPacket(lksdk.UserData(data), lksdk.WithDataPublishReliable(true), lksdk.WithDataPublishTopic("vks.control.request.v3")); err != nil {
		t.Fatalf("SetHand: %v", err)
	}
}

func (c *e2eClient) awaitEvent(t *testing.T, predicate func(e2eEvent) bool) e2eEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(c.h.ctx, 10*time.Second)
	defer cancel()
	for {
		select {
		case e := <-c.Events:
			if predicate(e) {
				return e
			}
		case err := <-c.errors:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatalf("waiting for control event: %v", ctx.Err())
		}
	}
}

func (b *e2eBridge) grpcurl(t *testing.T, method string, request, response proto.Message) {
	t.Helper()
	data, err := protojson.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	protoDir := filepath.Join(b.h.root, "api/bridge/v1")
	out := b.h.command("grpcurl", data, "-max-time", "30", "-import-path", protoDir, "-proto", "bridge.proto", "-cacert", b.h.serverCA, "-cert", b.h.clientCert, "-key", b.h.clientKey, "-d", "@", b.GRPCAddr, "vc.bridge.v1.BridgeService/"+method)
	if err := protojson.Unmarshal(out, response); err != nil {
		t.Fatalf("grpcurl %s response: %v", method, err)
	}
}

func (s *e2eSFU) roomService() *lksdk.RoomServiceClient {
	return lksdk.NewRoomServiceClient(strings.Replace(s.URL, "ws://", "http://", 1), s.Key, s.Secret)
}

func (s *e2eSFU) awaitNoBridge(t *testing.T, meeting, identity string) {
	t.Helper()
	waitE2E(t, 8*time.Second, "SFU bridge participant cleanup", func() bool {
		ctx, cancel := context.WithTimeout(s.h.ctx, time.Second)
		defer cancel()
		service := s.roomService()
		rooms, err := service.ListRooms(ctx, &livekit.ListRoomsRequest{})
		if err != nil {
			return false
		}
		exists := false
		for _, room := range rooms.Rooms {
			if room.Name == meeting {
				exists = true
				break
			}
		}
		if !exists {
			return true
		}
		result, err := service.ListParticipants(ctx, &livekit.ListParticipantsRequest{Room: meeting})
		if err != nil {
			return false
		}
		for _, p := range result.Participants {
			if p.Identity == identity {
				return false
			}
		}
		return true
	})
}

func TestBridgeE2EEmptyRoomsAndControl(t *testing.T) {
	h := newE2E(t)
	local, remote := h.startSFU("empty-local"), h.startSFU("empty-remote")
	bridge := h.startBridge(local.ID, local)
	t.Run("empty-grpcurl", func(t *testing.T) {
		before := new(pb.InspectResponse)
		bridge.grpcurl(t, "Inspect", &pb.InspectRequest{}, before)
		if before.NodeId != local.ID || before.InstanceId == "" || len(before.Links) != 0 {
			t.Fatalf("initial Inspect: %v", before)
		}
		req := bridge.request(t, remote, "demo", "external")
		if req.Ref.InstanceId != before.InstanceId {
			t.Fatal("instance changed before Start")
		}
		link := new(pb.Link)
		bridge.grpcurl(t, "Start", req, link)
		if link.State != pb.State_STATE_CONNECTED || !proto.Equal(link.Ref, req.Ref) {
			t.Fatalf("Start: %v", link)
		}
		// Each grpcurl invocation is a separate process and connection. Returning
		// from Start closes its client; the link must outlive that client.
		after := new(pb.InspectResponse)
		bridge.grpcurl(t, "Inspect", &pb.InspectRequest{MeetingId: "demo"}, after)
		if len(after.Links) != 1 || after.Links[0].State != pb.State_STATE_CONNECTED || !proto.Equal(after.Links[0].Ref, req.Ref) {
			t.Fatalf("Inspect after client exit: %v", after)
		}
		bridge.grpcurl(t, "Stop", &pb.StopRequest{Ref: req.Ref}, new(pb.StopResponse))
		bridge.grpcurl(t, "Inspect", &pb.InspectRequest{MeetingId: "demo"}, after)
		if len(after.Links) != 0 {
			t.Fatalf("Stop retained link: %v", after)
		}
		local.awaitNoBridge(t, "demo", "bridge:"+local.ID)
		remote.awaitNoBridge(t, "demo", "bridge:"+local.ID)
	})
	t.Run("second-join-rejected", func(t *testing.T) {
		// Hold the remote handshake until the first participant really exists.
		proxy := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			tick := time.NewTicker(25 * time.Millisecond)
			defer tick.Stop()
			for {
				res, err := local.roomService().ListParticipants(ctx, &livekit.ListParticipantsRequest{Room: "rejected"})
				if err == nil && len(res.Participants) == 1 && res.Participants[0].Identity == "bridge:"+local.ID {
					http.Error(w, "rejected", http.StatusForbidden)
					return
				}
				select {
				case <-tick.C:
				case <-ctx.Done():
					t.Error("initial SFU participant did not join")
					return
				}
			}
		}))
		proxy.TLS = &tls.Config{Certificates: []tls.Certificate{h.proxyCertificate}, MinVersion: tls.VersionTLS12}
		proxy.StartTLS()
		defer proxy.Close()
		req := bridge.request(t, remote, "rejected", "external")
		req.RemoteUrl = strings.Replace(proxy.URL, "https://", "wss://", 1)
		client, conn := bridge.client(t)
		defer conn.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		if _, err := client.Start(ctx, req); status.Code(err) != codes.Unavailable {
			t.Fatalf("second Join failure: %v", err)
		}
		bridge.stop(t, req.Ref)
		local.awaitNoBridge(t, "rejected", "bridge:"+local.ID)
	})
	t.Run("initial-roster-and-hand", func(t *testing.T) {
		alice := h.join(local, "control", "Alice", true)
		bob := h.join(remote, "control", "Bob", false)
		alice.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "snapshot" && slices.Contains(e.Users, "Alice") })
		bob.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "snapshot" && slices.Contains(e.Users, "Bob") })
		req := bridge.request(t, remote, "control", "internal")
		bridge.start(t, req)
		alice.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "participants_joined" && slices.Contains(e.Users, "Bob") })
		bob.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "participants_joined" && slices.Contains(e.Users, "Alice") })
		alice.setHand(t, true)
		bob.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "hand_changed" && e.UserID == "Alice" && e.Raised })
		alice.setHand(t, false)
		bob.awaitEvent(t, func(e e2eEvent) bool {
			if e.Kind == "hand_changed" && e.UserID == "Alice" {
				if e.Raised {
					t.Fatal("duplicate HandChanged raised before ordered lowering")
				}
				return true
			}
			return false
		})
		assertNoE2EEvent(t, bob, 300*time.Millisecond, func(e e2eEvent) bool { return e.Kind == "hand_changed" && e.UserID == "Alice" && e.Raised })
		bridge.stop(t, req.Ref)
	})
}

func assertNoE2EEvent(t *testing.T, client *e2eClient, duration time.Duration, unexpected func(e2eEvent) bool) {
	t.Helper()
	timer := time.NewTimer(duration)
	defer timer.Stop()
	for {
		select {
		case e := <-client.Events:
			if unexpected(e) {
				t.Fatalf("duplicate control event: %s", e.Text)
			}
		case err := <-client.errors:
			t.Fatal(err)
		case <-timer.C:
			return
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
}

func TestBridgeE2EIsolationRestartAndShutdown(t *testing.T) {
	h := newE2E(t)
	local, remote := h.startSFU("isolation-local"), h.startSFU("isolation-remote")
	bridge := h.startBridge(local.ID, local)
	alice := h.join(local, "survivor", "Alice", true)
	bob := h.join(remote, "survivor", "Bob", true)
	alice.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "snapshot" })
	bob.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "snapshot" })
	broken := bridge.request(t, remote, "broken", "external")
	live := bridge.request(t, remote, "survivor", "internal")
	bridge.start(t, broken)
	bridge.start(t, live)
	bob.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "participants_joined" && slices.Contains(e.Users, "Alice") })
	// Deleting only this remote room destroys its service DC and peer
	// connections. No test-only transport hooks are added to either process.
	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
	_, err := remote.roomService().DeleteRoom(ctx, &livekit.DeleteRoomRequest{Room: "broken"})
	cancel()
	if err != nil {
		t.Fatalf("drop remote meeting transport: %v", err)
	}
	waitE2E(t, 10*time.Second, "failed meeting cleanup", func() bool { return len(bridge.inspect(t, "broken").Links) == 0 })
	state := bridge.inspect(t, "survivor")
	if len(state.Links) != 1 || state.Links[0].State != pb.State_STATE_CONNECTED {
		t.Fatalf("other meeting disrupted: %v", state)
	}
	if got := e2eHTTPStatus(bridge.HTTPURL + "/health"); got != http.StatusOK {
		t.Fatalf("health after meeting failure: %d", got)
	}
	alice.setHand(t, true)
	bob.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "hand_changed" && e.UserID == "Alice" && e.Raised })
	// A user may leave and reconnect without replacing the Bridge attempt.
	bob.Room.Disconnect()
	waitE2E(t, 5*time.Second, "Bob disconnect", func() bool {
		ctx, cancel := context.WithTimeout(h.ctx, time.Second)
		defer cancel()
		rows, err := remote.roomService().ListParticipants(ctx, &livekit.ListParticipantsRequest{Room: "survivor"})
		if err != nil {
			return false
		}
		for _, p := range rows.Participants {
			if p.Identity == "Bob" {
				return false
			}
		}
		return true
	})
	bob = h.join(remote, "survivor", "Bob", true)
	bob.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "snapshot" && slices.Contains(e.Users, "Alice") })
	if current := bridge.inspect(t, "survivor"); len(current.Links) != 1 || !proto.Equal(current.Links[0].Ref, live.Ref) {
		t.Fatalf("client restart replaced Bridge link: %v", current)
	}
	alice.setHand(t, false)
	bob.awaitEvent(t, func(e e2eEvent) bool { return e.Kind == "hand_changed" && e.UserID == "Alice" && !e.Raised })
	oldInstance := bridge.inspect(t, "").InstanceId
	bridge.terminate(t)
	local.awaitNoBridge(t, "survivor", "bridge:"+local.ID)
	remote.awaitNoBridge(t, "survivor", "bridge:"+local.ID)
	bridge.launch()
	after := bridge.inspect(t, "")
	if after.InstanceId == oldInstance || after.InstanceId == "" || len(after.Links) != 0 {
		t.Fatalf("restart state: %v", after)
	}
	client, conn := bridge.client(t)
	defer conn.Close()
	live.ExpiresAtUnix = time.Now().Unix() + 60
	ctx, cancel = context.WithTimeout(h.ctx, 3*time.Second)
	_, err = client.Start(ctx, live)
	cancel()
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("old instance Start: %v", err)
	}
	fresh := bridge.request(t, remote, "survivor", "internal")
	bridge.start(t, fresh)
	bridge.stop(t, fresh.Ref)
}
