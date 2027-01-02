package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dipl/bridge/pb"
	"dipl/bridge/pkg/metrics"
	"github.com/pion/interceptor"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := serve(ctx); err != nil {
		log.Fatal(err)
	}
}

func sessionInterceptors(m *metrics.Metrics, network string, feedback *feedbackRouter) []interceptor.Factory {
	// Счётчик ставим до NACK responder SDK, чтобы учитывать повторные передачи.
	switch network {
	case "local":
		return []interceptor.Factory{feedback}
	case "internal":
		return []interceptor.Factory{&m.Internal, feedback}
	default:
		return []interceptor.Factory{&m.External, feedback}
	}
}

func serverTLS(certPath, keyPath, caPath string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, errors.New("invalid TLS_CERT_FILE or TLS_KEY_FILE")
	}
	now := time.Now()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil || now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return nil, errors.New("invalid or expired TLS_CERT_FILE")
	}
	bundle, err := os.ReadFile(caPath)
	if err != nil {
		return nil, errors.New("cannot read TLS_CA_FILE")
	}
	pool := x509.NewCertPool()
	for {
		block, rest := pem.Decode(bundle)
		if block == nil {
			break
		}
		bundle = rest
		if block.Type != "CERTIFICATE" {
			continue
		}
		ca, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !ca.IsCA || now.Before(ca.NotBefore) || now.After(ca.NotAfter) {
			return nil, errors.New("invalid or expired TLS_CA_FILE")
		}
		pool.AddCert(ca)
	}
	if len(pool.Subjects()) == 0 {
		return nil, errors.New("no client CA in TLS_CA_FILE")
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert}, nil
}

func (s *service) httpHandler(m *metrics.Metrics) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", m)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		ready := s.ready
		s.mu.Unlock()
		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

func serve(ctx context.Context) error {
	m := metrics.New()
	for _, key := range []string{"NODE_ID", "LIVEKIT_URL", "GRPC_ADDR", "HTTP_ADDR", "TLS_CERT_FILE", "TLS_KEY_FILE", "TLS_CA_FILE"} {
		if os.Getenv(key) == "" {
			return errors.New("missing " + key)
		}
	}
	node, url := os.Getenv("NODE_ID"), os.Getenv("LIVEKIT_URL")
	if !idPattern.MatchString(node) {
		return errors.New("invalid NODE_ID")
	}
	if _, ok := endpoint(url, true); !ok {
		return errors.New("invalid LIVEKIT_URL")
	}
	cfg, err := serverTLS(os.Getenv("TLS_CERT_FILE"), os.Getenv("TLS_KEY_FILE"), os.Getenv("TLS_CA_FILE"))
	if err != nil {
		return err
	}
	rpcListener, err := net.Listen("tcp", os.Getenv("GRPC_ADDR"))
	if err != nil {
		return errors.New("cannot listen on GRPC_ADDR")
	}
	defer rpcListener.Close()
	httpListener, err := net.Listen("tcp", os.Getenv("HTTP_ADDR"))
	if err != nil {
		return errors.New("cannot listen on HTTP_ADDR")
	}
	defer httpListener.Close()
	run := func(ctx context.Context, spec linkSpec, connected func(), fail func(error)) {
		session := newSession(ctx, spec, fail)
		defer session.close()
		local, remote := newFeedbackRouter(), newFeedbackRouter()
		if session.connect(sessionInterceptors(m, "local", local), sessionInterceptors(m, spec.network, remote)) {
			session.media(local, remote, connected)
		}
	}
	s := newService(node, url, run)
	rpc := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)))
	pb.RegisterBridgeServiceServer(rpc, s)
	h := &http.Server{Handler: s.httpHandler(m), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	failed := make(chan error, 2)
	s.setReady(true)
	go func() {
		if rpc.Serve(rpcListener) != nil {
			failed <- errors.New("GRPC_ADDR listener failed")
		}
	}()
	go func() {
		if h.Serve(httpListener) != nil {
			failed <- errors.New("HTTP_ADDR listener failed")
		}
	}()
	select {
	case <-ctx.Done():
	case err = <-failed:
	}
	s.shutdown()
	rpc.GracefulStop()
	if e := h.Shutdown(context.Background()); e != nil && err == nil {
		return errors.New("HTTP_ADDR shutdown failed")
	}
	return err
}
