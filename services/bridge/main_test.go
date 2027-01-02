package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dipl/bridge/pb"
	"dipl/bridge/pkg/metrics"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type testCertificates struct {
	serverCA, apiCA       string
	serverCert, serverKey string
	clientCert, clientKey string
	proxyCertificate      tls.Certificate
}

func issueTestCertificates(t *testing.T, dir string) (h testCertificates) {
	t.Helper()
	makeKey := func() *ecdsa.PrivateKey {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	serial := func() *big.Int {
		n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	issue := func(name string, usage x509.ExtKeyUsage) (string, string, string) {
		caKey, key := makeKey(), makeKey()
		now := time.Now()
		ca := &x509.Certificate{SerialNumber: serial(), Subject: pkix.Name{CommonName: name + " test CA"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
		caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{SerialNumber: serial(), Subject: pkix.Name{CommonName: name}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}, DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
		der, err := x509.CreateCertificate(rand.Reader, leaf, ca, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		return write(name+"-ca.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})), write(name+".crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), write(name+".key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	}
	h.serverCA, h.serverCert, h.serverKey = issue("bridge", x509.ExtKeyUsageServerAuth)
	h.apiCA, h.clientCert, h.clientKey = issue("api", x509.ExtKeyUsageClientAuth)
	var err error
	h.proxyCertificate, err = tls.LoadX509KeyPair(h.serverCert, h.serverKey)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestBridgeMutualTLS(t *testing.T) {
	pki := issueTestCertificates(t, t.TempDir())
	foreign := issueTestCertificates(t, t.TempDir())
	cfg, err := serverTLS(pki.serverCert, pki.serverKey, pki.apiCA)
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)))
	pb.RegisterBridgeServiceServer(server, newService("node", "ws://localhost", nil))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(listener)
	defer server.Stop()
	pem, err := os.ReadFile(pki.serverCA)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("bad CA")
	}
	for _, tc := range []struct {
		name, host string
		pki        *testCertificates
		ok         bool
	}{
		{"trusted", "localhost", &pki, true}, {"no client", "localhost", nil, false}, {"foreign issuer", "localhost", &foreign, false}, {"wrong host", "example.org", &pki, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &tls.Config{RootCAs: roots, ServerName: tc.host, MinVersion: tls.VersionTLS12}
			if tc.pki != nil {
				cert, err := tls.LoadX509KeyPair(tc.pki.clientCert, tc.pki.clientKey)
				if err != nil {
					t.Fatal(err)
				}
				client.Certificates = []tls.Certificate{cert}
			}
			conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(client)))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			got, err := pb.NewBridgeServiceClient(conn).Inspect(ctx, &pb.InspectRequest{})
			if (err == nil) != tc.ok || tc.ok && got.NodeId != "node" {
				t.Fatalf("Inspect=%v error=%v", got, err)
			}
		})
	}
}

func TestHTTPHealthAndLifetime(t *testing.T) {
	s, runner, instance := serviceTestNew(t, true)
	s.setReady(false)
	h := s.httpHandler(metrics.New())
	get := func(path string, code int) string {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != code {
			t.Fatalf("%s: %d want %d", path, w.Code, code)
		}
		return w.Body.String()
	}
	get("/health", 503)
	s.setReady(true)
	get("/health", 200)
	initial := get("/metrics", 200)
	if strings.Count(initial, "bridge_upstream_bytes_total{") != 4 || !strings.Contains(initial, "\nprocess_start_time_seconds ") {
		t.Fatal(initial)
	}
	for _, network := range []string{"internal", "external"} {
		for _, direction := range []string{"incoming", "outgoing"} {
			if !strings.Contains(initial, `bridge_upstream_bytes_total{direction="`+direction+`",network="`+network+`"} 0`+"\n") {
				t.Fatal(initial)
			}
		}
	}
	for _, meeting := range []string{"a", "b"} {
		req := serviceTestRequest(t, instance, meeting)
		started := serviceTestStart(s, t.Context(), req)
		a := <-runner.attempts
		a.connected()
		serviceTestConnected(t, started, req)
		if meeting == "a" {
			a.fail(linkFailure("transport lost"))
			<-a.canceled
			get("/health", 200)
			a.finish()
			continue
		}
		done := make(chan struct{})
		go func() { s.shutdown(); close(done) }()
		<-a.canceled
		get("/health", 503)
		a.finish()
		<-done
	}
	if get("/metrics", 200) != initial {
		t.Fatal("unexpected metrics change without RTP")
	}
}

func TestStartupRejectsBadConfig(t *testing.T) {
	pki := issueTestCertificates(t, t.TempDir())
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	settings := map[string]string{"NODE_ID": "demo", "LIVEKIT_URL": "ws://localhost:7880", "GRPC_ADDR": "127.0.0.1:0", "HTTP_ADDR": "127.0.0.1:0", "TLS_CERT_FILE": pki.serverCert, "TLS_KEY_FILE": pki.serverKey, "TLS_CA_FILE": pki.apiCA}
	for k, v := range settings {
		t.Setenv(k, v)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for k, v := range map[string]string{"NODE_ID": "bad:id", "LIVEKIT_URL": "wss://bad:secret@localhost", "GRPC_ADDR": held.Addr().String(), "HTTP_ADDR": held.Addr().String(), "TLS_CERT_FILE": pki.clientCert, "TLS_KEY_FILE": pki.clientKey, "TLS_CA_FILE": pki.clientCert} {
		for _, bad := range []string{"", v} {
			t.Setenv(k, bad)
			if err := serve(ctx); err == nil || !strings.Contains(err.Error(), k) || bad != "" && strings.Contains(err.Error(), bad) {
				t.Fatalf("%s: %v", k, err)
			}
		}
		t.Setenv(k, settings[k])
	}
}
