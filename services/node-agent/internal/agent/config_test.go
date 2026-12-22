package agent

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func validEnvironment() map[string]string {
	return map[string]string{
		"NODE_ID": "edge-1", "NODE_ROLE": "edge", "PUBLIC_WS_URL": "wss://edge.example",
		"UPLINK_CAP_MBPS": "100", "NIC_SOURCE": "livekit_metrics",
		"LIVEKIT_METRICS_URL": "http://livekit-edge:6790/metrics", "LIVEKIT_HEALTH_URL": "http://livekit-edge:7980/",
		"NATS_URL": "nats://nats:4222", "NATS_PASSWORD": "test-only-password",
	}
}

func TestConfigurationDefaultsAndBoundedWindow(t *testing.T) {
	env := validEnvironment()
	load := func() (Config, error) { return LoadConfig(func(key string) string { return env[key] }) }

	config, err := load()
	if err != nil {
		t.Fatal(err)
	}
	if config.Window != 6*time.Second {
		t.Fatal("default window must be six seconds")
	}

	for _, value := range []string{"5", "10"} {
		env["WINDOW_SECONDS"] = value
		if _, err := load(); err != nil {
			t.Fatal(err)
		}
	}
	env["NIC_SOURCE"] = "host"
	env["NIC_INTERFACE"] = "eth0"

	if _, err := load(); err != nil {
		t.Fatal(err)
	}
}

func TestConfigurationRejectsUnsafeOrUnknownValuesWithoutEcho(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"NODE_ID", "edge.1"}, {"NODE_ID", "*"}, {"NODE_ID", strings.Repeat("x", 129)}, {"NODE_ID", ""},
		{"NODE_ROLE", "bridge"}, {"PUBLIC_WS_URL", "https://edge.example"}, {"PUBLIC_WS_URL", "wss://user:test-only-password@edge.example"},
		{"UPLINK_CAP_MBPS", "0"}, {"UPLINK_CAP_MBPS", "-1"}, {"UPLINK_CAP_MBPS", "NaN"}, {"UPLINK_CAP_MBPS", "+Inf"},
		{"NIC_SOURCE", "docker"}, {"NIC_SOURCE", "host"},
		{"LIVEKIT_METRICS_URL", ""}, {"LIVEKIT_HEALTH_URL", "file:///proc/stat"},
		{"NATS_URL", "tls://nats:4222"}, {"NATS_URL", "nats://user:test-only-password@nats:4222"},
		{"NATS_PASSWORD", ""}, {"WINDOW_SECONDS", "4"}, {"WINDOW_SECONDS", "11"}, {"WINDOW_SECONDS", "6.5"},
	} {
		t.Run(tc.key+"/"+tc.value, func(t *testing.T) {
			env := validEnvironment()
			env[tc.key] = tc.value

			_, err := LoadConfig(func(key string) string { return env[key] })
			if err == nil {
				t.Fatal("invalid configuration accepted")
			}

			if strings.Contains(err.Error(), "test-only-password") {
				t.Fatal("configuration error disclosed credentials")
			}
		})
	}
}

func TestNATSOptionsUseOwnInboxAndDisableReconnectReplay(t *testing.T) {
	config, err := LoadConfig(func(key string) string { return validEnvironment()[key] })
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := NewNATSPublisher(config)
	if err != nil {
		t.Fatal(err)
	}

	opts := nats.GetDefaultOptions()
	for _, option := range publisher.options {
		if err := option(&opts); err != nil {
			t.Fatal("invalid NATS option")
		}
	}
	if opts.User != "node-edge-1" || opts.InboxPrefix != "_INBOX.node-edge-1" {
		t.Fatal("node authentication or response subject escaped its ACL")
	}

	if opts.ReconnectBufSize != -1 {
		t.Fatal("reconnect would replay historical measurements")
	}

	if opts.AsyncErrorCB == nil || opts.ReconnectErrCB == nil {
		t.Fatal("NATS authorization and reconnect failures must be observable")
	}

	if !opts.RetryOnFailedConnect || opts.MaxReconnect != -1 {
		t.Fatal("agent would stop recovering after NATS startup failure")
	}
}

func TestInvalidTLSCAIsRejectedBeforeConnection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, []byte("not a certificate"), 0600); err != nil {
		t.Fatal(err)
	}

	config := Config{NATSURL: "tls://nats:4222", NATSCAFile: path}
	if _, err := NewNATSPublisher(config); err == nil {
		t.Fatal("invalid CA accepted")
	}

	config.NATSCAFile = filepath.Join(t.TempDir(), "missing.pem")
	if _, err := NewNATSPublisher(config); err == nil {
		t.Fatal("missing CA accepted")
	}
}
