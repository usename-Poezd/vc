package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"dipl/api/internal/identifier"
	"dipl/api/internal/routing"
	"dipl/api/internal/tokens"
	"github.com/nats-io/nats.go"
)

func anonymousMeetings() (bool, error) {
	switch os.Getenv("ALLOW_ANONYMOUS_MEETINGS") {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, errors.New("ALLOW_ANONYMOUS_MEETINGS must be true or false")
	}
}

// LIVEKIT_NODES связывает ресурс с префиксом доверенной конфигурации.
// Адреса и ключи никогда не читаются из телеметрии Node Agent.
func nodes() (map[string]routing.Resource, map[string]tokens.LiveKitKey, error) {
	resources := make(map[string]routing.Resource)
	keys := make(map[string]tokens.LiveKitKey)
	used := map[string]bool{os.Getenv("API_JWT_SECRET"): true}

	for entry := range strings.SplitSeq(os.Getenv("LIVEKIT_NODES"), ",") {
		node, prefix, found := strings.Cut(entry, ":")
		if !found || !identifier.Valid(node) || resources[node].ID != "" || !identifier.Valid(prefix) {
			return nil, nil, errors.New("invalid LIVEKIT_NODES: expected node_id:env_prefix")
		}
		apiKey := os.Getenv(prefix + "_LIVEKIT_API_KEY")
		secret := os.Getenv(prefix + "_LIVEKIT_API_SECRET")
		controlToken := os.Getenv(prefix + "_CONTROL_TOKEN")
		if apiKey == "" || len(secret) < 32 || used[secret] || len(controlToken) < 32 || used[controlToken] || controlToken == secret {
			return nil, nil, fmt.Errorf("missing, short or reused credentials for %s", node)
		}
		signaling := os.Getenv(prefix + "_SIGNALING_URL")
		control := os.Getenv(prefix + "_CONTROL_URL")
		for _, address := range []struct{ value, field, plain, secure string }{
			{signaling, "SIGNALING_URL", "ws", "wss"},
			{control, "CONTROL_URL", "http", "https"},
		} {
			u, err := url.Parse(address.value)
			if err != nil || u.Hostname() == "" || (u.Scheme != address.plain && u.Scheme != address.secure) ||
				u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery {
				return nil, nil, fmt.Errorf("invalid %s_%s", prefix, address.field)
			}
		}
		var recorder bool
		switch os.Getenv(prefix + "_RECORDER_ENABLED") {
		case "true":
			recorder = true
		case "false":
		default:
			return nil, nil, fmt.Errorf("%s_RECORDER_ENABLED must be true or false", prefix)
		}
		used[secret], used[controlToken] = true, true
		resources[node] = routing.Resource{ID: node, SignalingURL: signaling, ManagementURL: control,
			ManagementToken: controlToken, Recorder: recorder}
		keys[node] = tokens.LiveKitKey{APIKey: apiKey, Secret: []byte(secret)}
	}
	return resources, keys, nil
}

func broker() (*nats.Conn, error) {
	addr, err := url.Parse(os.Getenv("NATS_URL"))
	password := os.Getenv("NATS_PASSWORD")
	if err != nil || addr.Hostname() == "" || addr.User != nil || (addr.Scheme != "nats" && addr.Scheme != "tls") || password == "" {
		return nil, errors.New("invalid NATS_URL or missing NATS_PASSWORD")
	}

	opts := []nats.Option{
		nats.UserInfo("api", password),
		// ACL брокера разрешает ответы только в пространстве имён API.
		nats.CustomInboxPrefix("_INBOX.api"),
		nats.MaxReconnects(-1),
		// После разрыва связи не отправляем отложенные изменения маршрутов.
		nats.ReconnectBufSize(-1),
		nats.ReconnectWait(time.Second),
		nats.PingInterval(2 * time.Second),
		nats.MaxPingsOutstanding(2),
	}

	if addr.Scheme == "tls" {
		opts = append(opts, nats.RootCAs(os.Getenv("NATS_CA_FILE")))
	}

	return nats.Connect(addr.String(), opts...)
}
