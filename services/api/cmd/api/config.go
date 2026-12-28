package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"dipl/api/internal/identifier"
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

// LIVEKIT_NODES связывает ID из реестра с ролью и префиксом переменных окружения.
// Ключи подписи и внутренние адреса Bridge не поступают в реестр Node Agent.
func nodes() (map[string]string, map[string]tokens.LiveKitKey, map[string]string, error) {
	roles := make(map[string]string)
	keys := make(map[string]tokens.LiveKitKey)
	bridgeURLs := make(map[string]string)
	used := map[string]bool{os.Getenv("API_JWT_SECRET"): true}

	for entry := range strings.SplitSeq(os.Getenv("LIVEKIT_NODES"), ",") {
		node, rest, _ := strings.Cut(entry, ":")
		role, prefix, _ := strings.Cut(rest, ":")
		validRole := role == "origin" || role == "edge"
		if !identifier.Valid(node) || roles[node] != "" || !validRole || !identifier.Valid(prefix) {
			return nil, nil, nil, errors.New("invalid LIVEKIT_NODES: expected node_id:role:env_prefix")
		}

		apiKey := os.Getenv(prefix + "_LIVEKIT_API_KEY")
		secret := os.Getenv(prefix + "_LIVEKIT_API_SECRET")
		if apiKey == "" || len(secret) < 32 || used[secret] {
			return nil, nil, nil, fmt.Errorf("missing, short or reused LiveKit credentials for %s", node)
		}

		if address := os.Getenv(prefix + "_BRIDGE_WS_URL"); address != "" {
			u, err := url.Parse(address)
			if err != nil || u.Hostname() == "" || (u.Scheme != "ws" && u.Scheme != "wss") || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery {
				return nil, nil, nil, fmt.Errorf("invalid %s_BRIDGE_WS_URL", prefix)
			}
			bridgeURLs[node] = address
		}

		used[secret] = true
		roles[node] = role
		keys[node] = tokens.LiveKitKey{APIKey: apiKey, Secret: []byte(secret)}
	}

	return roles, keys, bridgeURLs, nil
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
