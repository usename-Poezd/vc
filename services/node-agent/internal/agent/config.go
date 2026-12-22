package agent

import (
	"errors"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Config загружается один раз; учётные данные не должны попадать в журналы и телеметрию.
type Config struct {
	NodeID, Role, PublicWSURL         string
	NICSource, NICInterface           string
	MetricsURL, HealthURL             string
	NATSURL, NATSPassword, NATSCAFile string
	UplinkCapMbps                     float64
	Window                            time.Duration
}

var nodeIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// LoadConfig читает окружение и отклоняет небезопасные адреса и идентификаторы.
// Ошибки не содержат исходных значений, среди которых могут быть секреты.
func LoadConfig(getenv func(string) string) (Config, error) {
	c := Config{
		NodeID: getenv("NODE_ID"), Role: getenv("NODE_ROLE"), PublicWSURL: getenv("PUBLIC_WS_URL"),
		NICSource: getenv("NIC_SOURCE"), NICInterface: getenv("NIC_INTERFACE"),
		MetricsURL: getenv("LIVEKIT_METRICS_URL"), HealthURL: getenv("LIVEKIT_HEALTH_URL"),
		NATSURL: getenv("NATS_URL"), NATSPassword: getenv("NATS_PASSWORD"), NATSCAFile: getenv("NATS_CA_FILE"),
		Window: 6 * time.Second,
	}

	if !nodeIDPattern.MatchString(c.NodeID) {
		return Config{}, errors.New("NODE_ID must be one safe NATS token of 1–128 characters")
	}
	if c.Role != "origin" && c.Role != "edge" {
		return Config{}, errors.New("NODE_ROLE must be origin or edge")
	}
	if !validURL(c.PublicWSURL, "ws", "wss") {
		return Config{}, errors.New("PUBLIC_WS_URL must be a ws or wss URL without credentials")
	}

	var err error
	c.UplinkCapMbps, err = strconv.ParseFloat(getenv("UPLINK_CAP_MBPS"), 64)
	if err != nil || !finite(c.UplinkCapMbps) || c.UplinkCapMbps <= 0 {
		return Config{}, errors.New("UPLINK_CAP_MBPS must be finite and positive")
	}

	if c.NICSource != "host" && c.NICSource != "livekit_metrics" {
		return Config{}, errors.New("NIC_SOURCE must be host or livekit_metrics")
	}
	if c.NICSource == "host" && (c.NICInterface == "" || strings.ContainsAny(c.NICInterface, ":/\n\r\t ")) {
		return Config{}, errors.New("NIC_INTERFACE must identify one host interface")
	}

	if !validURL(c.MetricsURL, "http", "https") {
		return Config{}, errors.New("LIVEKIT_METRICS_URL must be an HTTP URL without credentials")
	}
	if !validURL(c.HealthURL, "http", "https") {
		return Config{}, errors.New("LIVEKIT_HEALTH_URL must be an HTTP URL without credentials")
	}

	if !validURL(c.NATSURL, "nats", "tls") {
		return Config{}, errors.New("NATS_URL must be one nats or tls URL without credentials")
	}
	if c.NATSPassword == "" {
		return Config{}, errors.New("NATS_PASSWORD is required")
	}
	if strings.HasPrefix(c.NATSURL, "tls://") && c.NATSCAFile == "" {
		return Config{}, errors.New("NATS_CA_FILE is required for TLS")
	}

	if raw := getenv("WINDOW_SECONDS"); raw != "" {
		seconds, err := strconv.Atoi(raw)
		if err != nil || seconds < 5 || seconds > 10 {
			return Config{}, errors.New("WINDOW_SECONDS must be an integer from 5 to 10")
		}

		c.Window = time.Duration(seconds) * time.Second
	}

	return c, nil
}

func validURL(raw string, schemes ...string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return false
	}

	for _, scheme := range schemes {
		if u.Scheme == scheme {
			return true
		}
	}

	return false
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }
