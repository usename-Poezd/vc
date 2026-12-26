package main

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dipl/bridge/internal/audio"
	"dipl/bridge/internal/control"
	"github.com/nats-io/nats.go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx); err != nil {
		slog.Error("не удалось запустить Bridge: проверьте настройки, NATS и права подписки")
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	node, endpoint := os.Getenv("NODE_ID"), os.Getenv("LIVEKIT_URL")
	password, ca := os.Getenv("NATS_PASSWORD"), os.Getenv("NATS_CA_FILE")
	u, err := url.Parse(os.Getenv("NATS_URL"))
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" || password == "" {
		return errors.New("неверные настройки NATS")
	}
	user := "bridge-" + node
	serve := control.Run
	switch os.Getenv("AUDIO_ONLY") {
	case "true":
		user = "audio-" + node
		serve = audio.Run
	case "", "false":
	default:
		return errors.New("неверный режим сервиса")
	}
	opts := []nats.Option{
		nats.Name(user), nats.UserInfo(user, password), nats.MaxReconnects(-1),
		nats.NoEcho(),
		nats.ReconnectBufSize(-1), nats.ReconnectWait(time.Second),
		nats.PingInterval(2 * time.Second), nats.MaxPingsOutstanding(2),
		nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {
			slog.Warn("ошибка NATS: проверьте доступность и права Bridge")
		}),
	}
	if u.Scheme == "tls" && ca != "" {
		opts = append(opts, nats.RootCAs(ca))
	} else if u.Scheme != "nats" || ca != "" {
		return errors.New("несогласованные настройки TLS")
	}
	nc, err := nats.Connect(u.String(), opts...)
	if err != nil {
		return err
	}
	defer nc.Close()
	return serve(ctx, nc, node, endpoint)
}
