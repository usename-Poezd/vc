package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"dipl/recorder/internal/recording"
	"dipl/recorder/internal/storage"
	"github.com/nats-io/nats.go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := run(ctx); err != nil {
		// Не выводим текст ошибок SDK: он может содержать URL и заголовки.
		slog.Error("не удалось запустить Recorder: проверьте настройки, права тома и доступность NATS")
		os.Exit(1)
	}
}

func endpoint(key string) (*url.URL, error) {
	u, err := url.Parse(os.Getenv(key))
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" {
		return nil, errors.New("неверный адрес " + key)
	}
	return u, nil
}

func run(ctx context.Context) error {
	natsURL, err := endpoint("NATS_URL")
	if err != nil {
		return err
	}
	s3URL, err := endpoint("S3_ENDPOINT")
	if err != nil {
		return err
	}
	livekit, err := endpoint("LIVEKIT_URL")
	if err != nil || livekit.Scheme != "ws" {
		return errors.New("требуется локальный LiveKit")
	}

	limit, err := strconv.ParseInt(os.Getenv("SPOOL_MIB"), 10, 32)
	if err != nil || limit <= 0 || limit > 32768 {
		return errors.New("SPOOL_MIB вне диапазона")
	}
	password, secret := os.Getenv("NATS_PASSWORD"), os.Getenv("S3_SECRET_ACCESS_KEY")
	if password == "" || secret == "" {
		return errors.New("не заданы пароли сервисных ролей")
	}

	opts := []nats.Option{
		nats.Name("recorder"), nats.UserInfo("recorder", password), nats.CustomInboxPrefix("_INBOX.recorder"),
		nats.MaxReconnects(-1), nats.ReconnectBufSize(-1), nats.ReconnectWait(time.Second),
		nats.PingInterval(2 * time.Second), nats.MaxPingsOutstanding(2),
		nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {
			slog.Warn("ошибка NATS: проверьте подписку и права Recorder")
		}),
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil

	if natsURL.Scheme == "tls" && s3URL.Scheme == "https" {
		pem, err := os.ReadFile(os.Getenv("CA_FILE"))
		if err != nil {
			return err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return errors.New("отсутствует доверенный CA")
		}

		config := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
		opts = append(opts, nats.Secure(config.Clone()))
		transport.TLSClientConfig = config
	} else if natsURL.Scheme != "nats" || s3URL.Scheme != "http" || os.Getenv("CA_FILE") != "" {
		return errors.New("несогласованные настройки TLS")
	}

	nc, err := nats.Connect(natsURL.String(), opts...)
	if err != nil {
		return err
	}
	defer nc.Close()

	client := &http.Client{Transport: transport, Timeout: 30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	store := storage.New(s3URL.String(), secret, client)
	return recording.Run(ctx, nc, store, os.Getenv("NODE_ID"), livekit.String(), "/spool", limit<<20)
}
