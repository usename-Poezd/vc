package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// NATSPublisher отправляет актуальные снимки в существующий бакет nodes.
// Соединение устанавливается при первой публикации, а не при создании.
type NATSPublisher struct {
	config     Config
	options    []nats.Option
	connection *nats.Conn
	js         jetstream.JetStream
	bound      bool
}

// NewNATSPublisher готовит параметры подключения и заранее проверяет доверенные CA.
func NewNATSPublisher(c Config) (*NATSPublisher, error) {
	username := "node-" + c.NodeID
	options := []nats.Option{
		nats.Name(username), nats.UserInfo(username, c.NATSPassword),
		nats.CustomInboxPrefix("_INBOX." + username),

		nats.Timeout(500 * time.Millisecond), nats.ReconnectWait(time.Second),
		nats.MaxReconnects(-1), nats.RetryOnFailedConnect(true),
		// Ноль вернул бы буфер по умолчанию в 8 МиБ; только -1 отключает повторную отправку.
		nats.ReconnectBufSize(-1),
		nats.PingInterval(time.Second), nats.MaxPingsOutstanding(3),

		// Текст ошибок может раскрыть внутренние адреса, поэтому журналируем без него.
		nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {
			slog.Warn("NATS asynchronous error; check node credentials and subject permissions")
		}),
		nats.ReconnectErrHandler(func(*nats.Conn, error) {
			slog.Warn("NATS reconnect failed; check connectivity, TLS and node credentials")
		}),
	}

	if strings.HasPrefix(c.NATSURL, "tls://") {
		pem, err := os.ReadFile(c.NATSCAFile)
		if err != nil {
			return nil, errors.New("cannot read NATS_CA_FILE")
		}

		roots, err := x509.SystemCertPool()
		if err != nil {
			roots = x509.NewCertPool()
		}
		if !roots.AppendCertsFromPEM(pem) {
			return nil, errors.New("NATS_CA_FILE contains no valid CA certificates")
		}

		options = append(options, nats.Secure(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}))
	}

	return &NATSPublisher{config: c, options: options}, nil
}

// Publish ждёт подтверждения снимка без повторной отправки устаревших измерений.
func (p *NATSPublisher) Publish(ctx context.Context, snapshot Snapshot) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	if p.connection == nil {
		connection, err := nats.Connect(p.config.NATSURL, p.options...)
		if err != nil {
			return errors.New("NATS connection unavailable")
		}

		p.connection = connection
		p.js, err = jetstream.New(connection)
		if err != nil {
			connection.Close()
			p.connection = nil
			return errors.New("cannot initialize JetStream client")
		}
	}

	if !p.connection.IsConnected() {
		return errors.New("NATS disconnected; snapshot discarded")
	}

	generation := p.connection.Stats().Reconnects
	if !p.bound {
		// Создание бакета, TTL и история принадлежат инфраструктуре.
		// Подключение требует лишь разрешённого ACL запроса $JS.API.STREAM.INFO.KV_nodes.
		if _, err := p.js.KeyValue(ctx, "nodes"); err != nil {
			return errors.New("nodes KV bucket unavailable")
		}
		p.bound = true
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !p.connection.IsConnected() {
		return errors.New("NATS disconnected; snapshot discarded")
	}

	data, err := json.Marshal(snapshot)
	if err != nil {
		return errors.New("cannot encode node snapshot")
	}

	if p.connection.Stats().Reconnects != generation {
		return errors.New("NATS reconnected during publication; snapshot discarded")
	}

	// Стандартная тема KV даёт PubAck без неявных повторов KV.Put при отсутствии ответа.
	// Устаревшее измерение повторно не отправляем.
	_, err = p.js.Publish(ctx, "$KV.nodes.nodes."+p.config.NodeID, data,
		jetstream.WithExpectStream("KV_nodes"), jetstream.WithRetryAttempts(0))
	if err != nil {
		return errors.New("node snapshot not acknowledged")
	}

	return nil
}

// Close закрывает соединение, если оно было установлено.
func (p *NATSPublisher) Close() {
	if p.connection != nil {
		p.connection.Close()
	}
}
