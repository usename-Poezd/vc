// Команда api запускает HTTP-сервис или выпускает пропуск по запросу оператора.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dipl/api/internal/mediaresource"
	"dipl/api/internal/meetings"
	"dipl/api/internal/recording"
	"dipl/api/internal/routing"
	"dipl/api/internal/signaling"
	"dipl/api/internal/tokens"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	key := tokens.AccessKey(os.Getenv("API_JWT_SECRET"))
	if len(key) < 32 {
		return errors.New("API_JWT_SECRET must contain at least 32 bytes")
	}

	if len(os.Args) > 1 {
		if os.Args[1] != "issue-token" {
			return errors.New("usage: api [issue-token -user ID (-organizer | -meeting ID)]")
		}

		return issueToken(key, os.Args[2:])
	}

	// Выпуск пропуска не зависит от доступности БД, брокера и медиа-хостов.
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	return serve(ctx, key)
}

func serve(ctx context.Context, key tokens.AccessKey) error {
	allowAnonymous, err := anonymousMeetings()
	if err != nil {
		return err
	}
	resources, keys, err := nodes()
	if err != nil {
		return err
	}
	publicURL, err := publicAPIURL()
	if err != nil {
		return err
	}

	db, err := pgxpool.New(ctx, "user=api connect_timeout=3 timezone=UTC")
	if err != nil {
		return errors.New("invalid PostgreSQL configuration")
	}
	defer db.Close()

	if err := db.Ping(ctx); err != nil {
		return errors.New("cannot connect to PostgreSQL as api")
	}

	nc, err := broker()
	if err != nil {
		return err
	}
	defer nc.Close()

	media, err := mediaresource.New(resources)
	if err != nil {
		return fmt.Errorf("initialize media management: %w", err)
	}
	sessions := meetings.NewSessionStore(db, media)
	stopMedia := meetings.StartMediaLifecycle(ctx, db, media, sessions)
	defer stopMedia()
	stopExpiry := meetings.StartMeetingExpiry(ctx, db, media)
	defer stopExpiry()

	router, err := routing.New(ctx, nc, resources)
	if err != nil {
		return fmt.Errorf("initialize routing: %w", err)
	}

	recorder, err := recording.New(ctx, db, nc, resources, func(node, meeting, recordingID string, now time.Time) (string, error) {
		return keys[node].RecorderToken(meeting, recordingID, now)
	})
	if err != nil {
		return err
	}
	defer recorder.Close()

	bridge, err := routing.NewBridgeController(ctx, db, nc, router,
		func(node, meeting, edge, origin, command string, rootStartedAt float64, now time.Time) (string, error) {
			return keys[node].BridgeToken(meeting, edge, origin, command, rootStartedAt, now)
		})
	if err != nil {
		return fmt.Errorf("initialize bridge orchestration: %w", err)
	}
	defer bridge.Close()

	proxy, err := signaling.New(router, keys, sessions, []string{publicURL})
	if err != nil {
		return fmt.Errorf("initialize signaling: %w", err)
	}
	defer proxy.Close()

	placement := tokens.Placement{
		RoutePlanner: router, Keys: keys, PublicURL: publicURL,
	}
	lobby := meetings.NewLobby(ctx, db, key.Verify)
	defer lobby.Close()
	mux := http.NewServeMux()

	// Доступность API не означает, что есть свободный SFU для нового участника.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.Handle("GET /v1/lobby", lobby)
	mux.Handle("/signal/", proxy)
	mux.Handle("/", meetings.New(db, placement, key.Authenticate, key.Issue, allowAnonymous))

	return listen(ctx, mux)
}

func listen(ctx context.Context, handler http.Handler) error {
	address := os.Getenv("API_LISTEN_ADDR")
	if address == "" {
		address = ":8080"
	}
	server := &http.Server{
		Addr:              address,
		Handler:           handler,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       time.Minute,
	}

	result := make(chan error, 1)
	go func() { result <- server.ListenAndServe() }()

	select {
	case err := <-result:
		return err

	case <-ctx.Done():
		// Сигнал уже отменил ctx. Для завершения принятых запросов нужен отдельный срок.
		stop, done := context.WithTimeout(context.Background(), 8*time.Second)
		defer done()
		return server.Shutdown(stop)
	}
}
