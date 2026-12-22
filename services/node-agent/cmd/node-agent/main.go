package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"dipl/node-agent/internal/agent"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(logger)

	config, err := agent.LoadConfig(os.Getenv)
	if err != nil {
		logger.Error("invalid node agent configuration", "reason", err.Error())
		os.Exit(1)
	}

	// Ошибки настройки завершают запуск; недоступность NATS обрабатывается уже агентом.
	publisher, err := agent.NewNATSPublisher(config)
	if err != nil {
		logger.Error("invalid NATS configuration", "reason", err.Error())
		os.Exit(1)
	}

	// Сигналы запускают штатное завершение с финальным снимком draining.
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	logger.Info("node agent started", "node_id", config.NodeID, "role", config.Role)
	agent.Run(ctx, config, publisher, logger)
	logger.Info("node agent stopped", "node_id", config.NodeID)
}
