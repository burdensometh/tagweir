package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"tagweir/internal/backfill"
	"tagweir/internal/ledger"
	"tagweir/internal/versions"
	"tagweir/internal/watermark"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{}))
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	if err := run(ctx, logger, os.Args[1:]); err != nil {
		logger.Error("tagweir exited", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, args []string) error {
	if len(args) == 0 {
		return usage()
	}
	role := args[0]
	switch role {
	case "server", "migrate", "backfill", "publisher", "subscriber", "redrive", "health", "load", "export", "position":
	default:
		return usage()
	}
	cfg, err := settings(role)
	if err != nil {
		return err
	}
	switch role {
	case "load", "health", "export", "position":
		return runClient(ctx, logger, cfg, role, args[1:])
	}

	if role != "redrive" && len(args) != 1 {
		return fmt.Errorf("%s takes configuration from the environment", role)
	}
	open, cancel := context.WithTimeout(ctx, 15*time.Second)
	db, err := ledger.Open(open, cfg.database, cfg.connections)
	cancel()
	if err != nil {
		return fmt.Errorf("connect to ledger: %w", err)
	}
	defer db.Close()
	jobs := backfill.New(db, cfg.backfillFailures)
	delivery := watermark.New(db)

	switch role {
	case "migrate":
		migration, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		return db.Migrate(migration)
	case "backfill":
		jobs.Run(ctx, logger, cfg.backfillInterval)
	case "publisher":
		delivery.RunPublisher(ctx, logger, cfg.broker, cfg.deliveryIdle)
	case "subscriber":
		delivery.RunSubscriber(ctx, logger, cfg.broker, cfg.deliveryIdle, cfg.receiptPage)
	case "redrive":
		return redrive(ctx, cfg.broker, delivery, args[1:])
	case "server":
		api := versions.New(logger, db, jobs, delivery, cfg.api)
		return serve(ctx, logger, cfg, api)
	}
	return nil
}

func usage() error {
	return errors.New("usage: tagweir {migrate|server|backfill|publisher|subscriber|redrive|health|load|export|position}")
}

func serve(ctx context.Context, logger *slog.Logger, c config, api http.Handler) error {
	server := &http.Server{
		Addr:              c.listen,
		Handler:           api,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      c.api.ExportTimeout + 3*time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    32 * 1024,
		BaseContext:       func(_ net.Listener) context.Context { return ctx },
	}
	result := make(chan error, 1)
	go func() { result <- server.ListenAndServe() }()
	logger.Info("tag request listener started", "address", c.listen, "pid", os.Getpid())
	select {
	case err := <-result:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}
	drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(drain); err != nil {
		_ = server.Close()
		return err
	}
	err := <-result
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
