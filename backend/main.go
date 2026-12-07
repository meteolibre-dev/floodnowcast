package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg := LoadConfig()

	ctx := context.Background()
	gcsStore, err := NewGCSStore(ctx)
	if err != nil {
		logger.Error("failed to initialize GCS store", "error", err)
		os.Exit(1)
	}
	defer gcsStore.Close()

	service := NewFloodService(cfg, gcsStore, logger)
	srv := NewServer(cfg, service, logger)

	addr := cfg.Host + ":" + cfg.Port
	httpServer := &http.Server{
		Addr:              addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting floodnowcast backend",
			"addr", addr,
			"ref_bucket", cfg.RefBucket,
			"ref_prefix", cfg.RefPrefix,
			"live_bucket", cfg.LiveBucket,
			"live_prefix", cfg.LivePrefix,
			"live_ttl_sec", int(cfg.LiveTTL.Seconds()),
			"vigicrues_ttl_sec", int(cfg.VigicruesTTL.Seconds()),
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	case sig := <-sigCh:
		logger.Info("shutting down gracefully", "signal", sig.String())
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			logger.Error("graceful shutdown failed", "error", err)
			os.Exit(1)
		}
	}
}
