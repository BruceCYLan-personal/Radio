package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/api"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/config"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/topology"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/trunk"
)

func main() {
	configPath := flag.String("config", "", "Path to JSON configuration file")
	udpAddr := flag.String("udp", "", "Override UDP listen address (default :5000)")
	httpAddr := flag.String("http", "", "Override HTTP control API listen address (default :8080)")
	floorTimeoutMs := flag.Int("floor-timeout-ms", 0, "Override floor inactivity timeout in milliseconds (default 2000)")
	logLevel := flag.String("log-level", "info", "Log level: debug, info, warn, error")
	flag.Parse()

	logger := newLogger(*logLevel)

	cfg := config.Default()
	if *configPath != "" {
		loaded, err := config.Load(*configPath)
		if err != nil {
			logger.Error("failed to load config", "err", err)
			os.Exit(1)
		}
		cfg = loaded
	}
	if *udpAddr != "" {
		cfg.UDPAddr = *udpAddr
	}
	if *httpAddr != "" {
		cfg.HTTPAddr = *httpAddr
	}
	if *floorTimeoutMs > 0 {
		cfg.FloorTimeoutMs = *floorTimeoutMs
	}

	store := topology.NewStore()
	if err := cfg.ApplyToStore(store); err != nil {
		logger.Error("failed to initialize topology", "err", err)
		os.Exit(1)
	}

	trunkServer := trunk.NewServer(store, trunk.Options{
		FloorTimeout:      cfg.FloorTimeout(),
		SweepInterval:     cfg.SweepInterval(),
		RequireMembership: cfg.ShouldRequireMembership(),
		Logger:            logger,
	})

	httpHandler := api.NewHandler(store, trunkServer)
	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           httpHandler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 2)

	go func() {
		logger.Info("starting UDP trunking server (login verification disabled)",
			"udpAddr", cfg.UDPAddr,
			"floorTimeout", cfg.FloorTimeout(),
			"requireMembership", cfg.ShouldRequireMembership(),
		)
		if err := trunkServer.ListenAndServe(ctx, cfg.UDPAddr); err != nil {
			errCh <- err
		}
	}()

	go func() {
		logger.Info("starting HTTP control API (unauthenticated)", "httpAddr", cfg.HTTPAddr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		logger.Error("server error", "err", err)
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Warn("HTTP shutdown error", "err", err)
	}
	logger.Info("trunking server stopped")
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}
