// Command headway is the single binary behind every Headway process.
// The first argument picks the role: api, worker, migrate or healthcheck.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/jeyaviknan/headway/internal/api"
	"github.com/jeyaviknan/headway/internal/config"
	"github.com/jeyaviknan/headway/internal/db"
	"github.com/jeyaviknan/headway/internal/ops"
	"github.com/jeyaviknan/headway/internal/worker"
)

// version is stamped at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	role := os.Args[1]

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(2)
	}
	if role == "healthcheck" {
		if err := ops.Check(cfg.HTTPAddr); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})).
		With("role", role, "version", version)

	// SIGTERM (docker stop, rolling deploy) and SIGINT cancel ctx; each role drains on its own terms.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	switch role {
	case "api":
		err = api.Run(ctx, cfg, version, log)
	case "worker":
		err = worker.Run(ctx, cfg, version, log)
	case "migrate":
		err = migrate(ctx, cfg, log)
	default:
		usage()
	}
	if err != nil {
		log.Error("exited with error", "err", err)
		os.Exit(1)
	}
	log.Info("exited cleanly")
}

func migrate(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	pool, err := db.Open(ctx, cfg.DatabaseURL, 2)
	if err != nil {
		return err
	}
	defer pool.Close()
	applied, err := db.Migrate(ctx, pool)
	if err != nil {
		return err
	}
	log.Info("migrations applied", "applied", applied)
	return nil
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: headway api|worker|migrate|healthcheck")
	os.Exit(2)
}
