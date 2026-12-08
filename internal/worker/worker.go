// Package worker runs the delivery side of Headway: it owns endpoints by lease, schedules
// lane heads fairly across tenants and sends signed deliveries.
package worker

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/jeyaviknan/headway/internal/config"
	"github.com/jeyaviknan/headway/internal/db"
	"github.com/jeyaviknan/headway/internal/ops"
)

// Run starts the worker and blocks until ctx is cancelled and the worker has drained.
func Run(ctx context.Context, cfg config.Config, version string, log *slog.Logger) error {
	pool, err := db.Open(ctx, cfg.DatabaseURL, 20)
	if err != nil {
		return err
	}
	defer pool.Close()

	var ready ops.Readiness
	mux := http.NewServeMux()
	ops.Mount(mux, &ready, version, "worker")
	ready.Set(true)

	go func() {
		<-ctx.Done()
		ready.Set(false)
	}()
	return ops.Serve(ctx, cfg.HTTPAddr, mux, log)
}
