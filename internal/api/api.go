// Package api is Headway's HTTP front door: producers submit events, operators manage
// tenants, endpoints, signing keys and the DLQ, and ask why a tenant is slow.
package api

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/jeyaviknan/headway/internal/config"
	"github.com/jeyaviknan/headway/internal/db"
	"github.com/jeyaviknan/headway/internal/ops"
)

// Run serves the API until ctx is cancelled.
func Run(ctx context.Context, cfg config.Config, version string, log *slog.Logger) error {
	pool, err := db.Open(ctx, cfg.DatabaseURL, 20)
	if err != nil {
		return err
	}
	defer pool.Close()

	var ready ops.Readiness
	mux := http.NewServeMux()
	ops.Mount(mux, &ready, version, "api")
	ready.Set(true)

	go func() {
		<-ctx.Done()
		ready.Set(false) // stop receiving traffic before the server shuts down
	}()
	return ops.Serve(ctx, cfg.HTTPAddr, mux, log)
}
