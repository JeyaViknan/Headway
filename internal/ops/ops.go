// Package ops serves what every Headway process exposes to operators:
// liveness (/healthz), readiness (/readyz) and Prometheus metrics (/metrics).
package ops

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Readiness answers "should work be routed to this process right now?".
// It is false while starting, while draining and when the database is unreachable.
type Readiness struct{ ready atomic.Bool }

// Set records whether the process is ready.
func (r *Readiness) Set(ready bool) { r.ready.Store(ready) }

// Ready reports the current state.
func (r *Readiness) Ready() bool { return r.ready.Load() }

var buildInfo = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "headway_build_info",
	Help: "Always 1; labels carry the running version and role.",
}, []string{"version", "role"})

// Mount registers the operator endpoints on mux and publishes build info.
func Mount(mux *http.ServeMux, r *Readiness, version, role string) {
	buildInfo.WithLabelValues(version, role).Set(1)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "ok\n") //nolint:errcheck
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !r.Ready() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ready\n") //nolint:errcheck
	})
	mux.Handle("GET /metrics", promhttp.Handler())
}

// Serve runs an HTTP server until ctx is cancelled, then shuts it down gracefully,
// letting in-flight requests finish.
func Serve(ctx context.Context, addr string, h http.Handler, log *slog.Logger) error {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("http listening", "addr", addr)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Check is the container healthcheck: it asks the local process whether it is ready.
// It lives in the binary because the distroless image has no curl.
func Check(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("HTTP_ADDR %q: %w", addr, err)
	}
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://127.0.0.1:" + port + "/readyz")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("not ready: %s", resp.Status)
	}
	return nil
}
