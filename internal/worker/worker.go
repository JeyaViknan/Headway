// Package worker runs the delivery side of Headway: it owns endpoints by lease, schedules
// lane heads fairly across tenants and sends signed deliveries.
//
// Shutdown (SIGTERM) is a drain: the worker turns unready, marks itself draining so the
// other workers take over its endpoints, stops starting new sends, lets in-flight sends
// finish (up to DRAIN_TIMEOUT), records their results, releases each endpoint as soon as
// it is idle, and exits. Only delivered events are acknowledged; anything abandoned at
// the deadline is sent again by the next owner, with the same delivery id.
package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	mrand "math/rand/v2"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jeyaviknan/headway/internal/config"
	"github.com/jeyaviknan/headway/internal/db"
	"github.com/jeyaviknan/headway/internal/lanes"
	"github.com/jeyaviknan/headway/internal/ops"
)

// Run starts the worker and blocks until ctx is cancelled and the worker has drained.
func Run(ctx context.Context, cfg config.Config, version string, log *slog.Logger) error {
	// Database work must outlive ctx: the drain still records results and releases leases.
	life, endLife := context.WithCancel(context.WithoutCancel(ctx))
	defer endLife()

	pool, err := db.Open(ctx, cfg.DatabaseURL, int32(min(64, 8+cfg.MaxInFlight/8)))
	if err != nil {
		return err
	}
	defer pool.Close()

	w := New(pool, cfg, version, log)
	log = log.With("worker", w.ID)

	var ready ops.Readiness
	mux := http.NewServeMux()
	ops.Mount(mux, &ready, version, "worker")
	httpDone := make(chan error, 1)
	go func() { httpDone <- ops.Serve(life, cfg.HTTPAddr, mux, log) }()

	w.Healthy = ready.Set
	w.Run(life, ctx.Done())
	ready.Set(false)
	endLife()
	return <-httpDone
}

// Worker is one delivery process. New + Run are split so tests can run several workers in
// one process against a test database.
type Worker struct {
	ID      string
	Healthy func(bool)

	pool    *pgxpool.Pool
	cfg     config.Config
	version string
	log     *slog.Logger
}

// New prepares a worker; its id is the configured name plus a random suffix, so a
// restarted process is a new member and never mistaken for its previous incarnation.
func New(pool *pgxpool.Pool, cfg config.Config, version string, log *slog.Logger) *Worker {
	b := make([]byte, 3)
	rand.Read(b) //nolint:errcheck
	id := cfg.WorkerName + "-" + hex.EncodeToString(b)
	return &Worker{ID: id, Healthy: func(bool) {}, pool: pool, cfg: cfg, version: version, log: log.With("worker", id)}
}

// Run delivers until stop is closed, then drains and returns. life bounds database work.
func (w *Worker) Run(life context.Context, stop <-chan struct{}) {
	cfg := w.cfg
	events := make(chan leaseEvent, 256)
	releases := make(chan lanes.Fence, 4096)
	drain := make(chan struct{})
	ackIn := make(chan ackItem, 2*cfg.MaxInFlight+64)
	acked := make(chan ackDone, 64)

	lm := &leaseManager{pool: w.pool, cfg: cfg, log: w.log, id: w.ID, name: cfg.WorkerName, version: w.version,
		owned: map[string]int64{}, asked: map[string]bool{}, healthy: w.Healthy,
		events: events, releases: releases, drain: drain}
	ack := &acker{pool: w.pool, workerID: w.ID, log: w.log, in: ackIn, out: acked, maxBatch: 256, giveUp: cfg.LeaseTTL}

	sendCtx, cancelSend := context.WithCancel(life)
	defer cancelSend()
	snd := newSender(w.version, cfg.AllowPrivate, cfg.DefaultPause, cfg.MaxPause)
	snd.userAgent += " (" + w.ID + ")" // lets a partner tell which worker sent a request
	sch := &scheduler{
		cfg: cfg, log: w.log, pool: w.pool, workerID: w.ID,
		send: snd,
		now:  time.Now, rand: mrand.New(mrand.NewPCG(mrand.Uint64(), mrand.Uint64())),
		bg: life, sendCtx: sendCtx, cancelSend: cancelSend, quit: make(chan struct{}),
		eps: map[string]*endpoint{}, tenants: map[string]*tenantState{}, drr: newDRR(),
		leaseEv: events, releases: releases, ackIn: ackIn, acked: acked,
		results: make(chan sendDone, cfg.MaxInFlight), refilled: make(chan refillDone, 64),
		polled: make(chan pollDone, 1), configs: make(chan configDone, 4),
	}

	lmCtx, stopLM := context.WithCancel(life)
	lmDone := make(chan struct{})
	go func() { lm.run(lmCtx, life); close(lmDone) }()
	ackDone := make(chan struct{})
	go func() { ack.run(life); close(ackDone) }()

	w.log.Info("worker started", "max_in_flight", cfg.MaxInFlight, "lease_ttl", cfg.LeaseTTL)
	schedStop := make(chan struct{})
	go func() {
		<-stop
		w.Healthy(false)
		close(drain) // peers stop assigning endpoints to this worker
		close(schedStop)
	}()
	sch.run(schedStop)

	close(ackIn)
	<-ackDone
	stopLM()
	<-lmDone
	// Releases the scheduler sent but the lease manager had not processed yet are covered
	// by the final release-all.
	ctx, cancel := context.WithTimeout(life, 5*time.Second)
	defer cancel()
	lm.shutdown(ctx)
	w.log.Info("worker stopped")
}
