// Package api is Headway's HTTP front door: producers submit events, operators manage
// tenants, endpoints, signing keys and the DLQ, and ask why a tenant is slow.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/jeyaviknan/headway/internal/admin"
	"github.com/jeyaviknan/headway/internal/config"
	"github.com/jeyaviknan/headway/internal/db"
	"github.com/jeyaviknan/headway/internal/ingest"
	"github.com/jeyaviknan/headway/internal/lanes"
	"github.com/jeyaviknan/headway/internal/ops"
)

// MaxBatch is the most events one request may carry.
const MaxBatch = 1000

var (
	mAccepted = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "headway_events_accepted_total",
		Help: "Events accepted (new, not idempotent repeats), by tenant.",
	}, []string{"tenant"})
	mRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "headway_api_requests_total",
		Help: "API requests by route and status code.",
	}, []string{"route", "code"})
	mAcceptSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "headway_accept_seconds",
		Help:    "Time to accept one POST /v1/events request (validation and the accept transaction).",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
	})
)

// Run serves the API until ctx is cancelled.
func Run(ctx context.Context, cfg config.Config, version string, log *slog.Logger) error {
	pool, err := db.Open(ctx, cfg.DatabaseURL, 40)
	if err != nil {
		return err
	}
	defer pool.Close()

	var ready ops.Readiness
	mux := http.NewServeMux()
	ops.Mount(mux, &ready, version, "api")
	New(pool, cfg.AdminToken, log).Mount(mux)
	ready.Set(true)

	go exportBacklog(ctx, pool, log)
	go func() {
		<-ctx.Done()
		ready.Set(false) // stop receiving traffic before the server shuts down
	}()
	return ops.Serve(ctx, cfg.HTTPAddr, mux, log)
}

// Server holds the API handlers.
type Server struct {
	pool       *pgxpool.Pool
	adminToken string
	log        *slog.Logger
}

// New returns the API handlers.
func New(pool *pgxpool.Pool, adminToken string, log *slog.Logger) *Server {
	return &Server{pool: pool, adminToken: adminToken, log: log}
}

// Mount registers every API route.
func (s *Server) Mount(mux *http.ServeMux) {
	route := func(pattern string, h http.HandlerFunc) {
		mux.Handle(pattern, instrument(pattern, h))
	}
	route("POST /v1/events", s.postEvents)
	route("GET /v1/events/{id}", s.admin(s.getEvent))
	route("PUT /v1/tenants/{id}", s.admin(s.putTenant))
	route("PUT /v1/endpoints/{id}", s.admin(s.putEndpoint))
	route("GET /v1/endpoints/{id}/keys", s.admin(s.getKeys))
	route("POST /v1/endpoints/{id}/keys/rotate", s.admin(s.rotateKey))
	route("POST /v1/endpoints/{id}/keys/{version}/retire", s.admin(s.retireKey))
	route("GET /v1/dlq", s.admin(s.getDLQ))
	route("POST /v1/dlq/replay", s.admin(s.replay))
	route("GET /v1/tenants/{id}/why", s.admin(s.why))
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

func instrument(route string, h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, code: 200}
		h(rec, r)
		mRequests.WithLabelValues(route, strconv.Itoa(rec.code)).Inc()
	})
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if len(h) > 7 && strings.EqualFold(h[:7], "bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

func (s *Server) admin(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(bearer(r)), []byte(s.adminToken)) != 1 {
			writeError(w, http.StatusUnauthorized, "admin token required")
			return
		}
		h(w, r)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v) //nolint:errcheck
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// fail maps store errors to status codes.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, admin.ErrInvalid), errors.Is(err, ingest.ErrInvalid):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, admin.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, admin.ErrConflict):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, context.Canceled):
		writeError(w, 499, "client went away")
	default:
		s.log.Error("request failed", "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func decode(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, "body too large")
		return false
	}
	if err := json.Unmarshal(body, v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return false
	}
	return true
}

// postEvents accepts one event, or {"events": [...]}, for the tenant whose API key is
// presented. The 202 is sent only after the events and their deliveries are committed.
func (s *Server) postEvents(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	tenant, err := admin.TenantByAPIKey(r.Context(), s.pool, bearer(r))
	if errors.Is(err, admin.ErrNotFound) {
		writeError(w, http.StatusUnauthorized, "tenant API key required")
		return
	} else if err != nil {
		s.fail(w, r, err)
		return
	}
	var in struct {
		ingest.Event
		Events []ingest.Event `json:"events"`
	}
	if !decode(w, r, 8<<20, &in) {
		return
	}
	events, single := in.Events, false
	if events == nil {
		events, single = []ingest.Event{in.Event}, true
	}
	if len(events) == 0 || len(events) > MaxBatch {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("send between 1 and %d events", MaxBatch))
		return
	}
	if h := r.Header.Get("Idempotency-Key"); h != "" && single && events[0].IdempotencyKey == "" {
		events[0].IdempotencyKey = h
	}
	out, err := ingest.Accept(r.Context(), s.pool, tenant, events)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	fresh := 0
	for _, a := range out {
		if !a.Duplicate {
			fresh++
		}
	}
	mAccepted.WithLabelValues(tenant).Add(float64(fresh))
	mAcceptSeconds.Observe(time.Since(start).Seconds())
	if single {
		writeJSON(w, http.StatusAccepted, out[0])
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"results": out})
}

func (s *Server) putTenant(w http.ResponseWriter, r *http.Request) {
	var t admin.Tenant
	if !decode(w, r, 64<<10, &t) {
		return
	}
	t.ID = r.PathValue("id")
	out, err := admin.UpsertTenant(r.Context(), s.pool, t)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) putEndpoint(w http.ResponseWriter, r *http.Request) {
	var e admin.Endpoint
	if !decode(w, r, 64<<10, &e) {
		return
	}
	e.ID = r.PathValue("id")
	out, err := admin.UpsertEndpoint(r.Context(), s.pool, e)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) getKeys(w http.ResponseWriter, r *http.Request) {
	keys, err := admin.Keys(r.Context(), s.pool, r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"keys": keys})
}

func (s *Server) rotateKey(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Secret       string `json:"secret"`
		GraceSeconds int    `json:"grace_seconds"` // retire the old key automatically after this; 0 = retire explicitly
	}
	if r.ContentLength != 0 && !decode(w, r, 64<<10, &in) {
		return
	}
	k, err := admin.RotateKey(r.Context(), s.pool, r.PathValue("id"), in.Secret, time.Duration(in.GraceSeconds)*time.Second)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, k)
}

func (s *Server) retireKey(w http.ResponseWriter, r *http.Request) {
	v, err := strconv.Atoi(r.PathValue("version"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "version must be a number")
		return
	}
	if err := admin.RetireKey(r.Context(), s.pool, r.PathValue("id"), v); err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"retired": v})
}

func (s *Server) getDLQ(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	parked, err := lanes.DLQ(r.Context(), s.pool, q.Get("tenant"), q.Get("endpoint"), limit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if parked == nil {
		parked = []lanes.ParkedLane{}
	}
	events := 0
	for _, p := range parked {
		events += int(p.NextSeq - p.HeadSeq)
	}
	writeJSON(w, http.StatusOK, map[string]any{"lanes": parked, "events": events})
}

// replay un-parks DLQ lanes of an endpoint. Each lane resumes at its parked head, so the
// partner gets the failed event and everything after it, in the original order.
func (s *Server) replay(w http.ResponseWriter, r *http.Request) {
	var in struct {
		EndpointID string  `json:"endpoint_id"`
		LaneIDs    []int64 `json:"lane_ids"` // empty: every parked lane of the endpoint
	}
	if !decode(w, r, 1<<20, &in) {
		return
	}
	if in.EndpointID == "" {
		writeError(w, http.StatusBadRequest, "endpoint_id is required")
		return
	}
	n, err := lanes.Replay(r.Context(), s.pool, in.EndpointID, in.LaneIDs)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"replayed_lanes": n})
}

// getEvent shows an event's deliveries and every attempt: the first stop when a partner
// says "we never got order 42".
func (s *Server) getEvent(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "event id must be a number")
		return
	}
	type attempt struct {
		Attempt    int       `json:"attempt"`
		Worker     string    `json:"worker"`
		StartedAt  time.Time `json:"started_at"`
		DurationMS int       `json:"duration_ms"`
		Status     *int      `json:"status"`
		Outcome    string    `json:"outcome"`
		Error      *string   `json:"error,omitempty"`
	}
	type delivery struct {
		DeliveryID  int64      `json:"delivery_id"`
		EndpointID  string     `json:"endpoint_id"`
		Seq         int64      `json:"seq"`
		State       string     `json:"state"` // delivered | pending | waiting (behind earlier events) | parked
		DeliveredAt *time.Time `json:"delivered_at,omitempty"`
		Attempts    []attempt  `json:"attempts"`
	}
	var ev struct {
		ID           int64      `json:"event_id"`
		TenantID     string     `json:"tenant_id"`
		PartitionKey string     `json:"partition_key"`
		Type         string     `json:"type"`
		AcceptedAt   time.Time  `json:"accepted_at"`
		Deliveries   []delivery `json:"deliveries"`
	}
	ctx := r.Context()
	err = s.pool.QueryRow(ctx, `SELECT id, tenant_id, partition_key, type, accepted_at FROM events WHERE id = $1`, id).
		Scan(&ev.ID, &ev.TenantID, &ev.PartitionKey, &ev.Type, &ev.AcceptedAt)
	if err != nil {
		writeError(w, http.StatusNotFound, "no such event")
		return
	}
	rows, err := s.pool.Query(ctx, `
		SELECT d.id, l.endpoint_id, d.seq, d.delivered_at,
		       CASE WHEN d.seq < l.head_seq THEN 'delivered'
		            WHEN l.state = 'parked' THEN 'parked'
		            WHEN d.seq = l.head_seq THEN 'pending'
		            ELSE 'waiting' END
		FROM deliveries d JOIN lanes l ON l.id = d.lane_id
		WHERE d.event_id = $1 ORDER BY l.endpoint_id`, id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	for rows.Next() {
		var d delivery
		if err := rows.Scan(&d.DeliveryID, &d.EndpointID, &d.Seq, &d.DeliveredAt, &d.State); err != nil {
			s.fail(w, r, err)
			return
		}
		ev.Deliveries = append(ev.Deliveries, d)
	}
	if err := rows.Err(); err != nil {
		s.fail(w, r, err)
		return
	}
	for i := range ev.Deliveries {
		rows, err := s.pool.Query(ctx, `
			SELECT attempt, worker_id, started_at, duration_ms, status, outcome, error
			FROM attempts WHERE delivery_id = $1 ORDER BY started_at`, ev.Deliveries[i].DeliveryID)
		if err != nil {
			s.fail(w, r, err)
			return
		}
		for rows.Next() {
			var a attempt
			if err := rows.Scan(&a.Attempt, &a.Worker, &a.StartedAt, &a.DurationMS, &a.Status, &a.Outcome, &a.Error); err != nil {
				s.fail(w, r, err)
				return
			}
			ev.Deliveries[i].Attempts = append(ev.Deliveries[i].Attempts, a)
		}
	}
	writeJSON(w, http.StatusOK, ev)
}
