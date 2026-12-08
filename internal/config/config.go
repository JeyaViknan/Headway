// Package config reads process configuration from environment variables.
// Every setting has a default that works inside docker compose.
package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"
)

// Config holds the settings for all roles; each role reads only what it needs.
type Config struct {
	DatabaseURL string
	HTTPAddr    string
	LogLevel    slog.Level

	// API.
	AdminToken string

	// Worker.
	WorkerName      string        // stable name such as "worker-1"; the process id adds a random suffix
	LeaseTTL        time.Duration // how long an endpoint lease lasts without renewal
	LeaseRenewEvery time.Duration
	LeaseMargin     time.Duration // stop sending this long before the local lease deadline
	MaxInFlight     int           // dispatch slots per worker
	HTTPTimeout     time.Duration // per delivery attempt; must exceed the slowest partner
	DrainTimeout    time.Duration // how long SIGTERM waits for in-flight deliveries
	PollEvery       time.Duration // how often idle endpoints are checked for new work
	MaxAttempts     int           // attempts on a lane head before the lane is parked (DLQ)
	RetryBase       time.Duration
	RetryCap        time.Duration
	DefaultPause    time.Duration // pause after a 429 that has no Retry-After
	MaxPause        time.Duration // cap on Retry-After
	BreakerFailures int           // failures within BreakerWindow that open the breaker
	BreakerWindow   time.Duration
	BreakerCooldown time.Duration // how long the breaker stays open before one probe
	AllowPrivate    bool          // allow delivery to private/loopback addresses (needed for the harness mocks)
}

// Load reads the environment. It fails on malformed values rather than silently using defaults.
func Load() (Config, error) {
	r := reader{}
	c := Config{
		DatabaseURL: r.str("DATABASE_URL", "postgres://headway:headway@localhost:5432/headway?sslmode=disable"),
		HTTPAddr:    r.str("HTTP_ADDR", ":8080"),
		AdminToken:  r.str("ADMIN_TOKEN", "dev-admin-token"),

		WorkerName:      r.str("WORKER_NAME", hostname()),
		LeaseTTL:        r.dur("LEASE_TTL", 10*time.Second),
		LeaseRenewEvery: r.dur("LEASE_RENEW_EVERY", 2*time.Second),
		LeaseMargin:     r.dur("LEASE_MARGIN", 2*time.Second),
		MaxInFlight:     r.int("MAX_IN_FLIGHT", 256),
		HTTPTimeout:     r.dur("HTTP_TIMEOUT", 15*time.Second),
		DrainTimeout:    r.dur("DRAIN_TIMEOUT", 20*time.Second),
		PollEvery:       r.dur("POLL_EVERY", 100*time.Millisecond),
		MaxAttempts:     r.int("MAX_ATTEMPTS", 8),
		RetryBase:       r.dur("RETRY_BASE", time.Second),
		RetryCap:        r.dur("RETRY_CAP", 5*time.Minute),
		DefaultPause:    r.dur("DEFAULT_PAUSE", 5*time.Second),
		MaxPause:        r.dur("MAX_PAUSE", time.Hour),
		BreakerFailures: r.int("BREAKER_FAILURES", 5),
		BreakerWindow:   r.dur("BREAKER_WINDOW", 10*time.Second),
		BreakerCooldown: r.dur("BREAKER_COOLDOWN", 30*time.Second),
		AllowPrivate:    r.bool("ALLOW_PRIVATE_TARGETS", false),
	}
	if err := c.LogLevel.UnmarshalText([]byte(r.str("LOG_LEVEL", "info"))); err != nil {
		r.errs = append(r.errs, fmt.Errorf("LOG_LEVEL: %w", err))
	}
	if len(r.errs) > 0 {
		return c, fmt.Errorf("%v", r.errs)
	}
	if c.LeaseMargin >= c.LeaseTTL || c.LeaseRenewEvery >= c.LeaseTTL-c.LeaseMargin {
		return c, fmt.Errorf("lease settings must satisfy renew < ttl - margin (renew=%s ttl=%s margin=%s)",
			c.LeaseRenewEvery, c.LeaseTTL, c.LeaseMargin)
	}
	return c, nil
}

type reader struct{ errs []error }

func (r *reader) str(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func (r *reader) int(key string, def int) int {
	v := r.str(key, "")
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: %w", key, err))
	}
	return n
}

func (r *reader) dur(key string, def time.Duration) time.Duration {
	v := r.str(key, "")
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: %w", key, err))
	}
	return d
}

func (r *reader) bool(key string, def bool) bool {
	v := r.str(key, "")
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: %w", key, err))
	}
	return b
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "worker"
	}
	return h
}
