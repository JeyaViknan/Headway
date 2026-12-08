// Package admin manages tenants, endpoints and signing keys, and loads the endpoint
// configuration workers need.
package admin

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jeyaviknan/headway/internal/db"
)

var (
	// ErrInvalid is returned for bad input; the API answers 400.
	ErrInvalid = errors.New("invalid")
	// ErrNotFound is returned when the tenant, endpoint or key does not exist; the API answers 404.
	ErrNotFound = errors.New("not found")
	// ErrConflict is returned when a change would break an invariant; the API answers 409.
	ErrConflict = errors.New("conflict")
)

// Tenant is a producer account.
type Tenant struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Weight int    `json:"weight"`
	// APIKey is only set when it was just created (it is stored hashed).
	APIKey string `json:"api_key,omitempty"`
}

// HashKey is how API keys are stored and looked up.
func HashKey(key string) []byte {
	h := sha256.Sum256([]byte(key))
	return h[:]
}

// NewSecret returns a random, printable secret.
func NewSecret(prefix string) string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand does not fail on supported platforms
	}
	return prefix + base64.RawURLEncoding.EncodeToString(b)
}

// UpsertTenant creates or updates a tenant. On create, an API key is generated unless one
// is given; on update the key is only replaced if one is given. The returned tenant
// carries the API key only if it was set by this call.
func UpsertTenant(ctx context.Context, q db.Querier, t Tenant) (Tenant, error) {
	if t.ID == "" || len(t.ID) > 64 {
		return t, fmt.Errorf("%w: id must be 1-64 characters", ErrInvalid)
	}
	if t.Name == "" {
		t.Name = t.ID
	}
	if t.Weight == 0 {
		t.Weight = 1
	}
	if t.Weight < 1 || t.Weight > 1000 {
		return t, fmt.Errorf("%w: weight must be between 1 and 1000", ErrInvalid)
	}
	var exists bool
	if err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM tenants WHERE id = $1)`, t.ID).Scan(&exists); err != nil {
		return t, err
	}
	if !exists && t.APIKey == "" {
		t.APIKey = NewSecret("hw_")
	}
	var hash []byte
	if t.APIKey != "" {
		hash = HashKey(t.APIKey)
	}
	if exists {
		_, err := q.Exec(ctx, `UPDATE tenants SET name = $2, weight = $3, api_key_hash = coalesce($4, api_key_hash) WHERE id = $1`,
			t.ID, t.Name, t.Weight, hash)
		return t, err
	}
	_, err := q.Exec(ctx, `INSERT INTO tenants (id, name, weight, api_key_hash) VALUES ($1, $2, $3, $4)`, t.ID, t.Name, t.Weight, hash)
	return t, err
}

// TenantByAPIKey returns the tenant id for an API key.
func TenantByAPIKey(ctx context.Context, q db.Querier, key string) (string, error) {
	var id string
	err := q.QueryRow(ctx, `SELECT id FROM tenants WHERE api_key_hash = $1`, HashKey(key)).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	return id, err
}

// Endpoint is a partner URL subscribed to some of a tenant's event types.
type Endpoint struct {
	ID          string   `json:"id"`
	TenantID    string   `json:"tenant_id"`
	URL         string   `json:"url"`
	EventTypes  []string `json:"event_types"`
	RatePerSec  float64  `json:"rate_per_sec"`
	Burst       int      `json:"burst"`
	MaxInFlight int      `json:"max_in_flight"`
	Enabled     *bool    `json:"enabled,omitempty"`
	// Secret is the first signing key. Only used on create (generated if empty) and only
	// returned when it was just created.
	Secret string `json:"secret,omitempty"`
}

func (e *Endpoint) validate() error {
	if e.ID == "" || len(e.ID) > 64 {
		return fmt.Errorf("%w: id must be 1-64 characters", ErrInvalid)
	}
	if e.TenantID == "" {
		return fmt.Errorf("%w: tenant_id is required", ErrInvalid)
	}
	u, err := url.Parse(e.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%w: url must be an absolute http(s) URL", ErrInvalid)
	}
	if len(e.EventTypes) == 0 {
		e.EventTypes = []string{"*"}
	}
	if e.RatePerSec == 0 {
		e.RatePerSec = 100
	}
	if e.Burst == 0 {
		e.Burst = int(max(1, e.RatePerSec))
	}
	if e.MaxInFlight == 0 {
		e.MaxInFlight = 8
	}
	if e.RatePerSec < 0 || e.Burst < 1 || e.MaxInFlight < 1 || e.MaxInFlight > 1000 {
		return fmt.Errorf("%w: rate_per_sec > 0, burst >= 1 and 1 <= max_in_flight <= 1000 are required", ErrInvalid)
	}
	if e.Enabled == nil {
		t := true
		e.Enabled = &t
	}
	return nil
}

// UpsertEndpoint creates or updates an endpoint. A new endpoint gets its lease row and
// signing key v1 in the same transaction.
func UpsertEndpoint(ctx context.Context, pool *pgxpool.Pool, e Endpoint) (Endpoint, error) {
	if err := e.validate(); err != nil {
		return e, err
	}
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		var owner string
		err := tx.QueryRow(ctx, `SELECT tenant_id FROM endpoints WHERE id = $1`, e.ID).Scan(&owner)
		switch {
		case err == nil && owner != e.TenantID:
			return fmt.Errorf("%w: endpoint %s belongs to another tenant", ErrConflict, e.ID)
		case err == nil:
			e.Secret = ""
		case errors.Is(err, pgx.ErrNoRows):
			if e.Secret == "" {
				e.Secret = NewSecret("whsec_")
			}
		default:
			return err
		}
		var tenantOK bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM tenants WHERE id = $1)`, e.TenantID).Scan(&tenantOK); err != nil {
			return err
		}
		if !tenantOK {
			return fmt.Errorf("%w: tenant %s", ErrNotFound, e.TenantID)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO endpoints (id, tenant_id, url, event_types, rate_per_sec, burst, max_in_flight, enabled)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (id) DO UPDATE SET url = EXCLUDED.url, event_types = EXCLUDED.event_types,
			    rate_per_sec = EXCLUDED.rate_per_sec, burst = EXCLUDED.burst,
			    max_in_flight = EXCLUDED.max_in_flight, enabled = EXCLUDED.enabled`,
			e.ID, e.TenantID, e.URL, e.EventTypes, e.RatePerSec, e.Burst, e.MaxInFlight, *e.Enabled); err != nil {
			return err
		}
		if e.Secret == "" {
			return nil
		}
		if _, err := tx.Exec(ctx, `INSERT INTO endpoint_leases (endpoint_id) VALUES ($1) ON CONFLICT DO NOTHING`, e.ID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO endpoint_keys (endpoint_id, version, secret, state) VALUES ($1, 1, $2, 'active')`,
			e.ID, []byte(e.Secret))
		return err
	})
	return e, err
}

// Key is one signing key version.
type Key struct {
	Version  int        `json:"version"`
	State    string     `json:"state"` // active | retiring | retired
	RetireAt *time.Time `json:"retire_at,omitempty"`
	Secret   string     `json:"secret,omitempty"` // only returned when created
}

// RotateKey adds a new active key. The previous active key becomes "retiring": it keeps
// signing every delivery (so partners can switch at their own pace) until it is retired,
// either explicitly or automatically after grace (0 = only explicitly).
func RotateKey(ctx context.Context, pool *pgxpool.Pool, endpointID, secret string, grace time.Duration) (Key, error) {
	if secret == "" {
		secret = NewSecret("whsec_")
	}
	var k Key
	err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
		var latest int
		// Lock the endpoint row so two rotations cannot race for the same version.
		if err := tx.QueryRow(ctx, `SELECT 1 FROM endpoints WHERE id = $1 FOR UPDATE`, endpointID).Scan(new(int)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: endpoint %s", ErrNotFound, endpointID)
			}
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT coalesce(max(version), 0) FROM endpoint_keys WHERE endpoint_id = $1`, endpointID).Scan(&latest); err != nil {
			return err
		}
		var retireAt *time.Time
		if grace > 0 {
			t := time.Now().Add(grace)
			retireAt = &t
		}
		if _, err := tx.Exec(ctx, `
			UPDATE endpoint_keys SET state = 'retiring', retire_at = $2
			WHERE endpoint_id = $1 AND state = 'active'`, endpointID, retireAt); err != nil {
			return err
		}
		k = Key{Version: latest + 1, State: "active", Secret: secret}
		_, err := tx.Exec(ctx, `INSERT INTO endpoint_keys (endpoint_id, version, secret, state) VALUES ($1, $2, $3, 'active')`,
			endpointID, k.Version, []byte(secret))
		return err
	})
	return k, err
}

// RetireKey stops a key from signing. The active key cannot be retired: rotate first.
func RetireKey(ctx context.Context, q db.Querier, endpointID string, version int) error {
	var state string
	err := q.QueryRow(ctx, `SELECT state FROM endpoint_keys WHERE endpoint_id = $1 AND version = $2`, endpointID, version).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: key %s/v%d", ErrNotFound, endpointID, version)
	}
	if err != nil {
		return err
	}
	if state == "active" {
		return fmt.Errorf("%w: key v%d is the active key; rotate before retiring it", ErrConflict, version)
	}
	_, err = q.Exec(ctx, `UPDATE endpoint_keys SET state = 'retired', retire_at = coalesce(retire_at, now())
		WHERE endpoint_id = $1 AND version = $2`, endpointID, version)
	return err
}

// Keys lists an endpoint's keys without secrets.
func Keys(ctx context.Context, q db.Querier, endpointID string) ([]Key, error) {
	rows, err := q.Query(ctx, `
		SELECT version, CASE WHEN state = 'retiring' AND retire_at <= now() THEN 'retired' ELSE state END, retire_at
		FROM endpoint_keys WHERE endpoint_id = $1 ORDER BY version`, endpointID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Key, error) {
		var k Key
		err := r.Scan(&k.Version, &k.State, &k.RetireAt)
		return k, err
	})
}

// SigningKey is a secret that currently signs deliveries.
type SigningKey struct {
	Version int
	Secret  []byte
}

// EndpointConfig is what a worker needs to deliver to an endpoint.
type EndpointConfig struct {
	ID           string
	TenantID     string
	TenantWeight int
	URL          string
	RatePerSec   float64
	Burst        int
	MaxInFlight  int
	Enabled      bool
	PausedUntil  *time.Time
	Circuit      string
	CircuitUntil *time.Time
	Keys         []SigningKey // every key that signs right now, oldest first
}

// EndpointConfigs loads endpoints with their tenant weight and current signing keys.
// A retiring key whose retire_at has passed no longer signs.
func EndpointConfigs(ctx context.Context, q db.Querier, ids []string) ([]EndpointConfig, error) {
	rows, err := q.Query(ctx, `
		SELECT e.id, e.tenant_id, t.weight, e.url, e.rate_per_sec, e.burst, e.max_in_flight, e.enabled,
		       e.paused_until, e.circuit_state, e.circuit_until,
		       coalesce(array_agg(k.version ORDER BY k.version) FILTER (WHERE k.version IS NOT NULL), '{}'),
		       coalesce(array_agg(k.secret ORDER BY k.version) FILTER (WHERE k.version IS NOT NULL), '{}')
		FROM endpoints e
		JOIN tenants t ON t.id = e.tenant_id
		LEFT JOIN endpoint_keys k ON k.endpoint_id = e.id
		     AND (k.state = 'active' OR (k.state = 'retiring' AND (k.retire_at IS NULL OR k.retire_at > now())))
		WHERE e.id = ANY($1)
		GROUP BY e.id, t.weight`, ids)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (EndpointConfig, error) {
		var c EndpointConfig
		var versions []int
		var secrets [][]byte
		err := r.Scan(&c.ID, &c.TenantID, &c.TenantWeight, &c.URL, &c.RatePerSec, &c.Burst, &c.MaxInFlight, &c.Enabled,
			&c.PausedUntil, &c.Circuit, &c.CircuitUntil, &versions, &secrets)
		for i := range versions {
			c.Keys = append(c.Keys, SigningKey{Version: versions[i], Secret: secrets[i]})
		}
		return c, err
	})
}

// EndpointIDs lists every endpoint, with its tenant, sorted by tenant then id. Workers use
// it to decide which endpoints each of them should own.
func EndpointIDs(ctx context.Context, q db.Querier) (map[string][]string, error) {
	rows, err := q.Query(ctx, `SELECT tenant_id, id FROM endpoints ORDER BY tenant_id, id`)
	if err != nil {
		return nil, err
	}
	out := map[string][]string{}
	var t, id string
	_, err = pgx.ForEachRow(rows, []any{&t, &id}, func() error {
		out[t] = append(out[t], id)
		return nil
	})
	return out, err
}
