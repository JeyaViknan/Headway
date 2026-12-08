package admin_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeyaviknan/headway/internal/admin"
	"github.com/jeyaviknan/headway/internal/db/dbtest"
)

func TestTenantKeysAreStoredHashed(t *testing.T) {
	pool := dbtest.New(t)
	ctx := context.Background()
	tn, err := admin.UpsertTenant(ctx, pool, admin.Tenant{ID: "acme", Weight: 3})
	if err != nil || tn.APIKey == "" {
		t.Fatalf("create: %+v %v", tn, err)
	}
	id, err := admin.TenantByAPIKey(ctx, pool, tn.APIKey)
	if err != nil || id != "acme" {
		t.Fatalf("lookup: %q %v", id, err)
	}
	if _, err := admin.TenantByAPIKey(ctx, pool, "wrong"); !errors.Is(err, admin.ErrNotFound) {
		t.Fatalf("wrong key: %v", err)
	}
	// Updating without a key keeps the old one.
	if up, err := admin.UpsertTenant(ctx, pool, admin.Tenant{ID: "acme", Weight: 5}); err != nil || up.APIKey != "" {
		t.Fatalf("update: %+v %v", up, err)
	}
	if id, _ := admin.TenantByAPIKey(ctx, pool, tn.APIKey); id != "acme" {
		t.Fatal("update lost the API key")
	}
	if _, err := admin.UpsertTenant(ctx, pool, admin.Tenant{ID: "x", Weight: 5000}); !errors.Is(err, admin.ErrInvalid) {
		t.Fatalf("bad weight: %v", err)
	}
}

func TestKeyRotationKeepsBothKeysSigningUntilRetired(t *testing.T) {
	pool := dbtest.New(t)
	ctx := context.Background()
	if _, err := admin.UpsertTenant(ctx, pool, admin.Tenant{ID: "acme"}); err != nil {
		t.Fatal(err)
	}
	ep, err := admin.UpsertEndpoint(ctx, pool, admin.Endpoint{ID: "ep", TenantID: "acme", URL: "https://partner.example/hook", Secret: "s1"})
	if err != nil || ep.Secret != "s1" {
		t.Fatalf("create: %+v %v", ep, err)
	}
	signing := func() []int {
		cfgs, err := admin.EndpointConfigs(ctx, pool, []string{"ep"})
		if err != nil {
			t.Fatal(err)
		}
		var v []int
		for _, k := range cfgs[0].Keys {
			v = append(v, k.Version)
		}
		return v
	}
	if v := signing(); len(v) != 1 || v[0] != 1 {
		t.Fatalf("before rotation: %v", v)
	}
	k, err := admin.RotateKey(ctx, pool, "ep", "s2", 0)
	if err != nil || k.Version != 2 {
		t.Fatalf("rotate: %+v %v", k, err)
	}
	if v := signing(); len(v) != 2 {
		t.Fatalf("during rotation: %v; want both", v)
	}
	if err := admin.RetireKey(ctx, pool, "ep", 2); !errors.Is(err, admin.ErrConflict) {
		t.Fatalf("retiring the active key: %v", err)
	}
	if err := admin.RetireKey(ctx, pool, "ep", 1); err != nil {
		t.Fatal(err)
	}
	if v := signing(); len(v) != 1 || v[0] != 2 {
		t.Fatalf("after retiring v1: %v", v)
	}

	// With a grace period, the old key stops signing by itself.
	if _, err := admin.RotateKey(ctx, pool, "ep", "", 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if v := signing(); len(v) != 2 {
		t.Fatalf("in grace: %v", v)
	}
	time.Sleep(300 * time.Millisecond)
	if v := signing(); len(v) != 1 || v[0] != 3 {
		t.Fatalf("after grace: %v", v)
	}
}

func TestEndpointValidationAndOwnership(t *testing.T) {
	pool := dbtest.New(t)
	ctx := context.Background()
	for _, id := range []string{"a", "b"} {
		if _, err := admin.UpsertTenant(ctx, pool, admin.Tenant{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := admin.UpsertEndpoint(ctx, pool, admin.Endpoint{ID: "e", TenantID: "a", URL: "ftp://x"}); !errors.Is(err, admin.ErrInvalid) {
		t.Fatalf("bad url: %v", err)
	}
	if _, err := admin.UpsertEndpoint(ctx, pool, admin.Endpoint{ID: "e", TenantID: "nobody", URL: "http://x"}); !errors.Is(err, admin.ErrNotFound) {
		t.Fatalf("unknown tenant: %v", err)
	}
	if _, err := admin.UpsertEndpoint(ctx, pool, admin.Endpoint{ID: "e", TenantID: "a", URL: "http://x"}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.UpsertEndpoint(ctx, pool, admin.Endpoint{ID: "e", TenantID: "b", URL: "http://x"}); !errors.Is(err, admin.ErrConflict) {
		t.Fatalf("stealing an endpoint: %v", err)
	}
	up, err := admin.UpsertEndpoint(ctx, pool, admin.Endpoint{ID: "e", TenantID: "a", URL: "http://y", RatePerSec: 5})
	if err != nil || up.Secret != "" {
		t.Fatalf("update: %+v %v", up, err)
	}
	ids, err := admin.EndpointIDs(ctx, pool)
	if err != nil || len(ids["a"]) != 1 {
		t.Fatalf("ids: %v %v", ids, err)
	}
}
