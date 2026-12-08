# Headway

Multi-tenant event delivery. Headway accepts order, payment and shipment events and delivers them,
HMAC-signed, to each tenant's partner endpoints: in order per key, fairly across tenants, and
without losing events across deploys.

Design: [docs/DESIGN.md](docs/DESIGN.md) (the hard core, the guarantee, failure modes, what was
left out and why).

## Run it

You need Docker with Compose v2 and about 3 GB of free memory. Everything builds inside
containers, so no Go toolchain is required.

```bash
docker compose up --build
```

| Service | On your machine | What it is |
|---|---|---|
| api | http://localhost:18080 | event ingest and admin API (`/healthz`, `/readyz`, `/metrics`) |
| worker-1, worker-2 | (internal) | delivery workers |
| postgres | (internal) | store and broker |
| grafana | http://localhost:13000 | dashboard "Headway: tenants, latency and why" (no login needed to view) |
| prometheus | http://localhost:19090 | metrics and alert rules |
| partner | http://localhost:18090 | mock partners, started by the harness (`/control/receipts`) |

Ports can be changed in `.env` (see `.env.example`).

## Check it

The harness (in `harness/`) starts a mock partner, drives traffic through the real stack and checks
every requirement **from the partner's side**: nothing lost, per-key order, duplicates keep their
delivery id, every signature verifies. Each scenario prints what it did and every check, then a
scorecard. The checker has its own tests that plant violations, so a pass means something.

```bash
make verify        # every scenario, about 20 minutes
make verify-l1     # Level 1
make verify-l2     # Level 2
make verify-l3     # Level 3
make chaos         # kill -9, frozen worker, Postgres crash
make scenario S=dlq-replay
```

The scorecard is also written to `harness/out/scorecard.json`.

| Level | Scenario | What it shows |
|---|---|---|
| L1 | `health` | `/healthz`, `/readyz`, `/metrics` on every process; endpoints shared across both workers |
| L1 | `per-key-order` | order 42's "paid" fails 3 times; "shipped" waits for it; order 43 is not held up |
| L1 | `dlq-replay` | "paid" fails 8 times; paid, shipped and a later event are parked together; replay delivers them in order |
| L1 | `mixed-partners` | healthy, slow (10 s), flapping (40% 500s) and rate-limited partners at once: zero out of order, zero lost |
| L2 | `noisy-neighbour` | tenant A floods 100,000 events; tenant B's p95 accept-to-delivery stays under 2 s |
| L2 | `weights` | weights 3:1, both backlogged for over a minute: deliveries split 3:1 in every sliding minute |
| L2 | `retry-after` | a 429 with `Retry-After: 30` silences that endpoint for 30 s; the tenant's other endpoint is unaffected |
| L2 | `circuit-breaker` | 5 failures in 10 s open the circuit for 30 s, then one probe; it closes when the partner recovers |
| L2 | `rolling-deploy` | `deploy/rollout.sh v2` replaces both workers and the API mid-traffic: zero lost, duplicates keep their id |
| L3 | `key-rotation` | rotate the signing key under traffic: v1 and v2 both sign, the partner switches when it likes, v1 is retired; no failed verification |
| L3 | `why-slow` | `GET /v1/tenants/{id}/why` names the cause for a rate-limited, a broken, a parked and a healthy tenant |
| L3 | `dashboard` | Prometheus scrapes every process; the Grafana dashboard is provisioned and shows per-tenant latency |
| chaos | `kill-worker` | SIGKILL a worker mid-traffic: the survivor takes over when the lease expires (about 10 s); nothing lost |
| chaos | `zombie-worker` | freeze a worker past its lease, then wake it: its stale lease is fenced and it sends nothing until it holds a new one |
| chaos | `postgres-restart` | crash Postgres mid-traffic: producers retry with the same idempotency keys, workers pause and resume; nothing lost |

## Use it

Everything except `POST /v1/events` needs the admin token (`Authorization: Bearer dev-admin-token`
in the demo stack). Producers use their tenant's API key.

```bash
API=http://localhost:18080 ADMIN='Authorization: Bearer dev-admin-token'

# A tenant (weight 2) and one endpoint. The response contains the tenant's API key.
curl -s -X PUT $API/v1/tenants/acme -H "$ADMIN" -d '{"name":"Acme","weight":2}'
curl -s -X PUT $API/v1/endpoints/acme-erp -H "$ADMIN" \
  -d '{"tenant_id":"acme","url":"https://erp.example.com/hooks","event_types":["order.*"],"rate_per_sec":50,"max_in_flight":8}'

# Send events (one, or up to 1,000 as {"events":[...]}).
curl -s -X POST $API/v1/events -H "Authorization: Bearer <tenant api key>" \
  -d '{"partition_key":"order-42","type":"order.paid","idempotency_key":"o42-paid","payload":{"total":1999}}'
```

| Method and path | What it does |
|---|---|
| `POST /v1/events` | accept events (tenant key); `202` means committed; the same idempotency key returns the same ids |
| `GET /v1/events/{id}` | an event's deliveries, their state and every attempt |
| `PUT /v1/tenants/{id}` | create or update a tenant (`weight`) |
| `PUT /v1/endpoints/{id}` | create or update an endpoint (URL, event types, rate, burst, max in flight, enabled) |
| `POST /v1/endpoints/{id}/keys/rotate` | new signing key; the old one keeps signing until retired or its grace period ends |
| `POST /v1/endpoints/{id}/keys/{version}/retire` | stop signing with an old key |
| `GET /v1/dlq?tenant=&endpoint=` | parked keys, oldest first, with the last error |
| `POST /v1/dlq/replay` | un-park keys; their events are delivered in order, ahead of anything newer |
| `GET /v1/tenants/{id}/why` | why this tenant is slow right now: causes ranked by events held up, with evidence |

Each delivery is a `POST` with the event as JSON and these headers: `X-Delivery-Id` (stable across
retries, deduplicate on it), `X-Event-Id`, `X-Event-Type`, `X-Tenant-Id`, `X-Partition-Key`,
`X-Sequence` (dense per endpoint and key), `X-Attempt`, `X-Timestamp` and
`X-Signature: v1=<hex>, v2=<hex>` (HMAC-SHA256 of `delivery_id.timestamp.body`, one value per
active key version).

## Deploy

`deploy/rollout.sh <version>` builds the new image, runs migrations, then replaces worker-1,
worker-2 and the API one at a time, waiting for each to be healthy. A stopping worker drains:
it finishes in-flight requests, records results, releases its endpoints, and a peer resumes each
key exactly where it stopped.

CI (`.github/workflows/ci.yml`) runs lint, race and integration tests, govulncheck, an image
build with an SBOM and a Trivy scan that fails on any fixable critical CVE, and the harness
(Level 1, a rolling deploy and a `kill -9`). The deploy job, which publishes the image, needs all
of them. Two branches keep red runs as evidence: `demo/failing-test` (a failing test: deploy
skipped) and `demo/vulnerable-base` (the image built on `alpine:3.14.0`: the scan fails, deploy
skipped). To watch the CVE gate block a bad image locally:

```bash
make demo-cve-gate
```

## Develop

```bash
make test               # unit tests (service and harness)
make test-integration   # all tests against a throwaway Postgres in Docker
make lint
make scan               # the CI CVE gate against a local build
```
