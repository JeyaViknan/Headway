# Headway

Multi-tenant event delivery. Headway accepts order, payment and shipment events and delivers them,
HMAC-signed, to each tenant's partner endpoints: in order per key, fairly across tenants, and
without losing events across deploys.

Design: [docs/DESIGN.md](docs/DESIGN.md).

> Status: being built. This README is updated at every checkpoint.

## Run it

You need Docker with Compose v2 and about 2 GB of free memory. Everything else builds inside
containers, so no Go toolchain is required.

```bash
docker compose up --build
```

| Service | URL on your machine | What it is |
|---|---|---|
| api | http://localhost:18080 | event ingest and admin API (`/healthz`, `/readyz`, `/metrics`) |
| worker-1, worker-2 | (internal) | delivery workers |
| postgres | (internal) | store and broker |

Ports can be changed in `.env` (see `.env.example`).

## Check it

The harness (in `harness/`) starts a mock partner, drives traffic through the real stack, and checks
every requirement from the partner's side. Each scenario prints what it did and every check, then
a scorecard.

```bash
make verify        # every scenario
make verify-l1     # Level 1: signed delivery, retries, DLQ, per-key order on two workers, health
make verify-l2     # Level 2: weighted fairness, rate limits, Retry-After, circuit breaker, rolling deploy
make scenario S=dlq-replay
```

| Scenario | What it shows |
|---|---|
| `health` | `/healthz`, `/readyz`, `/metrics` on every process; endpoints shared across both workers |
| `per-key-order` | order 42's "paid" fails 3 times; "shipped" waits for it; order 43 is not held up |
| `dlq-replay` | "paid" fails 8 times; paid, shipped and a later event are parked together; replay delivers them in order |
| `mixed-partners` | healthy, slow (10 s), flapping (40% 500s) and rate-limited partners: zero out-of-order, zero lost |
| `noisy-neighbour` | tenant A floods 100,000 events; tenant B's p95 accept-to-delivery stays under 2 s |
| `weights` | weights 3:1, both backlogged: deliveries split 3:1 within 10% |
| `retry-after` | a 429 with `Retry-After: 30` silences that endpoint for 30 s; the tenant's other endpoint is unaffected |
| `circuit-breaker` | 5 failures in 10 s open the circuit for 30 s, then one probe; it closes when the partner recovers |
| `rolling-deploy` | `deploy/rollout.sh v2` replaces both workers and the API mid-traffic: zero lost, duplicates keep their id |

## Develop

```bash
make test               # unit tests
make test-integration   # all tests against a throwaway Postgres in Docker
make lint
```
