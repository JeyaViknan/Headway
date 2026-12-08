<p align="center">
  <img src="docs/assets/banner.svg" alt="Headway: multi-tenant event delivery. In order per key, fair across tenants, nothing lost across deploys." width="100%">
</p>

<p align="center">
  <a href="https://github.com/JeyaViknan/Headway/actions/workflows/ci.yml"><img src="https://github.com/JeyaViknan/Headway/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <img src="https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white" alt="Go 1.27">
  <img src="https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white" alt="PostgreSQL 17">
  <a href="docs/evidence/scorecard.md"><img src="https://img.shields.io/badge/harness-103%2F103%20checks%20passed-2ea44f" alt="Harness: 103 of 103 checks passed"></a>
</p>

<p align="center">
  <a href="#5-minute-quick-start">Quick start</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#results">Results</a> ·
  <a href="DESIGN.pdf">Design (PDF)</a> ·
  <a href="docs/evidence/README.md">Evidence</a>
</p>

Headway delivers order, payment and shipment events from many tenants to their partners'
webhooks, HMAC-signed, through one shared pipeline. It is built for the four things that go wrong
when that pipeline is a plain queue:

| The problem | What Headway does | Measured in the latest full run |
|---|---|---|
| One tenant's backlog delays everyone | Weighted fair scheduling across tenants | Tenant B's p95 stayed at **174 ms** while tenant A flooded 100,000 events |
| Partners see "shipped" before "paid" | Strict order per key at every endpoint; a failing key blocks only itself | **0** out-of-order deliveries in the 12 scenarios that send traffic |
| Deploys lose events | Workers drain and hand over at the exact offset | **0** lost in a rolling deploy, a `kill -9`, a frozen worker and a Postgres crash |
| Nobody can say why a tenant is slow | `GET /v1/tenants/{id}/why` names the cause from live state, with evidence | Right cause in **4 of 4** planted cases: rate limit, open breaker, DLQ, healthy ([real example](#why-is-tenant-b-slow-right-now)) |

## 5-Minute Quick Start

Every command below was run from a fresh clone of this repository; the times are from that run
on an Apple M2 laptop with Docker Desktop (details in [evidence](docs/evidence/README.md)).

**1. Prerequisites.** macOS or Linux (tested on macOS with Docker Desktop, and on Ubuntu in CI);
on Windows, use WSL 2 (not tested). Docker with Compose v2 and about 3 GB of memory for Docker,
plus `git` and `make`. No Go toolchain is needed: everything builds in containers. The stack uses
host ports 18080 (API), 13000 (Grafana), 19090 (Prometheus) and 18090 (mock partner); to change
them, copy `.env.example` to `.env` and edit it.

**2. Clone.**

```bash
git clone https://github.com/JeyaViknan/Headway.git && cd Headway
```

**3. Start the stack.** Builds the image, runs migrations, and starts Postgres, the API, two
workers, Prometheus and Grafana, then waits until every service is healthy. On my machine that
takes under a minute once the base images are pulled; the first pull adds a few minutes.

```bash
make up
```

`make up` is `docker compose up -d --build --wait`; a plain `docker compose up` starts the same
stack.

**4. Send events and watch them arrive.** Start the mock partner, register a tenant and an
endpoint that points at it, and send `paid` then `shipped` for order 42:

```bash
docker compose --profile harness up -d --wait partner
API=http://localhost:18080 ADMIN='Authorization: Bearer dev-admin-token'
curl -s -X PUT $API/v1/tenants/acme -H "$ADMIN" -d '{"name":"Acme","weight":2,"api_key":"hw_quickstart"}'
curl -s -X PUT $API/v1/endpoints/acme-erp -H "$ADMIN" -d '{"tenant_id":"acme","url":"http://partner:9000/p/acme-erp","secret":"whsec_quickstart"}'
curl -s -X PUT http://localhost:18090/control/endpoints/acme-erp -d '{"mode":"healthy","secrets":["whsec_quickstart"]}'
curl -s -X POST $API/v1/events -H 'Authorization: Bearer hw_quickstart' -d '{"partition_key":"order-42","type":"order.paid","idempotency_key":"o42-paid","payload":{"total":1999}}'
curl -s -X POST $API/v1/events -H 'Authorization: Bearer hw_quickstart' -d '{"partition_key":"order-42","type":"order.shipped","idempotency_key":"o42-shipped","payload":{"carrier":"dhl"}}'
```

Delivery takes a fraction of a second. Then ask the partner what it received:

```bash
sleep 2; curl -s 'http://localhost:18090/control/receipts?prefix=acme-erp'
```

It shows `order.paid` with `seq` 1, then `order.shipped` with `seq` 2, both `"status":200` and
`"sig_valid":true`. Then ask why the tenant is (or isn't) slow, and open the dashboard at
http://localhost:13000/d/headway:

```bash
curl -s http://localhost:18080/v1/tenants/acme/why -H 'Authorization: Bearer dev-admin-token'
```

**5. Fastest meaningful check.** Runs the Level 1 scenarios against the live stack: order held
behind a failing event, the DLQ and ordered replay, and 3,020 deliveries to healthy, slow (10 s),
flapping (40% errors) and rate-limited partners at once. Every check is made from the partner's
side. It took 184 s on my machine, including building the harness
([log of that run](docs/evidence/quickstart-run.txt)).

```bash
make verify-l1
```

It ends with `L1 33/33 checks passed` and `RESULT: ALL CHECKS PASSED`.

**6. Everything else.** The quick check covers Level 1 only. The complete suite:

| Command | What it runs | Time on my machine |
|---|---|---|
| `make verify` | all 15 scenarios: Levels 1–3 and chaos; writes `harness/out/scorecard.json` | 16 min |
| `make verify-l2` / `make verify-l3` | one level | |
| `make chaos` | `kill -9` of a worker, a frozen worker, a Postgres crash | |
| `make scenario S=rolling-deploy` | any one scenario by name | |
| `make test-integration` | unit and integration tests, race detector on, against a throwaway Postgres on `localhost:15432`; needs Go on the host: 1.27, or 1.21 or later with the default `GOTOOLCHAIN=auto`, which fetches the 1.27 toolchain `go.mod` asks for | 37 s |
| `make demo-cve-gate` | builds an image on a 2021 base and shows the CVE gate block it | |
| `make down` | stops everything and deletes the data | |

## How it works

```mermaid
flowchart TB
    prod([producers]) -- "POST /v1/events" --> api["api<br/>ingest, admin, why"]
    api -- "one transaction:<br/>event + lanes + deliveries" --> pg[("Postgres<br/>store and broker")]
    pg <-- "lease, poll ready lanes,<br/>fenced acks" --> w1["worker-1"]
    pg <-- "lease, poll ready lanes,<br/>fenced acks" --> w2["worker-2"]
    w1 -- "signed POST" --> partners([partner endpoints])
    w2 -- "signed POST" --> partners
    api -. "/metrics" .-> prom[prometheus]
    w1 -. "/metrics" .-> prom
    w2 -. "/metrics" .-> prom
    prom -.-> graf[grafana]
```

- **Lanes.** Order is kept per *lane*, one (endpoint, partition key) pair. A lane has one delivery
  in flight, and the next goes out only after the previous acknowledgement is committed. Thousands
  of lanes deliver in parallel, so a failing key holds up only itself.
- **Fair scheduling.** Each worker runs deficit round robin over tenants: every round, a tenant
  with work gets dispatch slots in proportion to its weight, however large another tenant's
  backlog is.
- **Fenced ownership.** A worker owns an endpoint through a lease with an epoch number. A worker
  that lost its lease can't record results (the epoch check fails) and stops sending before the
  lease runs out.
- **The DLQ is a lane state.** After 8 failed attempts the key is parked together with every later
  event for it, and replay delivers them in order.
- **Partner protection.** Every endpoint has a token bucket, honours `429 Retry-After`, and has a
  circuit breaker whose probe is a real event, so order holds.

The life of one event:

```mermaid
sequenceDiagram
    participant Prod as producer
    participant API as api
    participant DB as Postgres
    participant W as worker (endpoint owner)
    participant P as partner
    Prod->>API: POST /v1/events with an idempotency key
    API->>DB: one transaction: event, lane next_seq + 1, delivery
    API-->>Prod: 202 (committed)
    W->>DB: fetch the lane head (DRR picks the tenant)
    W->>P: signed POST, X-Sequence = head_seq
    P-->>W: 2xx
    W->>DB: ack: check lease epoch, head_seq + 1
    Note over W,DB: only now can the next event for this key go out
```

The design document, [DESIGN.pdf](DESIGN.pdf) (two pages; the same text for GitHub is in
[docs/DESIGN.md](docs/DESIGN.md)), covers the assumptions, components and data model, how the data
stays consistent, what can fail and what I left out. [design-notes.md](docs/design-notes.md) has
the mechanics, timings and edge cases.

## Why not just a queue?

| Common approach | Where it breaks | Headway |
|---|---|---|
| One queue, or tenant queues drained in turn | A tenant with a huge backlog fills the workers and everyone waits behind it | Deficit round robin gives each tenant with work its weighted share of slots every round |
| A log partitioned by key (Kafka-style) | A failing key blocks every key in its partition, or moves to a retry topic and later events overtake it | Order is per (endpoint, key) lane; a failing key blocks only itself |
| A lock per key with a timeout | If the lock expires mid-send, a second worker sends the next event early | Leases carry an epoch; an old owner can't ack and stops sending before its lease ends |
| A separate dead-letter queue | Later events for the dead key keep flowing past it | The key parks with every later event; replay restores order |
| Ack on receive; kill workers on deploy | In-flight events are lost, or redelivered under new IDs | Ack only after a committed 2xx; drain; resume at the exact offset with the same delivery ID |

## Results

From the latest full run (`make verify` on commit `5662879`, 103 of 103 checks passed; every
commit since changes only documentation and the `demo-cve-gate` Make target). Every check is made
from the partner's side: what the mock partners received, never Headway's own database.

| Level | Scenarios | Checks passed |
|---|---|---|
| Level 1 | health, per-key order, DLQ and replay, mixed partners | **33 / 33** |
| Level 2 | noisy neighbour, weights, Retry-After, circuit breaker, rolling deploy | **36 / 36** |
| Level 3 | key rotation, why-slow, dashboard | **15 / 15** |
| Chaos | `kill -9` a worker, frozen worker, Postgres restart | **19 / 19** |
| **All** | **15 scenarios** | **103 / 103** |

Every scenario that sends traffic (12 of the 15) also checks that nothing was lost, nothing
arrived out of order, every duplicate kept its delivery ID and every signature verified.
Per-check detail is in the [scorecard](docs/evidence/scorecard.md).

| Scenario | What happened | Result |
|---|---|---|
| Noisy neighbour | Tenant A floods 100,000 events; its backlog grows from 25,488 to 126,988 while tenant B sends 300 | B's p95 **174 ms** (limit 2 s); 200,300 of 200,300 delivered |
| Weights 3:1 | Both tenants backlogged for 1 min 25 s | 64,360 vs 21,453 deliveries: **3.00 : 1**; every sliding minute within 0.0% of 3:1 |
| Mixed partners | Healthy, slow (10 s), flapping (40% errors) and rate-limited partners at once | 3,020 of 3,020 delivered, **0** out of order, **0** requests inside a Retry-After window |
| Retry-After | A partner answers `429` with `Retry-After: 30` | **0** requests inside the 30 s window; the next came 29.98 s after the 429 by the partner's clock ([note](docs/evidence/scorecard.md#notes-on-this-run)); the tenant's other endpoint kept going (p95 103 ms) |
| Circuit breaker | A partner fails 5 times in 10 s | Opened at the threshold, **0** requests while open (one probe per open period), closed on recovery; the tenant's healthy endpoint kept going (p95 81 ms) |
| DLQ and replay | `paid` fails 8 times; `shipped` and a later event are behind it | All three parked together; replay delivered paid → shipped → delivered |
| Rolling deploy | `deploy/rollout.sh v2` replaces both workers and the API mid-traffic (19 s) | 22,500 of 22,500 delivered, **0** duplicates; 3 of 3 processes on v2 |
| Key rotation | Rotate under traffic; the partner switches secrets mid-stream | **0** failed verifications before and after the switch |
| `kill -9` a worker | SIGKILL mid-traffic | Survivor took over in 10.1 s (lease 10 s); 18,000 of 18,000 delivered |
| Frozen worker | `docker compose pause` past the lease, then wake it | **0** sends on the stale lease; 24 duplicates, all with their original IDs; 14,400 of 14,400 delivered |
| Postgres crash | Kill Postgres mid-traffic, start it again | API ready 8.3 s after the crash; delivery resumed 1.2 s later; 12,000 of 12,000 delivered |
| Why is it slow? | Four tenants: rate-limited, breaker open, a parked key, healthy | `/why` named the right top cause **4 of 4** times |
| Dashboard | Prometheus and Grafana, provisioned by Compose | 3 of 3 targets scraped, p95 per tenant, 6 alert rules, 24-panel dashboard: **5 / 5** |

**Throughput, on my machine** (Apple M2 laptop, Docker Desktop with 8 CPUs and 3.8 GiB): the API
accepted tenant A's 100,000 events in 4 s, and the two workers drained the backlog at about
2,500 deliveries per second. These are measurements from one laptop, not guarantees; the one
Postgres is the ceiling.

### Why is tenant B slow right now?

A real answer, not a mock-up: a tenant whose partner allows 5 requests a minute, then answers
`429` with `Retry-After: 60`, sends 40 events. Three seconds later:

```bash
curl -s http://localhost:18080/v1/tenants/globex/why -H 'Authorization: Bearer dev-admin-token'
```

```json
{
  "tenant": "globex",
  "verdict": "Mainly partner rate limited at globex-erp (35 events): the partner answered 429; honouring Retry-After until 2026-12-08T17:29:13Z (57s from now).",
  "reasons": [{"code": "partner_rate_limited", "endpoint": "globex-erp", "events_affected": 35}],
  "endpoints": [{
    "id": "globex-erp", "owner": "worker-1-e3dc1a", "lease_valid": true,
    "paused_until": "2026-12-08T17:29:13.079488Z", "circuit": "closed",
    "due_events": 35, "backing_off_events": 0, "parked_events": 0,
    "delivered_last_minute": 5, "throttled_last_minute": 1
  }]
}
```

Abridged: some fields are left out, and none is changed.

The cause is the partner's rate limit, and the endpoint row is the evidence: 5 delivered and 1
throttled in the last minute, a pause that ends on its own, a live owner, a closed breaker and
nothing parked. The full response and the commands that produced it:
[docs/evidence/why-example.md](docs/evidence/why-example.md).

### The dashboard

A real capture of the Grafana dashboard that Compose provisions, taken during a noisy-neighbour
run on 9 Dec 2026 (00:27 to 00:30 IST) and filtered to that run's two tenants:

![Grafana dashboard during the noisy-neighbour scenario: tenant A's p95 accept-to-delivery at 1.95 minutes, tenant B's at 235 ms](docs/evidence/dashboard.png)

Tenant A floods 100,000 events and its p95 from accept to delivery climbs to almost 2 minutes.
Tenant B sends 10 events a second at the same time and ends the window at 235 ms (1.83 s at its
worst, inside the 2 s limit). The lower panels are the causes `/why` looks for: no endpoint held
back, no breaker open, no `Retry-After` pause and nothing parked, so A's delay is its own queue.
That run passed 6 of 6 checks, with 200,300 of 200,300 deliveries arrived.

## CI blocks bad deploys

Lint, race and integration tests, `govulncheck`, a Trivy scan of the image (fails on any fixable
critical CVE) and the end-to-end harness all gate the job that publishes the image. Two branches
keep red runs as evidence:

| Run | What it shows |
|---|---|
| [main @ 80093e9](https://github.com/JeyaViknan/Headway/actions/runs/48102032890) | all six jobs green (lint, test, vulncheck, image, e2e, deploy), image published |
| [demo/failing-test](https://github.com/JeyaViknan/Headway/actions/runs/48049840574) | a failing test: deploy skipped |
| [demo/vulnerable-base](https://github.com/JeyaViknan/Headway/actions/runs/48049841842) | the same code on `alpine:3.14.0`: 4 critical CVEs, deploy skipped |

Details, logs and the CVE list: [docs/evidence/ci.md](docs/evidence/ci.md). To deploy by hand,
`deploy/rollout.sh <version>` builds the image, runs migrations and replaces worker-1, worker-2
and the API one at a time, waiting for each to be healthy.

## API

| Method and path | What it does |
|---|---|
| `POST /v1/events` | accept events; `202` means committed; idempotency keys make retries safe |
| `GET /v1/events/{id}` | an event's deliveries and every attempt |
| `PUT /v1/tenants/{id}`, `PUT /v1/endpoints/{id}` | create or update tenants (weight) and endpoints (URL, rate, in-flight cap) |
| `POST /v1/endpoints/{id}/keys/rotate` | start a signing-key rotation |
| `GET /v1/dlq`, `POST /v1/dlq/replay` | list parked keys; replay them in order |
| `GET /v1/tenants/{id}/why` | why this tenant is slow right now, with evidence |

Full reference, examples and delivery headers: [docs/api.md](docs/api.md).

## Known limitations

- **At-least-once, not exactly-once.** Partners must deduplicate on `X-Delivery-Id`. Duplicates
  only follow a crash, a timeout or a lost lease, and always keep their ID.
- **One Postgres, no HA.** It is the single point of failure and the throughput ceiling. Losing
  it stops ingest and delivery until it is back; nothing committed is lost.
- **A crash takeover waits one lease TTL (10 s).** A graceful deploy hands over in about half a
  second.
- **Fairness is per worker.** A tenant with fewer endpoints than workers gets its weighted share
  only on the workers that own its endpoints.
- **One poison key can open its endpoint's circuit breaker** until that key is parked, briefly
  slowing other keys at that endpoint.
- **Signing secrets are stored unencrypted** in Postgres, and the demo stack uses fixed demo
  credentials (`dev-admin-token`, Postgres `headway`/`headway`). Override them for anything real.
- **No retention yet.** Delivered rows grow until a cleanup job exists.
- **The timing checks were tuned on one machine.** On a much slower one, a latency or ratio target
  could miss while the correctness checks (loss, order, IDs, signatures) still pass.

## With another week

1. **Key-aware circuit breaker**: open only when several distinct keys fail, so one poison event
   can't slow its neighbours.
2. **Postgres HA** with synchronous replication, and time-partitioned `deliveries` and `attempts`
   tables with retention.
3. **Global fairness** across workers with a shared per-tenant virtual clock.
4. **Signing secrets in a KMS**, and Standard Webhooks headers as an opt-in per endpoint.
5. **Adaptive rate limits** that lower an endpoint's rate after repeated `429`s, and automatic
   disabling of endpoints that stay down for hours.
6. **Kubernetes manifests** with a PodDisruptionBudget and preStop drain, replacing the Compose
   rollout script.

## Documentation

| Document | What's in it |
|---|---|
| [DESIGN.pdf](DESIGN.pdf) | **The design document** (two A4 pages): assumptions, components, data model, consistency, failures, what was left out |
| [docs/DESIGN.md](docs/DESIGN.md) | The same design as a GitHub page, with Mermaid diagrams |
| [docs/design-notes.md](docs/design-notes.md) | Mechanics: lanes, the scheduler, leases and handover, the gate, the DLQ, `/why`, configuration |
| [docs/api.md](docs/api.md) | API reference and what a partner receives |
| [docs/evidence/](docs/evidence/README.md) | Scorecard of the latest full run, raw results, CI runs, a real `/why` answer, a quick-start log |

## Repository layout

```text
DESIGN.pdf          the two-page design document
cmd/headway/        one binary: api, worker, migrate
internal/           ingest, lanes, worker (scheduler, gate, leases, acker), api, admin, signing,
                    db, config, ops
harness/            separate Go module: mock partners, load generator, ledger, checker, scenarios
deploy/             rollout script, Prometheus rules, Grafana dashboard
docs/               design, notes, API, evidence
```
