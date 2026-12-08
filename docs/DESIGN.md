# Headway: design

> **The primary design document is [DESIGN.pdf](../DESIGN.pdf)** (two A4 pages). This page carries the
> same content for reading on GitHub, with Mermaid diagrams in place of the PDF's drawings. Mechanics
> and parameters are in [design-notes.md](design-notes.md); measured results are in
> [evidence/](evidence/README.md).

Headway delivers order, payment and shipment events from about 30 tenants to about 200 partner
webhooks, signed and in order per key. One Go binary runs as the `api` and the `worker`s; PostgreSQL
is both store and broker. It is built around the brief's four hard problems:

| Hard core | How Headway answers it |
|---|---|
| 1. Order vs. parallelism | One delivery in flight per **lane** (endpoint, key), so a failing key blocks only itself |
| 2. Fairness on a shared broker | **Deficit round robin** over tenants splits each worker's dispatch slots by weight, whatever the backlog |
| 3. Handover without loss | **Leases fenced by an epoch:** drain, ack only 2xx, resume at `head_seq` |
| 4. "Why is tenant B slow?" | `GET /v1/tenants/{id}/why` ranks the causes holding B's events, with evidence |

## 01 Assumptions

- **Order** is acceptance order per (endpoint, partition key); a producer waits for `202` before the
  next event for a key.
- **Success** is any 2xx; delivery is at-least-once and partners deduplicate on `X-Delivery-Id`.
- **One PostgreSQL 17**, no HA. **Load:** 30 tenants, 200 endpoints, 100k-event bursts, a few
  thousand deliveries/s.
- **Partners** may be slow, flapping or rate-limited; **workers** may be stopped, killed or frozen.

> **Decision · storage: PostgreSQL is both the store and the broker.**
> *Why:* the hard state is per key (lane heads, retry times, parked keys, owners). As rows and
> transactions, nothing is "in the database but not the broker".
> *Rejected:* Kafka orders by partition, not key; timers and parked keys would still need a database.
> *Cost:* a throughput ceiling and a single point of failure.

## 02 Components

```mermaid
flowchart TB
    prod([producers: tenant services]) -- "POST /v1/events<br/>idempotency key" --> api["api<br/>ingest · admin · /why<br/>stateless; 202 = committed"]
    api -- "one transaction:<br/>event + lane + delivery" --> pg[("PostgreSQL 17<br/>store and broker<br/>lanes · deliveries · leases")]
    pg <-- "lease + epoch (renew 2 s, TTL 10 s)<br/>poll every 100 ms · fenced acks, group commit" --> wk
    subgraph wk["worker × 2: owns a share of the endpoints; one goroutine holds all scheduling state"]
        direction LR
        leases["leases<br/>acquire, renew<br/>local deadline"]
        acker["acker<br/>group commit<br/>epoch check"]
        sched["scheduler<br/>DRR by weight<br/>oldest lane first"] --> gate["gate<br/>token bucket<br/>429 · breaker"] --> send["senders<br/>HMAC-signed<br/>15 s timeout"]
        send -. "results" .-> acker
    end
    send -- "X-Signature · X-Delivery-Id · X-Sequence" --> partners([partners: ~200 webhooks])
    harness["harness/ (separate Go module)<br/>load generator · mock partners<br/>ledger + invariant checker"] -. "plays producer and partners" .-> prod
    api -. "/metrics" .-> prom[Prometheus] --> graf["Grafana<br/>per-tenant latency, why"]
    wk -. "/metrics" .-> prom
```

**Key rotation:** `X-Signature: v1=…, v2=…` has one HMAC-SHA256 of `delivery_id.timestamp.body` per
live (non-retired) key in `endpoint_keys`; both sign during a rotation, so a partner can switch
secrets at any time.

## 03 Data model

```mermaid
erDiagram
    tenants ||--o{ endpoints : owns
    tenants ||--o{ events : sends
    endpoints ||--o{ endpoint_keys : "signs with"
    endpoints ||--|| endpoint_leases : "owned through"
    endpoints ||--o{ lanes : has
    lanes ||--o{ deliveries : "seq 1..n"
    events ||--o{ deliveries : "fans out to"
    deliveries ||--o{ attempts : "audit row per HTTP attempt"
    workers ||--o{ endpoint_leases : holds
    lanes {
        text endpoint_id UK
        text partition_key UK
        text state "idle, ready or parked"
        bigint head_seq "next to deliver"
        bigint next_seq "next to hand out"
        timestamptz ready_at
        int attempts
    }
    endpoint_leases {
        text endpoint_id PK
        text owner "worker id"
        bigint epoch "fencing token"
        timestamptz expires_at
    }
    deliveries {
        bigint id PK "the X-Delivery-Id"
        bigint lane_id UK
        bigint seq UK
        bigint event_id FK
    }
    events {
        bigint id PK
        text tenant_id
        text partition_key
        text idempotency_key "unique per tenant"
    }
```

| Table | Holds |
|---|---|
| `tenants` | id, weight 1–1000, API key hash |
| `endpoints` | tenant, URL, event types, rate, burst, `max_in_flight`, saved pause and circuit state |
| `endpoint_keys` | (endpoint, version) → secret, state `active` / `retiring` / `retired` |
| `events` | tenant, partition key, type, payload; unique (tenant, idempotency key) |
| `lanes` | unique (endpoint, key); `idle` / `ready` / `parked`; `head_seq ≤ next_seq`; `ready_at`, attempts |
| `endpoint_leases` | owner, **epoch** (the fencing token), `expires_at` |
| `deliveries` | `id` = `X-Delivery-Id`; unique (lane, seq); event |
| `attempts`, `workers` | one audit row per HTTP attempt; worker version, heartbeat, draining |

In-flight state is never stored: it lives in the owning worker's memory, so a crash leaves nothing
to clean up.

## 04 Ordering and consistency

A lane is a queue described by two counters. For example, with seqs 1–2 delivered, 3 in flight and
4–5 waiting, `head_seq = 3` and `next_seq = 6`.

- **Accept is one transaction:** the event, `next_seq + 1` under the lane's row lock, and a delivery
  row per endpoint. `202` means committed; a repeated idempotency key returns the original IDs.
- **Seqs are dense per lane,** so *k*+1 is never visible before *k*. A global ID can't promise that:
  it is handed out before commit.
- **One delivery in flight per lane.** The next is read only after the previous ack commits; the
  ack checks owner and epoch, then advances `head_seq`.

> **Guarantee.** At least once to every subscribed endpoint, or held in the DLQ; order per
> (endpoint, key) is acceptance order. A duplicate follows only a crash, a timeout or a lost lease,
> and keeps its `X-Delivery-Id`.

> **Residual risk.** A frozen worker's last request, delayed past the new owner's next send, could
> arrive out of order. `X-Sequence` is dense per (endpoint, key), so a partner can drop any
> `seq ≤ last seen`.

## 05 Weighted fair scheduling

Dispatch order on one worker while both tenants are backlogged (A: weight 3, 100,000 queued;
B: weight 1, 10 queued; C: nothing ready, skipped): `A A A B | A A A B | A A A B`.

Each worker runs **deficit round robin** over tenants with ready lanes: a tenant earns `weight`
credits per round and spends one per dispatch; a tenant with nothing ready is skipped and its credit
reset. Endpoints take turns; the oldest lane goes first. Fairness divides **dispatch slots** (256 per
worker), not queue positions, so A's backlog never delays B.

- *Rejected:* one FIFO (B starves); pools per tenant (idle capacity); priority queues.
- *Cost:* fair per worker: a tenant with fewer endpoints than workers gets its share only where they
  live.
- *Measured:* B's p95 was 174 ms during A's 100,000-event flood; weights 3 : 1 split deliveries
  3.00 : 1 ([scorecard](evidence/scorecard.md)).

## 06 Ownership and stale-worker fencing

```mermaid
sequenceDiagram
    participant W1 as worker-1
    participant DB as lease row
    participant W2 as worker-2
    W1->>DB: renew at t = 2 s (epoch 7, expires_at ≈ 12 s)
    Note over W1: 1. frozen after its last renewal
    Note over W1: 2. t = 10 s: local deadline 2 + TTL 10 − margin 2, stops sending
    W2->>DB: 3. t ≈ 12 s: lease expired, take it (epoch 8)
    Note over W2: resume at head_seq
    Note over W1: 4. wakes
    W1-xDB: ack under epoch 7: refused (7 ≠ 8), nothing recorded
```

Every ack locks the lease row `FOR SHARE` and checks owner and epoch, so a takeover waits for an ack
in progress and a stale owner records nothing. The local deadline always ends before the stored
expiry, leaving a gap of at least 2 s in which nobody sends.

- *Rejected:* leases per lane (millions of rows) or per tenant (unbalanced); hashing keys to workers
  without fencing (two owners mid-rebalance).

## 07 Rolling deploy and crash recovery

On SIGTERM a worker: **1.** marks itself not ready and stops dispatching; **2.** drains in-flight
requests (≤ 20 s); **3.** acks 2xx only, fenced by epoch; **4.** releases each endpoint once it is
idle; **5.** a peer takes it (epoch + 1) and resumes at the head.

Timeouts nest, so a draining worker never outlives its own deadline: slow partner 10 s < HTTP
timeout 15 s < drain 20 s < Docker grace 30 s.

- **Graceful:** a peer takes over in about 0.5 s at `head_seq`, which moves only on a committed ack.
  `deploy/rollout.sh` replaces both workers, then the api.
- **`kill -9`:** the lease expires after 10 s; the peer resends unacked heads with their original IDs.

## 08 DLQ and ordered replay

```mermaid
flowchart LR
    subgraph parked["lane (endpoint, order-42): PARKED after the 8th failed attempt"]
        direction LR
        p1["paid ✗ ×8"] --- p2[shipped] --- p3["delivered<br/>(arrives later, joins)"]
    end
    parked -- "POST /v1/dlq/replay" --> r1[paid] --> r2[shipped] --> r3[delivered]
```

- **Retries** back off exponentially with full jitter (base 1 s, cap 5 min; 250 ms and 30 s in the
  demo). After **N = 8** failures the lane is **parked**.
- **The DLQ is a lane state:** one row update parks the head and every later event for the key,
  including later arrivals. `POST /v1/dlq/replay` un-parks it.
- *Rejected:* a separate DLQ table (later events slip past). *Cost:* a parked key waits for a replay.

## 09 What can fail, and how it is handled

| Failure | Handling | What still holds | Tested by |
|---|---|---|---|
| 5xx or timeout | Only that lane waits; backoff with full jitter; parked after 8 attempts | Other keys flow; order holds | `per-key-order` |
| 429 + Retry-After | Endpoint paused until the given time, saved to the database; not an attempt | A new owner honours the pause | `retry-after` |
| Partner flapping | 5 failures in 10 s open the breaker for 30 s, then one probe: a real lane head | Order holds; no attempts used | `circuit-breaker` |
| Partner slow (10 s) | 15 s HTTP timeout; `max_in_flight` caps one endpoint's slots | Other endpoints keep their slots | `mixed-partners` |
| One tenant floods | DRR serves every other tenant with ready work in each round | Other tenants' latency unaffected | `noisy-neighbour` |
| Worker SIGTERM | Drain; fenced ack of 2xx only; release; peer resumes at `head_seq` | No loss | `rolling-deploy` |
| Worker `kill -9` | Lease expires after 10 s; a peer resends the unacked heads | No loss; duplicates keep their ID | `kill-worker` |
| Worker frozen | Stops sending at its local deadline; its acks fail the epoch check | No send or ack on a stale lease | `zombie-worker` |
| PostgreSQL restart | api answers 503; producers retry with the same idempotency keys | Workers resume from committed state | `postgres-restart` |

Each row is a harness scenario run against the live stack. The checker sees only what producers were
told (`202`) and what the mock partners received: no loss, no seq *s* sent before *s*−1 got a 2xx,
duplicates keep their ID, every signature verifies. It is itself tested against planted violations.

## 10 Left out on purpose

| Left out | Why | Risk that remains |
|---|---|---|
| Exactly-once | Impossible over plain HTTP | Partners deduplicate on `X-Delivery-Id` |
| PostgreSQL HA | Failover testing doesn't fit 24 h | A lost primary stops ingest and delivery until it returns |
| Global fairness | Per-worker DRR needs no coordinator | Share only where a tenant's endpoints live (05) |
| Key-aware breaker | One breaker per endpoint is simpler | One poison key can open it until the key parks |
| KMS, retention | Not needed for the hard core | Secrets in plain form; delivered rows grow |

## 11 Trade-offs in one place

| Chose | Gained | Paid |
|---|---|---|
| PostgreSQL as broker | Per-key state in transactions | Throughput ceiling; single point of failure |
| One in flight per lane | Strict per-key order | A round trip per event per key |
| Leases + epoch | One sender per lane; fenced acks | Crash takeover waits one TTL (10 s) |
| DRR per worker | Fair whatever the backlog | Fair per worker, not globally |
| At least once | No loss, provable from outside | Partners must deduplicate |
