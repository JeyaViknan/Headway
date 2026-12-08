# Headway: design document

> The design document is [DESIGN.pdf](../DESIGN.pdf) (two A4 pages). This page has the same text,
> with diagrams GitHub can render. The mechanics and exact parameters are in
> [design-notes.md](design-notes.md), and the measured results are in [evidence/](evidence/README.md).

Many tenants send order, payment and shipment events through Headway, and each one has to reach
every partner webhook that asked for it. Sending a webhook is easy; keeping the promises around it
is the work. A partner must never see *shipped* before *paid*, one tenant's backlog must not slow
the others, and a deploy or a crashed worker must not lose an event. This is how I reasoned about
it, weak spots included.

## 1. Assumptions

- Order matters per (endpoint, partition key), say one order at one partner. Producers wait for
  our `202` before sending a key's next event, so acceptance order is delivery order.
- A 2xx means delivered. Delivery is at least once; partners deduplicate on `X-Delivery-Id`.
- About 30 tenants, 200 endpoints and bursts of 100,000 events: one PostgreSQL 17 instance is
  enough.
- Partners will be slow, flaky, rate limited or down; workers will be redeployed, killed and
  sometimes frozen.

## 2. Components

```mermaid
flowchart TB
    harness["harness (separate Go module)<br/>load, mock partners,<br/>invariant checker"] -. "drives" .-> prod
    prod([Producers<br/>tenant services]) -- "POST /v1/events" --> api["api<br/>ingest, admin, /why"]
    api -- "one transaction" --> pg[("PostgreSQL 17<br/>store and queue")]
    pg <-- "leases, ready lanes, fenced acks" --> wk
    subgraph wk["worker × 2: each owns a share of the endpoints"]
        direction LR
        leases["leases<br/>10 s, epoch"]
        sched["scheduler<br/>DRR"] --> gate["gate<br/>rate, 429"] --> send["senders<br/>HMAC"] --> acker["acker<br/>batched"]
    end
    wk -- "signed POST" --> partners(["Partners<br/>~200 webhooks"])
    wk -. "/metrics" .-> mon["Monitoring<br/>Prometheus, Grafana"]
```

Headway is one Go binary that runs as the **api** or as a **worker**. The api stores each event,
plus one delivery per subscribed endpoint on that endpoint's lane for the key, in a single
transaction, and answers `202` only after the commit; `/why` reads the same tables to explain a
slow tenant. The two workers each own a share of the endpoints through a lease and pick tenants by
deficit round robin, so every tenant with work gets slots in proportion to its weight. A gate per
endpoint applies the rate limit, `Retry-After` and a circuit breaker.

I chose PostgreSQL over Kafka or Redis because the state that matters is per key, and in
PostgreSQL it changes in the same transaction as the event behind it. It costs me a throughput
ceiling and a single point of failure.

## 3. Data model

```mermaid
erDiagram
    tenants ||--o{ endpoints : owns
    tenants ||--o{ events : sends
    endpoints ||--o{ endpoint_keys : "signs with"
    endpoints ||--|| endpoint_leases : "owned through"
    workers ||--o{ endpoint_leases : holds
    endpoints ||--o{ lanes : has
    lanes ||--o{ deliveries : "seq 1..n"
    events ||--o{ deliveries : "fans out to"
    deliveries ||--o{ attempts : "one per HTTP try"
    lanes {
        text endpoint_id UK
        text partition_key UK
        bigint head_seq "oldest not yet delivered"
        bigint next_seq "number for the next event"
        text state "idle, ready or parked"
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

`lanes` carries the design: `next_seq` is the number the next accepted event gets, `head_seq` the
oldest one not yet delivered, and everything between them waits in order. Nothing about requests
in flight is stored, so a crash leaves nothing to clean up.

## 4. How the data stays consistent

**One rule holds everything together: a lane has at most one delivery in flight, and the next one
leaves only after the previous acknowledgement is committed.**

Accepting an event locks the lane row and takes `next_seq` in the same transaction that inserts
the deliveries, so sequence numbers per lane are dense and a gap would show. A repeated
idempotency key returns the original IDs.

On a 2xx the acker locks the lease row and checks that this worker still owns the endpoint under
the same epoch. Only then does it mark the delivery done and move `head_seq` on. Leases last 10 s
and renew every 2 s, and a worker stops sending 8 s after it last sent a renewal, so it stops even
if it can't reach the database to find out it lost the lease.

```mermaid
sequenceDiagram
    participant W1 as worker-1
    participant DB as lease row
    participant W2 as worker-2
    W1->>DB: renew at t = 2 s (epoch 7)
    Note over W1: frozen after its last renewal
    Note over W1: t = 10 s: its own deadline passes, it stops sending
    W2->>DB: t = 12 s: lease expired, take it (epoch 8)
    Note over W2: resume at head_seq
    Note over W1: wakes up
    W1-xDB: ack under epoch 7: refused, nothing recorded
```

The promise: every accepted event reaches every subscribed endpoint at least once, or waits in
the DLQ, in acceptance order per (endpoint, key), and duplicates keep their delivery ID. One gap I
couldn't close from Headway's side is a frozen worker's last request arriving late out of a
network buffer. `X-Sequence` is dense per key, so a partner can drop anything that isn't newer
than what it has.

## 5. What can fail, and how I handle it

I planned as if each of these would happen during the demo.

| What fails | What Headway does |
|---|---|
| Partner: 5xx or timeout | Only that key waits. It backs off with full jitter (1 s up to 5 min); after 8 attempts it parks in the DLQ with every later event for the key, and replay sends them in order. |
| Partner: 429 | The endpoint waits until Retry-After. The pause is stored, and it isn't an attempt. |
| Partner keeps failing | 5 failures in 10 s open the breaker for 30 s, then one real event goes out as the probe. |
| Partner is slow | A 15 s timeout, and a cap on requests in flight per endpoint. |
| One tenant floods | DRR keeps serving the others: B's p95 was 174 ms while A flooded 100,000 events. |
| Worker deployed (SIGTERM) | It stops taking work, finishes and records what is in flight, and releases its leases. The other worker resumes at `head_seq` in about half a second. |
| Worker killed (`kill -9`) | Its leases run out after 10 s, and the other worker resends the unacknowledged heads with their original IDs. |
| Worker frozen, then wakes | It stopped sending at its own deadline, and its late acks fail the epoch check. |
| PostgreSQL restarts | The api answers 503 and producers retry with the same idempotency key. Workers resume from what was committed. |

Each row is a harness scenario, run against the real stack and judged only by what the mock
partners received. All 103 checks passed in the last full run ([evidence](evidence/README.md)).

## 6. What I left out on purpose

I cut these knowingly, to spend the time on the hard parts.

| Left out | Why, and what it costs |
|---|---|
| Exactly-once delivery | Impossible over plain HTTP. At least once with a stable ID is the honest promise. |
| PostgreSQL failover | I wanted to test failover properly, and it didn't fit in the time. If the database dies, everything waits for it, but nothing committed is lost. |
| Fairness across workers | Each worker is fair by itself, so a tenant whose endpoints share one worker gets its share only there. |
| A key-aware breaker | One poison key can open its endpoint's breaker until the key parks, slowing that endpoint's other keys for a while. I'd fix this first. |
| Secrets and retention | Signing secrets are stored unencrypted and delivered rows are never deleted. Production needs both. |
