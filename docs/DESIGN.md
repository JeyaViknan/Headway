# Headway: design

Headway delivers order, payment and shipment events from about 30 tenants to about 200 partner
endpoints: signed, in order per key, fairly across tenants, and without loss across deploys. This
document covers the decisions and their trade-offs; mechanics and parameters are in
[design-notes.md](design-notes.md), measured results in [evidence/](evidence/README.md).

## 1. Assumptions

- **Order means acceptance order, per (endpoint, partition key).** A producer waits for `202`
  before sending the next event for a key. Each endpoint progresses on its own.
- **Success is HTTP 2xx**; partners deduplicate on `X-Delivery-Id` (delivery is at-least-once).
- **One Postgres instance**, synchronous commit, no HA. Load: 30 tenants, 200 endpoints,
  100k-event bursts from one tenant, a few thousand deliveries per second.

## 2. The hard core

1. **Per-key order against parallel delivery**, without one failing key blocking any other.
2. **Weighted fair scheduling over a shared broker**, so one tenant's backlog cannot starve others.
3. **Handing work over** on a deploy, a crash or a frozen worker without losing or reordering.
4. **Answering "why is tenant B slow right now?"**

## 3. Components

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

One binary, three roles (`api`, `worker`, `migrate`). The API is stateless and a worker's state
can be rebuilt from Postgres. In a worker, one scheduler goroutine owns all scheduling state (no
locks), senders make the HTTP calls, and one acker group-commits results. The harness is a
separate module that never imports service code.

## 4. Decisions

**4.1 Postgres is store and broker.** The hard state is per key: lane heads, retry timers, parked
keys, ordered replay, ownership. Those are rows and transactions, and one durable system has no
"in the database but not the broker" gap. *Rejected:* Kafka orders by partition, not key (one
failing key blocks its partition) and would still need a database for parked keys and timers.
*Cost:* one Postgres is the throughput ceiling and a single point of failure.

**4.2 Lanes: one delivery in flight per (endpoint, key).** A lane is two counters, `next_seq`
(tail) and `head_seq` (next to deliver). Accept increments `next_seq` under the lane's row lock, in
the same transaction, so sequence numbers are dense and *k+1* is never visible before *k*. The
next event goes out only after the previous ack **commits**. Parallelism comes from many lanes;
head-of-line blocking stays inside one. *Rejected:* a global auto-increment ID, handed out before
commit, so event 11 can be visible before event 10. *Cost:* one round trip per event per key.

**4.3 Endpoint leases fenced by an epoch.** The epoch rises on every change of owner. Each ack
transaction locks the lease row and checks owner and epoch, so a worker that lost its lease cannot
ack; it also stops sending at a local deadline that ends before the stored expiry. On SIGTERM a
worker stops dispatching, finishes in-flight requests, acks only 2xx and releases each endpoint
once idle; a peer resumes at `head_seq`. After `kill -9` the lease expires (10 s) and the unacked
head is resent with its original delivery ID. *Rejected:* leases per lane (millions of rows), per
tenant (unbalanced), or hashing keys to workers without fencing (two owners during a rebalance).
*Cost:* a crash takeover waits one lease TTL.

**4.4 Deficit round robin over tenants.** Fairness divides a worker's dispatch slots. Each round a
backlogged tenant earns `weight` credits and spends one per dispatch; a tenant with nothing
eligible is skipped and its credit reset, so no capacity idles and nobody saves up credit.
Endpoints take turns within a tenant, oldest lane first. *Rejected:* a worker pool per tenant
(wastes capacity), priority queues (starvation). *Cost:* fairness is per worker, so a tenant with
fewer endpoints than workers gets its share only where its endpoints live.

**4.5 The DLQ is a lane state.** After 8 failed attempts the lane is parked: its head and every
later event for that key at that endpoint, including later arrivals. Replay un-parks it and the
backlog delivers in order. *Rejected:* a separate DLQ table, where later events slip past the
failed one. *Cost:* a parked key waits for a replay, by design.

**4.6 One gate per endpoint.** A token bucket (a new owner starts empty), a Retry-After pause saved
to the database, and a breaker (5 failures in 10 s, open 30 s, then one probe that is a real lane
head, so order holds). Retries use exponential backoff with full jitter. *Cost:* the breaker counts
all keys, so one poison key can open it until the key parks.

**4.7 Rotation signs with both keys.** `X-Signature: v1=…, v2=…` carries one HMAC-SHA256 of
`delivery_id.timestamp.body` per signing key, so during a rotation a partner switches secrets
whenever it likes.

**4.8 "Why is B slow?" is an API.** `GET /v1/tenants/{id}/why` ranks causes (DLQ, open circuit,
partner 429, retrying, slow partner, own rate limit, no owner, disabled, fair share, backlog) by how
many of B's events each holds up, with evidence. Grafana shows the same per tenant.

## 5. Data model

| Table | Holds |
|---|---|
| `events` | tenant, partition key, type, payload, idempotency key (unique per tenant) |
| `lanes` | (endpoint, key): `idle`/`ready`/`parked`, `head_seq`, `next_seq`, `ready_at`, attempts |
| `deliveries` | one per (event, endpoint): the delivery ID partners see, lane, seq |
| `endpoint_leases` | owner, epoch, expires_at |
| `endpoints`, `endpoint_keys` | URL, rate, in-flight cap, saved pause and breaker; versioned secrets |
| `tenants`, `workers`, `attempts` | weight; heartbeats; one audit row per HTTP attempt |

"In flight" is never stored; it lives in the owner's memory, so a crash leaves nothing to clean up.

## 6. Consistency model and guarantee

- **Accept** is one transaction; `202` means committed. A repeated idempotency key returns the
  original IDs.
- **At least once:** every accepted event reaches every subscribed endpoint, or sits in the DLQ.
- **Order:** per (endpoint, key), one at a time, in acceptance order.
- **Duplicates** happen only after a crash, a timeout after the partner got the request, or a lease
  lost between send and ack. A duplicate is the lane's latest unacked event with its original
  delivery ID, so a partner never sees an older event after a newer one.
- **Residual risk:** a frozen worker's last request, delayed in the network past the new owner's
  next send. A dense `X-Sequence` on every delivery lets partners drop `seq ≤ last seen`.

## 7. Failure modes

| Failure | Handling |
|---|---|
| Partner 5xx or timeout | Only that lane waits; backoff with jitter; parked after 8 attempts |
| Partner 429 + Retry-After | Endpoint paused that long, saved to the DB; not an attempt |
| Partner flapping | Breaker opens for 30 s, then one probe; success closes it |
| Partner slow (10 s) | 15 s timeout; `max_in_flight` stops it taking every slot |
| Worker SIGTERM | Drain and hand over; timeouts nest 10 s < 15 s HTTP < 20 s drain < 30 s Docker |
| Worker `kill -9` | Lease expires in 10 s; a peer resends unacked heads with the same IDs |
| Worker frozen | Acks fail the epoch check; it stops sending at its local deadline |
| Postgres restart | API returns 503, producers retry with idempotency keys; workers resume from committed state |

## 8. Left out on purpose

| Left out | Risk that remains |
|---|---|
| Exactly-once delivery | Impossible over HTTP; partners deduplicate on delivery ID |
| Postgres HA | A lost primary stops ingest and delivery until it returns |
| Global fairness across workers | See 4.4 |
| KMS for signing secrets | Secrets sit in Postgres in plain form |
| Key-aware circuit breaker | One poison key can open its endpoint's breaker |
| Retention and partitioning | Delivered rows grow until a cleanup job exists |

## 9. How it is checked

The harness records every `202` and every request the mock partners receive, then checks from the
partner's side: nothing lost, no request for seq *s* before *s−1* got a 2xx, duplicates keep their
delivery ID, every signature verifies. The checker is tested against planted violations. Results
of every level, the chaos scenarios and the CI gates are in [evidence/](evidence/README.md).
