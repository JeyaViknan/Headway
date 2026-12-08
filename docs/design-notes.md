# Headway: design notes

The detail behind the design document, [DESIGN.pdf](../DESIGN.pdf) (also as
[DESIGN.md](DESIGN.md)): how each decision is built, the exact parameters, and the edge cases.
Read the design document first; this page is supplementary.

- [1. Lanes and sequence numbers](#1-lanes-and-sequence-numbers)
- [2. Inside a worker](#2-inside-a-worker)
- [3. Fair scheduling in detail](#3-fair-scheduling-in-detail)
- [4. Ownership, handover and the frozen worker](#4-ownership-handover-and-the-frozen-worker)
- [5. Retries, the endpoint gate and the DLQ](#5-retries-the-endpoint-gate-and-the-dlq)
- [6. Signing and key rotation](#6-signing-and-key-rotation)
- [7. "Why is tenant B slow?"](#7-why-is-tenant-b-slow)
- [8. Data model](#8-data-model)
- [9. Failure modes in detail](#9-failure-modes-in-detail)
- [10. Configuration defaults](#10-configuration-defaults)
- [11. Left out on purpose](#11-left-out-on-purpose)
- [12. How it is checked](#12-how-it-is-checked)

## 1. Lanes and sequence numbers

The unit of order is a *lane*: one (endpoint, partition key) pair. A lane has at most one delivery
in flight, and its next event is dispatched only after the previous one is acknowledged **and that
acknowledgement is committed**. Parallelism comes from having many lanes, so tens of thousands of
orders deliver concurrently. Head-of-line blocking stays inside the lane: when order 42's `paid`
event keeps failing, only lane (endpoint, order 42) waits; order 43 and every other key keep
flowing.

**A lane is a queue described by two counters.** `next_seq` is the tail and `head_seq` is the next
event to deliver; pending = `next_seq − head_seq`. Accepting an event increments `next_seq` under
the lane's row lock, in the same transaction that inserts the delivery. So sequence numbers are
dense, and seq *k+1* can never become visible before seq *k*.

A global auto-increment ID would not work. Postgres hands out sequence values *before* commit, so
event 11 can commit before event 10, get delivered, and then event 10 appears. Lane rows are always
locked in (endpoint, key) order, so concurrent batches cannot deadlock.

"In flight" is never written to the database. It lives only in the owning worker's memory, which is
why a crashed worker leaves nothing to clean up.

```mermaid
stateDiagram-v2
    direction LR
    state "in flight (worker memory only)" as inflight
    [*] --> idle
    idle --> ready: event accepted
    ready --> inflight: owner dispatches the head
    inflight --> ready: 2xx committed, more pending
    inflight --> idle: 2xx committed, nothing pending
    inflight --> ready: failure, retry at now + backoff
    inflight --> parked: 8th failed attempt
    parked --> ready: DLQ replay
```

The database enforces the shape: `state` is `idle`, `ready` or `parked`; `head_seq <= next_seq`;
and a lane is `idle` exactly when `head_seq = next_seq`.

## 2. Inside a worker

One binary, three roles: `headway api`, `headway worker`, `headway migrate`. The API is
stateless; workers hold only in-memory state that can be rebuilt from Postgres.

Each worker keeps all its scheduling state in **one goroutine**: tenant credits, endpoint gates and
in-flight lanes. HTTP sends run in their own goroutines and report results back over a channel.
State is owned by one goroutine rather than shared, so it needs no locks. The scheduling logic
(DRR, token bucket, breaker, backoff) is pure code with an injectable clock, so it is unit-tested
directly.

Acks go through one **acker** goroutine that commits whatever has queued up in a single
transaction (up to 256 results): group commit, so the ack rate is not capped by one round trip
per delivery. A lane's slot is held until its ack commits, so the next event of that key is only
read after the previous result is durable.

Senders use a 15 s HTTP timeout, follow no redirects, refuse private and loopback addresses unless
`ALLOW_PRIVATE_TARGETS` is set (the demo stack sets it, because the mock partners live on the
Compose network), and identify themselves as `Headway/<version> (<worker id>)`.

There is no separate message broker because the hard parts of this problem are per-key state and
timers: lane heads, retry times, parked keys, ordered replay and ownership handover. In a database
those are rows and transactions. A log like Kafka orders by partition, not by key. On top of Kafka
you would still need a database for parked keys and retry timers, plus offset watermarks so that
one slow key doesn't block its whole partition. One durable system also means no "written to the
database but not to the broker" inconsistencies.

## 3. Fair scheduling in detail

Postgres is the broker. The queues per tenant are an index over ready lanes rather than separate
physical queues, because what has to be scheduled is lane heads, not messages. The resource that
fairness divides is a worker's **dispatch slots** (requests in flight; 256 per worker by default).

Each worker runs **deficit round robin** over tenants: a backlogged tenant earns `weight` credits
per round and spends one per dispatch. Tenants with nothing eligible are skipped and their credit
is reset, so the scheduler is work-conserving and no tenant can bank credit. Within a tenant,
endpoints take turns. Within an endpoint, the lane that has waited longest goes first.

Fairness is on slots, not on queue position, so the size of a noisy tenant's backlog does not
matter: a quiet tenant with work gets a slot in every round.

Each tenant's endpoints are spread evenly across workers, so per-worker fairness adds up to global
fairness. The limit, stated openly: a tenant with fewer endpoints than there are workers only gets
its share on the workers that hold its endpoints.

## 4. Ownership, handover and the frozen worker

The partition is the **endpoint**. A worker owns an endpoint through a lease row whose **epoch**
increases on every change of owner. Every ack is written in a transaction that first locks the
lease row (`FOR SHARE`) and checks owner and epoch, so a worker that has lost the lease cannot ack
anything.

Leases last 10 s and are renewed every 2 s. A worker's local deadline for an endpoint is the time
it *sent* its last successful renewal, plus the TTL, minus a 2 s margin. That deadline always ends
before the expiry stored in the database, so a worker stops sending before anyone else may start.

On SIGTERM a worker:

1. marks itself not ready and stops dispatching;
2. lets in-flight requests finish (drain deadline 20 s);
3. commits acks only for deliveries that got a 2xx;
4. releases each endpoint's lease as soon as that endpoint has nothing in flight;
5. exits.

```mermaid
sequenceDiagram
    autonumber
    participant W1 as worker-1 (stopping)
    participant DB as Postgres
    participant W2 as worker-2
    participant P as partner
    Note over W1: SIGTERM
    W1->>W1: not ready, stop dispatching
    W1->>P: in-flight requests finish
    P-->>W1: 2xx
    W1->>DB: ack (lease row locked, owner and epoch checked)
    W1->>DB: release the endpoint once nothing is in flight
    W2->>DB: acquire the lease, epoch + 1
    W2->>DB: read each lane's head_seq
    W2->>P: resume at head_seq
```

A peer acquires the released endpoints within about half a second and resumes at each lane's
`head_seq`. The head only moves on a committed ack, so this is the correct offset and order cannot
break. After `kill -9`, leases simply expire after 10 s and the same resume happens. Whatever was
in flight is sent again, with the same delivery ID.

**Why this keeps order across deploys:** endpoint ownership means only one process ever sends for
a lane. The lease is released only after that lane's in-flight request has finished. So no two
processes can ever have the same lane in flight at the same time.

**A frozen ("zombie") worker**, for example paused or stuck in a long GC, can't ack because the
epoch check fails. It also stops *sending* on its own, because of the local deadline above.

**Residual risk:** suppose a frozen worker sends a request just before its local deadline, and the
network delays that request until after the new owner's next send. That one request could arrive
out of order. The only complete fix is for the receiver to check, so every delivery carries
`X-Sequence`, which is dense per (endpoint, key). Partners can drop any `seq ≤ last seen`. The
harness reproduces the frozen worker with `docker compose pause` past the lease TTL
(`zombie-worker`) and checks that the woken worker sends nothing until it holds a new lease.

## 5. Retries, the endpoint gate and the DLQ

**Retries.** A failed head is retried with exponential backoff and full jitter: the delay after
attempt *n* is uniform in [0, min(cap, base·2^(n−1))]. Production defaults are base 1 s and cap
5 min; the demo stack uses 250 ms and 30 s so the scenarios finish in minutes.

**The gate.** Each endpoint has one gate, held by its owner:

- a **token bucket** (`rate_per_sec`, `burst`); a new owner starts with an empty bucket, so a
  handover cannot burst past the rate;
- a **Retry-After pause**: a 429 pauses the endpoint until the time given (seconds or HTTP date,
  capped at 1 h; 5 s if absent). It is not counted as a failure or an attempt, and it is saved to
  the database so a new owner respects it;
- a **circuit breaker**: 5 failures in 10 s open it for 30 s, then one probe is sent. The probe is
  the oldest waiting lane head, a real delivery, so order holds. Success closes the circuit;
  failure opens it again. No attempts are used while it is open;
- `max_in_flight`: a cap on concurrent requests to the endpoint, so a slow partner can't take
  every slot.

**Known interplay: one poison key and the breaker.** The breaker counts 5xx and timeouts across
all keys of an endpoint. A single key whose event always gets a 500 therefore opens the breaker
for the whole endpoint, and its retries take longer to reach the DLQ (each probe is one attempt).
Other keys resume as soon as the probe succeeds or the key is parked. A key-aware breaker (open
only when several distinct keys fail) is the fix; it is listed under section 11.

**The DLQ.**

- After N = 8 failed attempts the lane is **parked**. The head and every later event for that key
  at that endpoint are now in the DLQ, including events that arrive afterwards.
- The DLQ is a lane state, not a second queue, so this is a single row update and nothing can
  slip past.
- `GET /v1/dlq` lists parked keys, oldest first, with the last error. `POST /v1/dlq/replay`
  un-parks them; each lane then delivers its backlog in sequence order, ahead of anything newer.

## 6. Signing and key rotation

Every request carries `X-Delivery-Id`, `X-Timestamp` and `X-Signature: v1=<hex>, v2=<hex>`, where
each value is HMAC-SHA256 over `delivery_id.timestamp.body` with one key version.

During a rotation the new key is *active* and the old one is *retiring*: both sign, so a partner
can switch secrets whenever it likes without a single failed verification. The old version stops
signing when it is retired (explicitly, with `POST /v1/endpoints/{id}/keys/{version}/retire`, or
after its grace period). Partners should reject timestamps older than 5 minutes; the
`signing.Verify` helper does this with a constant-time compare.

## 7. "Why is tenant B slow?"

Throughput graphs show *that* B is slow, not *why*. `GET /v1/tenants/{id}/why` reads the lanes,
leases, endpoint gates and the last minute of attempts, and names the causes, ranked by how many of
B's waiting events each one holds up:

| Code | Meaning, with the evidence it reports |
|---|---|
| `dlq` | keys parked after 8 failed attempts; events held, how to replay |
| `circuit_open` | breaker open after repeated failures; when the probe goes, last error |
| `partner_rate_limited` | partner sent 429; paused until the Retry-After time |
| `retrying` | heads in backoff after a failure; last error |
| `partner_slow` | partner p95 ≥ 1 s with every slot to it busy |
| `endpoint_rate_limit` | delivering at the endpoint's own configured rate |
| `no_owner` | no worker holds the lease (crash or rebalance in progress) |
| `endpoint_disabled` | the endpoint is switched off; events are kept |
| `fair_share` | other tenants are busy; B's weight and guaranteed share of slots |
| `backlog` | just a queue, nothing wrong; oldest wait |

A disabled endpoint reports only `endpoint_disabled`. `fair_share` and `backlog` count only work
that could actually be sent now (endpoint enabled, circuit closed, not paused), so a tenant is
never told "other tenants are busy" when the real cause is its own partner.

The answer reads like "Mainly circuit open at ep_17 (464 events): the breaker is open after
repeated failures; one probe will be sent at 14:02:30; last error: HTTP 500. Also: backlog."
A tenant with nothing queued gets "Not slow" with its p95 accept-to-delivery latency. The same
numbers are exported as metrics, and the Grafana dashboard has a "Why is $tenant slow?" row.

## 8. Data model

| Table | Purpose |
|---|---|
| `events` | tenant, partition key, type, payload bytes, idempotency key (unique per tenant), accepted_at |
| `lanes` | (endpoint, partition key) → state `idle`/`ready`/`parked`, `head_seq`, `next_seq`, `ready_at`, attempts on the head, last error |
| `deliveries` | one row per (event, endpoint): the **delivery ID** partners see, lane, seq |
| `endpoint_leases` | owner, epoch, expires_at |
| `endpoints` | tenant, URL, subscribed event types, rate, burst, max in-flight, persisted pause and breaker state |
| `endpoint_keys` | versioned signing secrets: active / retiring / retired |
| `tenants`, `workers`, `attempts` | weight; membership heartbeats; an audit row per HTTP attempt |

## 9. Failure modes in detail

| Failure | What happens | Why nothing is lost or reordered |
|---|---|---|
| Partner 5xx, timeout or connection error | Head retried with exponential backoff and full jitter; the lane waits | Only that lane waits; head stays until a 2xx; parked after 8 attempts |
| Partner 4xx other than 408/429 | Retried like a failure, but not counted by the breaker (one bad payload is not an outage) | Parked after 8 attempts, so a poison event cannot block its key forever |
| Partner 429 + Retry-After | Endpoint paused until the time given; not counted as a failure or an attempt | The pause is saved to the DB, so a new owner respects it too |
| Partner flapping | 5 failures in 10 s opens the breaker for 30 s, then one probe (the oldest waiting head); success closes it | No attempts are used while open; the probe is a real lane head, so order holds |
| Partner slow (10 s) | Requests take 10 s; HTTP timeout is 15 s; at most `max_in_flight` lanes per endpoint | Slow endpoints can't take all the slots; other tenants keep getting theirs |
| Worker SIGTERM mid-delivery | Drain, ack the delivered ones, release leases, exit | Timeouts nest: 10 s partner < 15 s HTTP < 20 s drain < 30 s Docker grace |
| Worker kill -9 | Leases expire after 10 s; a peer takes over | Unacked heads are resent with the same ID |
| Worker frozen past its lease | Its acks fail the epoch check; it stops sending at its local deadline | Residual risk in section 4 |
| Postgres restart | API returns 503 and producers retry with the same idempotency keys; acks are retried for up to the lease TTL; workers that can't renew stop sending at their local deadline; everything resumes from committed state | Nothing is acked unless committed; results after an expiry are rejected and redelivered |
| API restart (deploy) | One replica in the demo stack, so producers see connection errors for a few seconds and retry | Idempotency keys make the retry safe; nothing was acknowledged that wasn't committed |
| Producer retries the API | Same idempotency key returns the same event and delivery IDs | No new IDs, so no new duplicates |

**When duplicates happen.** Only when a worker crashes or is force-stopped mid-request; when a
request times out or the connection drops after the partner received it; or when a worker loses
its lease between sending and acking. In each case the duplicate is the lane's latest
unacknowledged event and carries the same `X-Delivery-Id`, `X-Event-Id` and `X-Sequence`.

## 10. Configuration defaults

All are environment variables read by `internal/config`; the demo stack overrides the retry
timings in `docker-compose.yml`.

| Setting | Default | Demo stack |
|---|---|---|
| `LEASE_TTL` / `LEASE_RENEW_EVERY` / `LEASE_MARGIN` | 10 s / 2 s / 2 s | same |
| `POLL_EVERY` (ready-lane poll) | 100 ms | same |
| `MAX_IN_FLIGHT` (dispatch slots per worker) | 256 | same |
| `HTTP_TIMEOUT` / `DRAIN_TIMEOUT` | 15 s / 20 s | same |
| `RETRY_BASE` / `RETRY_CAP` | 1 s / 5 min | 250 ms / 30 s |
| `MAX_ATTEMPTS` (before the DLQ) | 8 | 8 |
| `BREAKER_WINDOW` / `BREAKER_COOLDOWN` | 10 s / 30 s | same |
| `DEFAULT_PAUSE` / `MAX_PAUSE` (429 handling) | 5 s / 1 h | same |
| `ALLOW_PRIVATE_TARGETS` | false | true (mock partners are on the Compose network) |

## 11. Left out on purpose

| Left out | Risk that remains |
|---|---|
| Exactly-once delivery | Impossible over plain HTTP; partners must deduplicate on delivery ID |
| Postgres HA and failover | A lost primary stops ingest and delivery until it's back; synchronous replication is the fix |
| Global fairness for tenants with fewer endpoints than workers | Such a tenant gets its weighted share only on the worker(s) that own its endpoints; fix is a shared per-tenant virtual clock |
| Secrets encrypted with a KMS | Signing secrets sit in Postgres in plain form |
| Standard Webhooks headers | Partners on that library need an adapter; planned as an opt-in header set per endpoint |
| Adaptive rate limits from 429s | We wait out Retry-After but don't lower our own rate |
| Table partitioning and retention | Delivered rows grow until a cleanup job exists |
| Endpoint auto-disable after long outages | A dead endpoint keeps parking lanes and filling its DLQ |
| Key-aware circuit breaker | One poison key can open the breaker for its endpoint (section 5) |
| More than one API replica in the demo | The API is stateless and scales out behind a load balancer; the demo runs one, so its restart is a few seconds of producer retries |
| Kubernetes manifests | Rolling deploy is demonstrated with Compose and a script |

## 12. How it is checked

The harness (`harness/`, a separate Go module that never imports service code) plays producer
and partner. The producer records every `202` in a ledger; the mock partner records every request
it receives. The checker then proves, from the partner's side only:

- **no loss:** every (event, endpoint) in the ledger was answered 2xx, or its lane is in the DLQ
  from that sequence on;
- **order:** no request for seq *s* arrived before seq *s−1* had been answered 2xx (stronger
  than "first receipts in order": it also catches a resend overtaking a newer event);
- **duplicates** carry the original delivery ID, and **every signature verifies**.

The checker has its own tests that feed it planted violations, so a pass means something. CI runs
the unit, race and integration tests, govulncheck, a CVE scan of the image, and the harness
(including a rolling deploy and a `kill -9`); the deploy job needs all of them. Results of the
latest full run and the CI runs are in [evidence/](evidence/README.md).
