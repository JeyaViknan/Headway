# Headway: design

Headway delivers order, payment and shipment events from 30 tenants to about 200 partner
endpoints. Every delivery is signed. Events for the same key reach each endpoint in order. One
tenant's backlog doesn't delay the others, and deploys don't lose events.

## 1. Assumptions

- **Order for a key means acceptance order.** Headway can only promise the order in which it
  accepted events for a key. A producer that sends two events for the same order concurrently has
  not defined an order between them, so it must wait for the `202` before sending the next one.
- **Ordering is per (endpoint, partition key).** One event fans out to several endpoints. Each
  endpoint progresses on its own, so a broken endpoint never holds back the same key at a healthy
  one.
- **Success means HTTP 2xx.** Redirects are not followed. Anything else is retried.
- **Partners deduplicate on `X-Delivery-Id`.** Delivery is at-least-once (section 5), so a partner
  must treat a repeated ID as already processed.
- **One Postgres instance.** It is durable because commit is synchronous. HA is out of scope
  (section 7).
- **Sizing:** 30 tenants, 200 endpoints, bursts of 100k events from one tenant, a few thousand
  deliveries per second in total. One Postgres comfortably handles this and keeps the design to a
  single stateful component.

## 2. The hard core

**(1) Per-key order vs parallel delivery.** The unit of order is a *lane*: one (endpoint,
partition key) pair. A lane has at most one delivery in flight, and its next event is dispatched
only after the previous one is acknowledged **and that acknowledgement is committed**. Parallelism
comes from having many lanes, so tens of thousands of orders deliver concurrently. Head-of-line
blocking stays inside the lane. When order 42's `paid` event keeps failing, only lane
(endpoint, order 42) waits; order 43 and every other key keep flowing. That is exactly the case the
spec describes.

**(2) Fair scheduling over a shared broker.** Postgres is the broker. The queues per tenant are an
index over ready lanes rather than separate physical queues, because what has to be scheduled is
lane heads, not messages. The resource that fairness divides is a worker's **dispatch slots**
(requests in flight). Each worker runs **deficit round robin** over tenants: a backlogged tenant
earns `weight` credits per round and spends one per dispatch. Tenants with nothing eligible are
skipped and their credit is reset, so the scheduler is work-conserving and no tenant can bank
credit. Within a tenant, endpoints take turns. Within an endpoint, the lane that has waited longest
goes first. Each tenant's endpoints are spread evenly across workers, so per-worker fairness adds
up to global fairness. The limit, stated openly: a tenant with fewer endpoints than there are
workers only gets its share on the workers that hold its endpoints.

**(3) Graceful shutdown and partition handover.** The partition is the **endpoint**. A worker owns
an endpoint through a lease row whose **epoch** increases on every change of owner. Every ack is
written in a transaction that first locks the lease row and checks owner and epoch, so a worker that
has lost the lease cannot ack anything. On SIGTERM a worker:
1. marks itself not ready and stops dispatching;
2. lets in-flight requests finish (drain deadline 20 s);
3. commits acks only for deliveries that got a 2xx;
4. releases each endpoint's lease as soon as that endpoint has nothing in flight;
5. exits.

A peer acquires the released endpoints within about half a second and resumes at each lane's
`head_seq`. The head only moves on a committed ack, so this is the "correct offset" and order cannot
break. After `kill -9`, leases simply expire after 10 s and the same resume happens. Whatever was in
flight is sent again, with the same delivery ID.

A frozen ("zombie") worker, for example paused or stuck in a long GC, can't ack because the epoch
check fails. It also stops *sending* on its own, because it keeps a local lease deadline measured
from when it *sent* its last successful renewal, and that deadline always ends before the expiry
stored in the database.

**Why this keeps order across deploys:** Endpoint ownership means only one process ever sends for a
lane. The lease is released only after that lane's in-flight request has finished. So no two
processes can ever have the same lane in flight at the same time.

**(4) "Why is tenant B slow right now?"** Throughput graphs show *that* B is slow, not *why*.
`GET /v1/tenants/{id}/why` reads the lanes, leases, endpoint gates and the last minute of
attempts, and names the causes, ranked by how many of B's waiting events each one holds up:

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

The answer reads like "Mainly circuit open at ep_17 (464 events): the breaker is open after
repeated failures; one probe will be sent at 14:02:30; last error: HTTP 500. Also: backlog."
A tenant with nothing queued gets "Not slow" with its p95 accept-to-delivery latency. The same
numbers are exported as metrics, and the Grafana dashboard has a "Why is $tenant slow?" row.

## 3. Components

```
 producers ──HTTP──▶ api ──one tx──▶ Postgres ◀──poll / fenced ack──┐
                      │   (event + lanes + deliveries)               │
                      └─ admin: tenants, endpoints, keys, dlq, why   │
   worker-1 ─┐  owns endpoints by lease (epoch = fencing token)      │
   worker-2 ─┴─▶ scheduler goroutine: DRR(tenants) → gate(endpoint) → lane head
                        │                 acker goroutine: group-committed, fenced acks ──┘
                 sender goroutines (HMAC, 15 s timeout, no redirects, SSRF guard)
                        ▼
          partners (harness mocks: healthy / slow 10 s / flapping 40% / 429)
 prometheus ◀── /metrics (api, workers) ──▶ grafana (per-tenant latency, why, fairness)
```

One binary, three roles: `headway api`, `headway worker`, `headway migrate`. The API is
stateless; workers hold only in-memory state that can be rebuilt from Postgres.

There's no separate message broker because the hard parts of this problem are per-key state and
timers: lane heads, retry times, parked keys, ordered replay and ownership handover. In a database
those are rows and transactions. A log like Kafka orders by partition, not by key. On top of Kafka
you would still need a database for parked keys and retry timers, plus offset watermarks so that one
slow key doesn't block its whole partition. One durable system also means no "written to the
database but not to the broker" inconsistencies.

Each worker keeps all its scheduling state in **one goroutine**: tenant credits, endpoint gates and
in-flight lanes. HTTP sends run in their own goroutines and report results back over a channel.
State is owned by one goroutine rather than shared, so it needs no locks. The scheduling logic
(DRR, token bucket, breaker, backoff) is pure code with an injectable clock, so it is unit-tested
directly.

Acks go through one **acker** goroutine that commits whatever has queued up in a single
transaction (up to 256 results): group commit, so the ack rate is not capped by one round trip
per delivery. A lane's slot is held until its ack commits, so the next event of that key is only
read after the previous result is durable.

**Signing and key rotation.** Every request carries `X-Delivery-Id`, `X-Timestamp` and
`X-Signature: v1=<hex>, v2=<hex>`, where each value is HMAC-SHA256 over
`delivery_id.timestamp.body` with one key version. During a rotation the new key is active and the
old one is *retiring*: both sign, so a partner can switch secrets whenever it likes without a
single failed verification. The old version stops signing when it is retired (explicitly, or
after its grace period). Partners should reject timestamps older than 5 minutes; the
`signing.Verify` helper does this with a constant-time compare.

## 4. Data model

| Table | Purpose |
|---|---|
| `events` | tenant, partition key, type, payload bytes, idempotency key (unique per tenant), accepted_at |
| `lanes` | (endpoint, partition key) → state `idle`/`ready`/`parked`, `head_seq`, `next_seq`, `ready_at`, attempts on the head, last error |
| `deliveries` | one row per (event, endpoint): the **delivery ID** partners see, lane, seq |
| `endpoint_leases` | owner, epoch, expires_at |
| `endpoints` | tenant, URL, subscribed event types, rate, burst, max in-flight, persisted pause and breaker state |
| `endpoint_keys` | versioned signing secrets: active / retiring / retired |
| `tenants`, `workers`, `attempts` | weight; membership heartbeats; an audit row per HTTP attempt |

**A lane is a queue described by two counters.** `next_seq` is the tail and `head_seq` is the next
event to deliver; pending = `next_seq − head_seq`. Accepting an event increments `next_seq` under
the lane's row lock, in the same transaction that inserts the delivery. So sequence numbers are
dense, and seq *k+1* can never become visible before seq *k*.

A global auto-increment ID would not work. Postgres hands out sequence values *before* commit, so
event 11 can commit before event 10, get delivered, and then event 10 appears. Lane rows are always
locked in (endpoint, key) order, so concurrent batches cannot deadlock.

"In flight" is never written to the database. It lives only in the owning worker's memory, which is
why a crashed worker leaves nothing to clean up.

## 5. Consistency model and delivery guarantee

- **Accept** is one Postgres transaction: event, lanes and deliveries together. `202` means it is
  committed and durable. A repeated idempotency key returns the original IDs, so producer retries
  never create duplicates with new IDs.
- **Guarantee:**
  - Every accepted event is delivered to every subscribed endpoint at least once, or it sits in the
    DLQ, where it can be seen and replayed.
  - For each (endpoint, key), deliveries are sent one at a time in acceptance order.
  - A duplicate can only be a resend of the lane's **latest unacknowledged** event. A partner never
    sees an older event after a newer one. The duplicate carries the same `X-Delivery-Id`,
    `X-Event-Id` and `X-Sequence`.
- **Duplicates happen only when:**
  - a worker crashes or is force-stopped mid-request;
  - a request times out or the connection drops after the partner received it;
  - a worker loses its lease between sending and acking.
- **DLQ:**
  - After N = 8 failed attempts the lane is **parked**. The head and every later event for that
    key at that endpoint are now in the DLQ, including events that arrive afterwards.
  - The DLQ is a lane state, not a second queue, so this is a single row update and nothing can slip
    past.
  - Replay un-parks the lane. It then delivers its backlog in sequence order, ahead of anything newer.

## 6. Failure modes

| Failure | What happens | Why nothing is lost or reordered |
|---|---|---|
| Partner 5xx, timeout or connection error | Head retried with exponential backoff and full jitter (base 1 s, cap 5 min; the demo stack uses 250 ms and 30 s so scenarios finish in minutes); the lane waits | Only that lane waits; head stays until a 2xx; parked after 8 attempts |
| Partner 4xx other than 408/429 | Retried like a failure, but not counted by the breaker (one bad payload is not an outage) | Parked after 8 attempts, so a poison event cannot block its key forever |
| Partner 429 + Retry-After | Endpoint paused until the time given (seconds or HTTP date, capped at 1 h); not counted as a failure or an attempt | The pause is saved to the DB, so a new owner respects it too |
| Partner flapping | 5 failures in 10 s opens the breaker for 30 s, then one probe (the oldest waiting head); success closes it | No attempts are used while open; the probe is a real lane head, so order holds |
| Partner slow (10 s) | Requests take 10 s; HTTP timeout is 15 s; at most `max_in_flight` lanes per endpoint | Slow endpoints can't take all the slots; other tenants keep getting theirs |
| Worker SIGTERM mid-delivery | Drain, ack the delivered ones, release leases, exit | Timeouts nest: 10 s partner < 15 s HTTP < 20 s drain < 30 s Docker grace |
| Worker kill -9 | Leases expire after 10 s; a peer takes over | Unacked heads are resent with the same ID |
| Worker frozen past its lease | Its acks fail the epoch check; it stops sending at its local deadline | Residual risk below |
| Postgres restart | API returns 503 and producers retry with the same idempotency keys; acks are retried for up to the lease TTL; workers that can't renew stop sending at their local deadline; everything resumes from committed state | Nothing is acked unless committed; results after an expiry are rejected and redelivered |
| API restart (deploy) | One replica in the demo stack, so producers see connection errors for a few seconds and retry | Idempotency keys make the retry safe; nothing was acknowledged that wasn't committed |
| Producer retries the API | Same idempotency key returns the same event and delivery IDs | No new IDs, so no new duplicates |

**Residual risk:** suppose a frozen worker sends a request just before its local deadline, and the
network delays that request until after the new owner's next send. That one request could arrive out
of order. The only complete fix is for the receiver to check, so every delivery carries
`X-Sequence`, which is dense per (endpoint, key). Partners can drop any `seq ≤ last seen`. The
harness reproduces the frozen worker with `docker pause` past the lease TTL (`zombie-worker`) and
checks that the woken worker sends nothing until it holds a new lease.

**Known interplay: one poison key and the breaker.** The breaker counts 5xx and timeouts across
all keys of an endpoint. A single key whose event always gets a 500 therefore opens the breaker
for the whole endpoint, and its retries take longer to reach the DLQ (each probe is one attempt).
Other keys resume as soon as the probe succeeds or the key is parked. A key-aware breaker (open
only when several distinct keys fail) is the fix; it is listed below.

## 7. Left out on purpose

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
| Key-aware circuit breaker | One poison key can open the breaker for its endpoint (section 6) |
| More than one API replica in the demo | The API is stateless and scales out behind a load balancer; the demo runs one, so its restart is a few seconds of producer retries |
| Kubernetes manifests | Rolling deploy is demonstrated with Compose and a script |

## 8. How it is checked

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
(including a rolling deploy and a `kill -9`); the deploy job needs all of them.
