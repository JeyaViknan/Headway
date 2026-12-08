# "Why is tenant B slow right now?": a real answer

`GET /v1/tenants/{id}/why` explains a tenant's delay from live state: what is queued, where, and
what is holding it. This page records one real call. The response below is what the API returned,
indented for reading and otherwise unchanged; the original bytes are in
[why-example.json](why-example.json).

Recorded on 8 Dec 2026 at 22:58 IST, on a fresh clone of commit
[`80093e9`](https://github.com/JeyaViknan/Headway/commit/80093e97c25b552ab95899cd260c852aeb30c2bd),
started with a plain `docker compose up -d --wait`, on the machine described in
[README.md](README.md).

## What was done

A tenant, Globex, has one endpoint. Its partner (the harness's mock partner) is set to accept 5
requests a minute and then answer `429` with `Retry-After: 60`. Globex sends 40 events, each for a
different order, and 3 seconds later someone asks why Globex is slow.

```bash
docker compose --profile harness up -d --wait partner
API=http://localhost:18080 ADMIN='Authorization: Bearer dev-admin-token'
curl -s -X PUT $API/v1/tenants/globex -H "$ADMIN" -d '{"name":"Globex","weight":1,"api_key":"hw_whydemo"}'
curl -s -X PUT $API/v1/endpoints/globex-erp -H "$ADMIN" -d '{"tenant_id":"globex","url":"http://partner:9000/p/globex-erp","secret":"whsec_whydemo"}'
curl -s -X PUT http://localhost:18090/control/endpoints/globex-erp -d '{"mode":"ratelimit","limit":5,"window_ms":60000,"retry_after_s":60,"secrets":["whsec_whydemo"]}'
for i in $(seq 1 40); do
  curl -s -o /dev/null -X POST $API/v1/events -H 'Authorization: Bearer hw_whydemo' \
    -d "{\"partition_key\":\"order-$i\",\"type\":\"order.paid\",\"idempotency_key\":\"why-$i\",\"payload\":{\"n\":$i}}"
done
sleep 3
curl -s $API/v1/tenants/globex/why -H "$ADMIN"
```

## What it answered

```json
{
  "tenant": "globex",
  "weight": 1,
  "verdict": "Mainly partner rate limited at globex-erp (35 events): the partner answered 429; honouring Retry-After until 2026-12-08T17:29:13Z (57s from now).",
  "reasons": [
    {
      "code": "partner_rate_limited",
      "endpoint": "globex-erp",
      "events_affected": 35,
      "detail": "the partner answered 429; honouring Retry-After until 2026-12-08T17:29:13Z (57s from now)"
    }
  ],
  "latency_last_5m": {
    "delivered": 5,
    "p50_ms": 326.11,
    "p95_ms": 345.81739999999996,
    "p99_ms": 349.26428
  },
  "fair_share": {
    "busy_tenants": 0,
    "busy_weight_total": 0,
    "share_of_dispatch": 0
  },
  "endpoints": [
    {
      "id": "globex-erp",
      "enabled": true,
      "owner": "worker-1-e3dc1a",
      "lease_valid": true,
      "paused_until": "2026-12-08T17:29:13.079488Z",
      "circuit": "closed",
      "rate_per_sec": 100,
      "max_in_flight": 8,
      "due_lanes": 35,
      "due_events": 35,
      "backing_off_lanes": 0,
      "backing_off_events": 0,
      "parked_lanes": 0,
      "parked_events": 0,
      "oldest_due_age_seconds": 3.360185,
      "delivered_last_minute": 5,
      "failed_last_minute": 0,
      "throttled_last_minute": 1,
      "attempt_p95_ms": 2.75,
      "delivered_per_second": 0.08333333333333333
    }
  ],
  "observed_at": "2026-12-08T17:28:16.111346878Z"
}
```

## How to read it

- **The cause.** `verdict` and `reasons` name it: the partner rate-limited Headway, and Headway is
  honouring its `Retry-After` until 17:29:13 UTC. `events_affected` says 35 of Globex's events are
  waiting for that reason.
- **The evidence.** The endpoint row backs the verdict up: 5 delivered and 1 throttled in the last
  minute (the partner's limit was 5), `paused_until` set 60 s after the `429`, 35 events due on 35
  lanes. The breaker is closed and nothing is parked or backing off, so those causes are ruled out.
- **Not Headway's fault.** The endpoint has a live owner (`lease_valid: true`), the pause will end
  on its own, and `fair_share` shows no other tenant competing for this worker.

## The same endpoint, tested

The `why-slow` scenario (Level 3) plants four situations and checks that `/why` names each one.
In the latest full run it passed 4 of 4 ([scorecard](scorecard.md)):

| Planted situation | Top reason `/why` gave |
|---|---|
| Partner answers `429` with `Retry-After` | `partner_rate_limited` |
| Partner fails until the breaker opens | `circuit_open` |
| A key exhausts its retries | `dlq` |
| Nothing wrong | "Not slow: nothing is queued" |

How `/why` decides: [design-notes.md, section 7](../design-notes.md#7-why-is-tenant-b-slow).
