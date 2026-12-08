# Scorecard: latest full run

**103 of 103 checks passed** across 15 scenarios.

| | |
|---|---|
| Command | `make verify` (every scenario, Levels 1–3 and chaos) |
| Commit | [`5662879`](https://github.com/JeyaViknan/Headway/commit/5662879a4d0c3ea0d300d0b025eb5ae07b74aaff) |
| When | 8 Dec 2026, 20:59–21:15 IST |
| Duration | 15 min 48 s (948 s), including image builds |
| Machine | Apple M2, 8 GB, macOS 27.2; Docker Desktop 28.4.0, Compose 2.39.4; Docker VM with 8 CPUs and 3.8 GiB |
| Raw data | [scorecard.json](scorecard.json) (what the harness wrote), [verify-output.txt](verify-output.txt) (its console output) |

The checker works only from what the mock partners received and what the producer was told
(`202` responses), never from Headway's own database. It is tested against planted violations
(`harness/check/check_test.go`).

## The invariants, in every scenario that sends traffic

| Invariant | Scenarios passed | Total over those scenarios |
|---|---|---|
| no loss | 12 of 12 | deliveries expected / delivered: 418,028 / 418,028 |
| per-key order | 12 of 12 | requests sent before their predecessor was delivered: 0 |
| duplicates keep their delivery id | 12 of 12 | duplicates: 24, all with their original delivery id (0 mismatched) |
| signatures verify | 12 of 12 | requests that failed the partner's HMAC check: 0 |

## Where each risk is tested

| Risk | Harness scenario (this run) | Unit and integration tests (`make test-integration`) |
|---|---|---|
| Event order per key | every scenario that sends traffic (`per-key order` check); `per-key-order`, `mixed-partners` | `TestAcceptFansOutWithDenseSeqPerLane`, `TestConcurrentAcceptsAgreeOnOrderAcrossEndpoints`, `TestTwoWorkersDeliverEverythingInOrder`, `TestFailingHeadBlocksOnlyItsOwnKey`, `TestFailingHeadHoldsOnlyItsKey` |
| Duplicates | every scenario that sends traffic (`duplicates keep their delivery id`); `postgres-restart` (producer retries with idempotency keys) | `TestAcceptIsIdempotent`, `TestDuplicateAckIsIgnored`, `TestCatchesReusedDeliveryIDAndBadSignature` |
| Worker crash | `kill-worker`; `kill -9` also runs in CI (`e2e` job) | — (a crash is tested end to end, against real processes) |
| Stale (zombie) worker | `zombie-worker` | `TestStaleOwnerCannotCommit`, `TestStolenLeaseStopsTheOldOwner` |
| DLQ and ordered replay | `dlq-replay` | `TestParkedLaneHoldsLaterArrivalsAndReplaysInOrder`, `TestExhaustedAttemptsParkTheLane`, `TestReplaySelectedLanesOnly` |
| PostgreSQL failure | `postgres-restart` | — |
| Rolling deployment | `rolling-deploy`; also runs in CI (`e2e` job) | `TestDrainHandsOverWithoutLoss` |
| Fairness and noisy neighbour | `noisy-neighbour`, `weights` | `TestDRRSharesByWeight`, `TestDRRNewTenantServedWithinOneRound`, `TestDRRPropertyNoStarvation`, `TestWeightedShareUnderContention` |
| Partner protection | `retry-after`, `circuit-breaker`, `mixed-partners` | `TestTokenBucketPropertyNeverExceedsRate`, `TestRetryAfterPausesTheEndpoint`, `TestBreakerOpensProbesAndCloses`, `TestBreakerFailedProbeReopens`, `TestBackoffIsBoundedFullJitter` |

## By scenario

Reproduce any row with `make scenario S=<name>`.

| Level | Scenario | What it validates | Actual result (quoted from the run) | Status |
|---|---|---|---|---|
| L1 | `health` | Every process serves `/healthz`, `/readyz` and `/metrics`; both workers own endpoints | **endpoints spread over workers:** 2 of 2 workers hold endpoint leases | ✅ 10/10 |
| L1 | `per-key-order` | Order 42's `paid` fails 3 times: `shipped` waits for it, order 43 is not held up | **paid retried:** order 42 paid answered 500 3 times, then 200<br>**shipped held for paid:** order 42 shipped arrived 2ms after paid was accepted<br>**other keys not blocked:** order 43 was fully delivered 991ms before order 42 paid finally succeeded | ✅ 7/7 |
| L1 | `dlq-replay` | `paid` fails 8 times: it parks with every later event for the key; replay delivers in order; retries back off with jitter | **N = 8 attempts:** order 42 paid was attempted 8 times before parking<br>**paid and shipped parked together:** DLQ holds o42 seqs [1,3): paid and everything after it<br>**later events join the DLQ:** after another event for order 42, the DLQ holds seqs [1,4)<br>**replay preserves order:** order 42 delivered after replay: paid → shipped → delivered<br>**retries back off with jitter:** gaps between attempts: 100ms, 400ms, 1s, 1.4s, 30s, 30s, 30s (first four within their full-jitter bounds 250ms, 500ms, 1s, 2s; later ones include the breaker's 30 s cool-down) | ✅ 10/10 |
| L1 | `mixed-partners` | Healthy, slow (10 s), flapping (40% 500s) and rate-limited partners at once, on two workers | **no loss:** 3020 deliveries expected, 3020 delivered, 0 held in DLQ, 0 lost<br>**per-key order:** 0 requests sent before their predecessor was delivered<br>**order lifecycle never regresses:** 0 times a partner saw an order step backwards []<br>**Retry-After honoured:** 0 requests inside Retry-After windows | ✅ 6/6 |
| L2 | `noisy-neighbour` | Tenant A floods 100,000 events; tenant B's p95 accept-to-delivery stays under 2 s | **A's backlog was real:** tenant A had 25488 undelivered events when B started and 126988 when B finished<br>**B p95 under 2 s:** tenant B: 300 deliveries, p50 99ms, p95 174ms, p99 301ms (sent over 31s while A was backlogged)<br>**no loss:** 200300 deliveries expected, 200300 delivered, 0 held in DLQ, 0 lost | ✅ 6/6 |
| L2 | `weights` | Weights 3:1 with both tenants backlogged: about three A deliveries per B delivery in any minute | **3:1 within 10%:** over 1m25s with both backlogged: A (weight 3) 64360, B (weight 1) 21453 deliveries, ratio 3.00<br>**every minute within 10%:** 3 one-minute windows (sliding by 10 s); worst deviation from 3:1 was 0.0% | ✅ 6/6 |
| L2 | `retry-after` | `429` with `Retry-After: 30`: no request to that endpoint for 30 s; the tenant's other endpoint unaffected | **no requests during Retry-After:** 0 requests to the throttled endpoint inside a 30 s Retry-After window []<br>**resumes after the pause:** next request to the throttled endpoint came 29.982s after the 429<br>**same tenant's other endpoint unaffected:** 450 deliveries to the tenant's other endpoint during the pause, p95 103ms (n=450)<br>**why names the cause:** Mainly partner rate limited at r1208152916-ra-limited (85 events): the partner answered 429; honouring Retry-After until 2026-12-08T15:36:33Z (25s from now). Also: backlog. | ✅ 8/8 |
| L2 | `circuit-breaker` | 5 failures in 10 s open the circuit for 30 s, then one probe; it closes on recovery; other endpoints unaffected | **opens at the threshold:** circuit opened 3 time(s); first at 2026-12-08T15:36:38.627206043Z<br>**silent while open, one probe:** 3 probes, 0 requests the breaker should have blocked []<br>**closes on recovery:** circuit closed 3 time(s) after successful probes (partner recovered at 15:37:53)<br>**other endpoints unaffected:** healthy endpoint of the same tenant: 800 deliveries, p95 81ms, 0 failures | ✅ 9/9 |
| L2 | `rolling-deploy` | `deploy/rollout.sh v2` replaces both workers and the API mid-traffic | **rollout completed:** deploy/rollout.sh v2 took 19s<br>**rollout happened mid-traffic:** traffic ran from before 15:38:31 to after 15:38:50<br>**no loss:** 22500 deliveries expected, 22500 delivered, 0 held in DLQ, 0 lost<br>**duplicates keep their delivery id:** 0 duplicates (same delivery id), 0 with a mismatched id<br>**new version running:** 3 of 3 processes report version v2 | ✅ 7/7 |
| L3 | `key-rotation` | Rotate the signing key under traffic: both keys sign, the partner switches secrets, the old key is retired | **both signatures during rotation:** before rotation 237 requests signed v1; during rotation 390 signed v1 and v2; after retiring v1 393 signed v2 only; 0 unexpected<br>**partner switches secrets without downtime:** while it still knew only the old secret: 240 verified, 0 failed; after switching to the new one at 15:39:36: 240 verified, 0 failed | ✅ 6/6 |
| L3 | `why-slow` | `GET /v1/tenants/{id}/why` names the cause for a rate-limited, a broken, a parked and a healthy tenant | **why: limited:** top reason "partner_rate_limited" (want "partner_rate_limited"): Mainly partner rate limited at r1208152916-why-limited-ep (55 events): the partner answered 429; honouring Retry-After until 2026-12-08T15:41:02Z (60s from now).<br>**why: broken:** top reason "circuit_open" (want "circuit_open"): Mainly circuit open at r1208152916-why-broken-ep (60 events): the circuit breaker is open after repeated failures; one probe will be sent at 2026-12-08T15:40:31Z; last error: HTTP 503.<br>**why: parked:** top reason "dlq" (want "dlq"): Mainly dlq at r1208152916-why-parked-ep (3 events): 1 keys are parked in the DLQ after exhausting retries (3 events, in order); they wait for a replay (POST /v1/dlq/replay).<br>**why: healthy tenant:** Not slow: nothing is queued; p95 accept-to-delivery over the last 5 minutes is 166 ms. | ✅ 4/4 |
| L3 | `dashboard` | Prometheus scrapes every process; the Grafana dashboard is provisioned and shows per-tenant latency | **prometheus scrapes every process:** 3 of 3 targets up<br>**per-tenant latency series:** p95 accept-to-delivery is available for 18 tenants, including r1208152916-dash-t<br>**alert rules loaded:** 6 alert rules loaded<br>**grafana dashboard provisioned:** "Headway: tenants, latency and why" with 24 panels at http://localhost:13000/d/headway (port 13000 on the host) | ✅ 5/5 |
| chaos | `kill-worker` | SIGKILL a worker mid-traffic: the survivor takes over at lease expiry; nothing lost | **survivor takes over:** 3 endpoints owned by worker-2-7a91f1 10.1s after the kill (lease 10s: takeover is bounded by lease expiry, not by a timeout of the dead process)<br>**no loss:** 18000 deliveries expected, 18000 delivered, 0 held in DLQ, 0 lost<br>**duplicates keep their delivery id:** 0 duplicates (same delivery id), 0 with a mismatched id<br>**restarted worker rejoins:** endpoints shared across 2 workers after the restart: [worker-1-0d9874 worker-2-7a91f1] | ✅ 6/6 |
| chaos | `zombie-worker` | Freeze a worker past its lease, then wake it: it is fenced and sends nothing on the stale lease | **survivor takes over from the frozen worker:** worker-2-7a91f1 owned all 3 endpoints 10.3s after the freeze<br>**zombie sends nothing on a stale lease:** 0 requests sent by the woken worker before it re-acquired a lease; its first request to them came 670ms after waking, under a new lease<br>**zombie's results are fenced:** the woken worker found 26 lease(s) taken over and dropped what it had in flight (results it read after waking were not recorded; 24 duplicates, all with their original delivery id)<br>**no loss:** 14400 deliveries expected, 14400 delivered, 0 held in DLQ, 0 lost | ✅ 7/7 |
| chaos | `postgres-restart` | Kill Postgres mid-traffic and start it again: producers retry with the same idempotency keys; delivery resumes | **API ready again:** API /readyz back 8.3s after the crash (300ms after Postgres was started again)<br>**delivery resumes:** first delivery 1.2s after the API was ready again; 32 retried producer batches<br>**no loss:** 12000 deliveries expected, 12000 delivered, 0 held in DLQ, 0 lost<br>**duplicates keep their delivery id:** 0 duplicates (same delivery id), 0 with a mismatched id | ✅ 6/6 |

## Notes on this run

- **Retry-After was measured on two clocks.** By the partner's clock (the Docker VM's wall
  clock), the next request to the throttled endpoint came 29.982 s after its 429. The pause
  Headway stored for that endpoint ends at 15:36:33.203 UTC: 30 s after the worker received the
  429, which the partner sent at 15:36:03.2026. The worker times the pause with Go's monotonic
  clock. The 18 ms difference is consistent with a wall-clock correction inside Docker Desktop's
  VM during the pause, but that was not proven. The checker allows 250 ms at each edge of the
  window for clock and scheduling jitter, and found 0 requests inside it.

## Every check

<details>
<summary>All 103 checks, in the order they ran</summary>

| Level | Scenario | Check | Status | Detail |
|---|---|---|---|---|
| L1 | health | health api/healthz | PASS | HTTP 200 |
| L1 | health | health api/readyz | PASS | HTTP 200 |
| L1 | health | metrics api | PASS | HTTP 200, 11934 bytes of Prometheus metrics |
| L1 | health | health worker-1/healthz | PASS | HTTP 200 |
| L1 | health | health worker-1/readyz | PASS | HTTP 200 |
| L1 | health | metrics worker-1 | PASS | HTTP 200, 11711 bytes of Prometheus metrics |
| L1 | health | health worker-2/healthz | PASS | HTTP 200 |
| L1 | health | health worker-2/readyz | PASS | HTTP 200 |
| L1 | health | metrics worker-2 | PASS | HTTP 200, 11606 bytes of Prometheus metrics |
| L1 | health | endpoints spread over workers | PASS | 2 of 2 workers hold endpoint leases |
| L1 | per-key-order | no loss | PASS | 4 deliveries expected, 4 delivered, 0 held in DLQ, 0 lost |
| L1 | per-key-order | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| L1 | per-key-order | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| L1 | per-key-order | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| L1 | per-key-order | paid retried | PASS | order 42 paid answered 500 3 times, then 200 |
| L1 | per-key-order | shipped held for paid | PASS | order 42 shipped arrived 2ms after paid was accepted |
| L1 | per-key-order | other keys not blocked | PASS | order 43 was fully delivered 991ms before order 42 paid finally succeeded |
| L1 | dlq-replay | paid and shipped parked together | PASS | DLQ holds o42 seqs [1,3): paid and everything after it |
| L1 | dlq-replay | N = 8 attempts | PASS | order 42 paid was attempted 8 times before parking |
| L1 | dlq-replay | shipped never sent ahead | PASS | order 42 shipped was sent 0 times while paid was failing |
| L1 | dlq-replay | retries back off with jitter | PASS | gaps between attempts: 100ms, 400ms, 1s, 1.4s, 30s, 30s, 30s (first four within their full-jitter bounds 250ms, 500ms, 1s, 2s; later ones include the breaker's 30 s cool-down) |
| L1 | dlq-replay | later events join the DLQ | PASS | after another event for order 42, the DLQ holds seqs [1,4) |
| L1 | dlq-replay | no loss | PASS | 4 deliveries expected, 4 delivered, 0 held in DLQ, 0 lost |
| L1 | dlq-replay | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| L1 | dlq-replay | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| L1 | dlq-replay | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| L1 | dlq-replay | replay preserves order | PASS | order 42 delivered after replay: paid → shipped → delivered |
| L1 | mixed-partners | no loss | PASS | 3020 deliveries expected, 3020 delivered, 0 held in DLQ, 0 lost |
| L1 | mixed-partners | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| L1 | mixed-partners | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| L1 | mixed-partners | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| L1 | mixed-partners | order lifecycle never regresses | PASS | 0 times a partner saw an order step backwards [] |
| L1 | mixed-partners | Retry-After honoured | PASS | 0 requests inside Retry-After windows |
| L2 | noisy-neighbour | A's backlog was real | PASS | tenant A had 25488 undelivered events when B started and 126988 when B finished |
| L2 | noisy-neighbour | B p95 under 2 s | PASS | tenant B: 300 deliveries, p50 99ms, p95 174ms, p99 301ms (sent over 31s while A was backlogged) |
| L2 | noisy-neighbour | no loss | PASS | 200300 deliveries expected, 200300 delivered, 0 held in DLQ, 0 lost |
| L2 | noisy-neighbour | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| L2 | noisy-neighbour | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| L2 | noisy-neighbour | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| L2 | weights | 3:1 within 10% | PASS | over 1m25s with both backlogged: A (weight 3) 64360, B (weight 1) 21453 deliveries, ratio 3.00 |
| L2 | weights | every minute within 10% | PASS | 3 one-minute windows (sliding by 10 s); worst deviation from 3:1 was 0.0% |
| L2 | weights | no loss | PASS | 144000 deliveries expected, 144000 delivered, 0 held in DLQ, 0 lost |
| L2 | weights | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| L2 | weights | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| L2 | weights | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| L2 | retry-after | why names the cause | PASS | Mainly partner rate limited at r1208152916-ra-limited (85 events): the partner answered 429; honouring Retry-After until 2026-12-08T15:36:33Z (25s from now). Also: backlog. |
| L2 | retry-after | no requests during Retry-After | PASS | 0 requests to the throttled endpoint inside a 30 s Retry-After window [] |
| L2 | retry-after | resumes after the pause | PASS | next request to the throttled endpoint came 29.982s after the 429 |
| L2 | retry-after | same tenant's other endpoint unaffected | PASS | 450 deliveries to the tenant's other endpoint during the pause, p95 103ms (n=450) |
| L2 | retry-after | no loss | PASS | 1000 deliveries expected, 1000 delivered, 0 held in DLQ, 0 lost |
| L2 | retry-after | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| L2 | retry-after | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| L2 | retry-after | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| L2 | circuit-breaker | why names the cause | PASS | Mainly circuit open at r1208152916-cb-flapping (464 events): the circuit breaker is open after repeated failures; one probe will be sent at 2026-12-08T15:37:08Z; last error: HTTP 500. |
| L2 | circuit-breaker | opens at the threshold | PASS | circuit opened 3 time(s); first at 2026-12-08T15:36:38.627206043Z |
| L2 | circuit-breaker | silent while open, one probe | PASS | 3 probes, 0 requests the breaker should have blocked [] |
| L2 | circuit-breaker | closes on recovery | PASS | circuit closed 3 time(s) after successful probes (partner recovered at 15:37:53) |
| L2 | circuit-breaker | other endpoints unaffected | PASS | healthy endpoint of the same tenant: 800 deliveries, p95 81ms, 0 failures |
| L2 | circuit-breaker | no loss | PASS | 1600 deliveries expected, 1600 delivered, 0 held in DLQ, 0 lost |
| L2 | circuit-breaker | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| L2 | circuit-breaker | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| L2 | circuit-breaker | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| L2 | rolling-deploy | rollout completed | PASS | deploy/rollout.sh v2 took 19s |
| L2 | rolling-deploy | rollout happened mid-traffic | PASS | traffic ran from before 15:38:31 to after 15:38:50 |
| L2 | rolling-deploy | no loss | PASS | 22500 deliveries expected, 22500 delivered, 0 held in DLQ, 0 lost |
| L2 | rolling-deploy | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| L2 | rolling-deploy | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| L2 | rolling-deploy | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| L2 | rolling-deploy | new version running | PASS | 3 of 3 processes report version v2 |
| L3 | key-rotation | no loss | PASS | 1200 deliveries expected, 1200 delivered, 0 held in DLQ, 0 lost |
| L3 | key-rotation | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| L3 | key-rotation | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| L3 | key-rotation | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| L3 | key-rotation | both signatures during rotation | PASS | before rotation 237 requests signed v1; during rotation 390 signed v1 and v2; after retiring v1 393 signed v2 only; 0 unexpected |
| L3 | key-rotation | partner switches secrets without downtime | PASS | while it still knew only the old secret: 240 verified, 0 failed; after switching to the new one at 15:39:36: 240 verified, 0 failed |
| L3 | why-slow | why: limited | PASS | top reason "partner_rate_limited" (want "partner_rate_limited"): Mainly partner rate limited at r1208152916-why-limited-ep (55 events): the partner answered 429; honouring Retry-After until 2026-12-08T15:41:02Z (60s from now). |
| L3 | why-slow | why: broken | PASS | top reason "circuit_open" (want "circuit_open"): Mainly circuit open at r1208152916-why-broken-ep (60 events): the circuit breaker is open after repeated failures; one probe will be sent at 2026-12-08T15:40:31Z; last error: HTTP 503. |
| L3 | why-slow | why: parked | PASS | top reason "dlq" (want "dlq"): Mainly dlq at r1208152916-why-parked-ep (3 events): 1 keys are parked in the DLQ after exhausting retries (3 events, in order); they wait for a replay (POST /v1/dlq/replay). |
| L3 | why-slow | why: healthy tenant | PASS | Not slow: nothing is queued; p95 accept-to-delivery over the last 5 minutes is 166 ms. |
| L3 | dashboard | prometheus scrapes every process | PASS | 3 of 3 targets up |
| L3 | dashboard | per-tenant latency series | PASS | p95 accept-to-delivery is available for 18 tenants, including r1208152916-dash-t |
| L3 | dashboard | alert rules loaded | PASS | 6 alert rules loaded |
| L3 | dashboard | grafana dashboard provisioned | PASS | "Headway: tenants, latency and why" with 24 panels at http://localhost:13000/d/headway (port 13000 on the host) |
| L3 | dashboard | grafana reads prometheus | PASS | Grafana's Prometheus datasource answered the latency query: success |
| chaos | kill-worker | survivor takes over | PASS | 3 endpoints owned by worker-2-7a91f1 10.1s after the kill (lease 10s: takeover is bounded by lease expiry, not by a timeout of the dead process) |
| chaos | kill-worker | no loss | PASS | 18000 deliveries expected, 18000 delivered, 0 held in DLQ, 0 lost |
| chaos | kill-worker | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| chaos | kill-worker | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| chaos | kill-worker | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| chaos | kill-worker | restarted worker rejoins | PASS | endpoints shared across 2 workers after the restart: [worker-1-0d9874 worker-2-7a91f1] |
| chaos | zombie-worker | survivor takes over from the frozen worker | PASS | worker-2-7a91f1 owned all 3 endpoints 10.3s after the freeze |
| chaos | zombie-worker | no loss | PASS | 14400 deliveries expected, 14400 delivered, 0 held in DLQ, 0 lost |
| chaos | zombie-worker | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| chaos | zombie-worker | duplicates keep their delivery id | PASS | 24 duplicates (same delivery id), 0 with a mismatched id |
| chaos | zombie-worker | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| chaos | zombie-worker | zombie sends nothing on a stale lease | PASS | 0 requests sent by the woken worker before it re-acquired a lease; its first request to them came 670ms after waking, under a new lease |
| chaos | zombie-worker | zombie's results are fenced | PASS | the woken worker found 26 lease(s) taken over and dropped what it had in flight (results it read after waking were not recorded; 24 duplicates, all with their original delivery id) |
| chaos | postgres-restart | API ready again | PASS | API /readyz back 8.3s after the crash (300ms after Postgres was started again) |
| chaos | postgres-restart | no loss | PASS | 12000 deliveries expected, 12000 delivered, 0 held in DLQ, 0 lost |
| chaos | postgres-restart | per-key order | PASS | 0 requests sent before their predecessor was delivered |
| chaos | postgres-restart | duplicates keep their delivery id | PASS | 0 duplicates (same delivery id), 0 with a mismatched id |
| chaos | postgres-restart | signatures verify | PASS | 0 requests failed the partner's HMAC check |
| chaos | postgres-restart | delivery resumes | PASS | first delivery 1.2s after the API was ready again; 32 retried producer batches |

</details>
