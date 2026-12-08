# Headway: API

Base URL in the demo stack: `http://localhost:18080`. Everything except `POST /v1/events` needs
the admin token (`Authorization: Bearer dev-admin-token` in the demo stack; set `ADMIN_TOKEN` to
change it). Producers use their tenant's API key.

## Endpoints

| Method and path | What it does |
|---|---|
| `POST /v1/events` | accept events (tenant key); `202` means committed; the same idempotency key returns the same ids |
| `GET /v1/events/{id}` | an event's deliveries, their state and every attempt |
| `PUT /v1/tenants/{id}` | create or update a tenant (`weight`; `api_key` optional, generated if absent) |
| `PUT /v1/endpoints/{id}` | create or update an endpoint (URL, event types, rate, burst, max in flight, enabled; `secret` optional on create) |
| `GET /v1/endpoints/{id}/keys` | the endpoint's signing keys: version, state (active, retiring, retired) and when a retiring key retires; secrets are not returned |
| `POST /v1/endpoints/{id}/keys/rotate` | new signing key; the old one keeps signing until retired or its grace period ends |
| `POST /v1/endpoints/{id}/keys/{version}/retire` | stop signing with an old key |
| `GET /v1/dlq?tenant=&endpoint=` | parked keys, oldest first, with the last error |
| `POST /v1/dlq/replay` | un-park keys; their events are delivered in order, ahead of anything newer |
| `GET /v1/tenants/{id}/why` | why this tenant is slow right now: causes ranked by events held up, with evidence |

Every process also serves `/healthz`, `/readyz` and `/metrics` (Prometheus).

## Examples

```bash
API=http://localhost:18080 ADMIN='Authorization: Bearer dev-admin-token'

# A tenant (weight 2) and one endpoint. Without "api_key" the response contains a generated key.
curl -s -X PUT $API/v1/tenants/acme -H "$ADMIN" -d '{"name":"Acme","weight":2}'
curl -s -X PUT $API/v1/endpoints/acme-erp -H "$ADMIN" \
  -d '{"tenant_id":"acme","url":"https://erp.example.com/hooks","event_types":["order.*"],"rate_per_sec":50,"max_in_flight":8}'

# Send events (one, or up to 1,000 as {"events":[...]}).
curl -s -X POST $API/v1/events -H "Authorization: Bearer <tenant api key>" \
  -d '{"partition_key":"order-42","type":"order.paid","idempotency_key":"o42-paid","payload":{"total":1999}}'
```

The README's [quick start](../README.md#5-minute-quick-start) has a complete walkthrough that
delivers to the mock partner and shows what it received.

## What a partner receives

Each delivery is a `POST` with the event as JSON and these headers:

| Header | Meaning |
|---|---|
| `X-Delivery-Id` | stable across retries; deduplicate on it |
| `X-Event-Id`, `X-Event-Type`, `X-Tenant-Id`, `X-Partition-Key` | what the event is |
| `X-Sequence` | dense per (endpoint, key); a partner can drop `seq ≤ last seen` |
| `X-Attempt` | 1 for the first try |
| `X-Timestamp` | Unix seconds; partners should reject stale ones (5 minutes is a sensible tolerance) |
| `X-Signature` | `v1=<hex>, v2=<hex>`: HMAC-SHA256 of `delivery_id.timestamp.body`, one value per signing key version |
| `User-Agent` | `Headway/<version> (<worker id>)` |
