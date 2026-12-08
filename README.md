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

## Develop

```bash
make test               # unit tests
make test-integration   # all tests against a throwaway Postgres in Docker
make lint
```
