-- Headway schema. Design notes are in docs/DESIGN.md (section 4).

CREATE TABLE tenants (
    id           text PRIMARY KEY,
    name         text NOT NULL,
    weight       integer NOT NULL DEFAULT 1 CHECK (weight BETWEEN 1 AND 1000),
    api_key_hash bytea NOT NULL UNIQUE,              -- sha256 of the tenant's API key
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE endpoints (
    id            text PRIMARY KEY,
    tenant_id     text NOT NULL REFERENCES tenants (id),
    url           text NOT NULL,
    event_types   text[] NOT NULL DEFAULT '{*}',     -- exact types, "prefix.*" or "*"
    rate_per_sec  double precision NOT NULL DEFAULT 100 CHECK (rate_per_sec > 0),
    burst         integer NOT NULL DEFAULT 100 CHECK (burst >= 1),
    max_in_flight integer NOT NULL DEFAULT 8 CHECK (max_in_flight >= 1),
    enabled       boolean NOT NULL DEFAULT true,
    -- Written by the owning worker when they change, so a new owner honours them.
    paused_until  timestamptz,
    circuit_state text NOT NULL DEFAULT 'closed' CHECK (circuit_state IN ('closed', 'open', 'half_open')),
    circuit_until timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX endpoints_tenant ON endpoints (tenant_id);

-- Versioned signing secrets. Every non-retired key signs every delivery, which is
-- what makes rotation possible without downtime.
CREATE TABLE endpoint_keys (
    endpoint_id text NOT NULL REFERENCES endpoints (id),
    version     integer NOT NULL,
    secret      bytea NOT NULL,
    state       text NOT NULL CHECK (state IN ('active', 'retiring', 'retired')),
    created_at  timestamptz NOT NULL DEFAULT now(),
    retire_at   timestamptz,
    PRIMARY KEY (endpoint_id, version)
);

-- One row per endpoint. The epoch rises on every change of owner and is the
-- fencing token checked by every ack.
CREATE TABLE endpoint_leases (
    endpoint_id text PRIMARY KEY REFERENCES endpoints (id),
    owner       text,
    epoch       bigint NOT NULL DEFAULT 0,
    expires_at  timestamptz NOT NULL DEFAULT '-infinity'
);
CREATE INDEX endpoint_leases_owner ON endpoint_leases (owner);

CREATE TABLE workers (
    id           text PRIMARY KEY,
    name         text NOT NULL,
    version      text NOT NULL,
    started_at   timestamptz NOT NULL DEFAULT now(),
    heartbeat_at timestamptz NOT NULL DEFAULT now(),
    draining     boolean NOT NULL DEFAULT false
);

CREATE TABLE events (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id       text NOT NULL REFERENCES tenants (id),
    partition_key   text NOT NULL,
    type            text NOT NULL,
    payload         bytea NOT NULL,
    idempotency_key text NOT NULL,
    accepted_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, idempotency_key)
);

-- A lane is the unit of order: one (endpoint, partition key). It is a queue described by
-- two counters: next_seq is the tail, head_seq is the next event to deliver.
-- head_seq = next_seq means the lane is empty (idle).
CREATE TABLE lanes (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    endpoint_id   text NOT NULL REFERENCES endpoints (id),
    partition_key text NOT NULL,
    tenant_id     text NOT NULL,
    state         text NOT NULL CHECK (state IN ('idle', 'ready', 'parked')),
    head_seq      bigint NOT NULL,
    next_seq      bigint NOT NULL,
    ready_at      timestamptz NOT NULL DEFAULT now(),   -- in the future while the head backs off
    attempts      integer NOT NULL DEFAULT 0,           -- failed attempts on the current head
    last_error    text,
    parked_at     timestamptz,
    UNIQUE (endpoint_id, partition_key),
    CHECK (head_seq <= next_seq),
    CHECK ((state = 'idle') = (head_seq = next_seq))
) WITH (fillfactor = 70);   -- room for HOT updates: lanes are updated on every delivery
CREATE INDEX lanes_ready ON lanes (endpoint_id, ready_at) WHERE state = 'ready';
CREATE INDEX lanes_parked ON lanes (endpoint_id) WHERE state = 'parked';
CREATE INDEX lanes_tenant_state ON lanes (tenant_id, state);

-- One row per (event, endpoint). Its id is the delivery id partners see, fixed at accept
-- time, so every retry and every duplicate carries the same id.
CREATE TABLE deliveries (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    lane_id      bigint NOT NULL REFERENCES lanes (id),
    seq          bigint NOT NULL,
    event_id     bigint NOT NULL REFERENCES events (id),
    delivered_at timestamptz,
    UNIQUE (lane_id, seq)
);
CREATE INDEX deliveries_event ON deliveries (event_id);

-- Audit trail of every HTTP attempt, used by "why" and for debugging.
CREATE TABLE attempts (
    delivery_id bigint NOT NULL,
    attempt     integer NOT NULL,
    worker_id   text NOT NULL,
    started_at  timestamptz NOT NULL,
    duration_ms integer NOT NULL,
    status      integer,                 -- HTTP status; null on a transport error
    outcome     text NOT NULL CHECK (outcome IN ('delivered', 'failed', 'throttled')),
    error       text
);
CREATE INDEX attempts_delivery ON attempts (delivery_id);
CREATE INDEX attempts_started ON attempts (started_at);
