-- =====================================================================
-- Schema for the Global Rate Limiter.
--
-- Postgres holds *configuration* (clients, limits) and *analytics*
-- (events, rollups). It is deliberately NOT on the hot path: config is
-- cached in memory by every instance, and events are written
-- asynchronously in batches.
-- =====================================================================

-- --- Configuration ----------------------------------------------------

CREATE TABLE IF NOT EXISTS clients (
    id         TEXT PRIMARY KEY,
    name       TEXT        NOT NULL,
    api_key    TEXT        NOT NULL UNIQUE,
    active     BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per (client, third-party resource). resource = '*' is a
-- client-wide default applied when no specific rule matches.
CREATE TABLE IF NOT EXISTS rate_limits (
    client_id      TEXT    NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    resource       TEXT    NOT NULL,
    max_requests   INTEGER NOT NULL CHECK (max_requests > 0),
    window_seconds INTEGER NOT NULL CHECK (window_seconds > 0),
    PRIMARY KEY (client_id, resource)
);

-- --- Analytics --------------------------------------------------------

-- Raw append-only event log. Two event types share the table:
--   'check'   — a limiter decision (allowed / denied, global / local)
--   'outcome' — the caller reporting the third party's response,
--               which is where response-time data comes from.
-- Append-only means the async writer can use COPY and never has to
-- update a row it wrote earlier.
CREATE TABLE IF NOT EXISTS request_events (
    id          BIGSERIAL   PRIMARY KEY,
    ts          TIMESTAMPTZ NOT NULL,
    client_id   TEXT        NOT NULL,
    resource    TEXT        NOT NULL,
    event_type  TEXT        NOT NULL,
    allowed     BOOLEAN     NOT NULL,
    mode        TEXT        NOT NULL,
    status_code INTEGER     NOT NULL DEFAULT 0,
    latency_us  INTEGER     NOT NULL DEFAULT 0,
    instance    TEXT        NOT NULL DEFAULT ''
);

-- The rollup job scans by timestamp; this index keeps it cheap as the
-- table grows between retention prunes.
CREATE INDEX IF NOT EXISTS idx_request_events_ts ON request_events (ts);

-- Pre-aggregated per-minute usage. Everything the dashboard renders is
-- derived from here — see internal/analytics/rollup.go for why.
CREATE TABLE IF NOT EXISTS usage_1m (
    bucket         TIMESTAMPTZ NOT NULL,
    client_id      TEXT        NOT NULL,
    resource       TEXT        NOT NULL,
    allowed_count  BIGINT      NOT NULL DEFAULT 0,
    denied_count   BIGINT      NOT NULL DEFAULT 0,
    degraded_count BIGINT      NOT NULL DEFAULT 0,
    latency_sum_us BIGINT      NOT NULL DEFAULT 0,
    latency_count  BIGINT      NOT NULL DEFAULT 0,
    latency_max_us BIGINT      NOT NULL DEFAULT 0,
    PRIMARY KEY (bucket, client_id, resource)
);

-- Dashboard queries always filter client first, then a time range.
CREATE INDEX IF NOT EXISTS idx_usage_1m_client_bucket ON usage_1m (client_id, bucket DESC);

-- Single-row-per-job table tracking how far the rollup has consumed.
CREATE TABLE IF NOT EXISTS analytics_watermark (
    name  TEXT PRIMARY KEY,
    value TIMESTAMPTZ NOT NULL
);

INSERT INTO analytics_watermark (name, value)
VALUES ('usage_1m', now() - INTERVAL '1 hour')
ON CONFLICT (name) DO NOTHING;

-- --- Demo seed data ---------------------------------------------------
-- Matches the example in the brief: a small client and a large one.

INSERT INTO clients (id, name, api_key, active) VALUES
    ('client-a', 'Client A (small tier)', 'key-client-a', TRUE),
    ('client-b', 'Client B (enterprise)', 'key-client-b', TRUE)
ON CONFLICT (id) DO NOTHING;

INSERT INTO rate_limits (client_id, resource, max_requests, window_seconds) VALUES
    ('client-a', '*',                100,  60),   -- 100 req/min overall
    ('client-a', 'stripe-payments',   30,  60),   -- stricter for a costly API
    ('client-b', '*',               5000,  60),   -- 5000 req/min overall
    ('client-b', 'openai-gpt',        60,  60),   -- vendor quota
    ('client-b', 'dhl-logistics',   1000,  60)
ON CONFLICT (client_id, resource) DO NOTHING;
