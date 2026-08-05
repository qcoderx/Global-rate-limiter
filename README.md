# Global Rate Limiter as a Service

A high-availability service that enforces **one shared quota per client across an entire
cluster**, so ten instances of a microservice can no longer each assume they own the whole
third-party budget.

![Architecture](docs/architecture.jpg)

---

## Quick start

```bash
docker compose up --build
```

That single command brings up Postgres (schema + demo clients auto-loaded), Redis, **three
identical API instances**, and an nginx load balancer in front of them.

Then open the dashboard:

> **http://localhost:8080**

If port 8080 is already taken on your machine:

```bash
GATEWAY_PORT=8090 docker compose up --build      # dashboard on :8090
```

Two demo clients are seeded, matching the example in the brief:

| Client     | API key        | Overall limit | Per-resource overrides                                              |
|------------|----------------|---------------|---------------------------------------------------------------------|
| `client-a` | `key-client-a` | 100 req/min   | `stripe-payments`: 30 req/min                                        |
| `client-b` | `key-client-b` | 5000 req/min  | `openai-gpt`: 60 req/min · `dhl-logistics`: 1000 req/min             |

---

## How it works

The service is a **decision API**, not a proxy. A calling microservice asks permission
before each outbound third-party call:

```bash
curl -i -X POST http://localhost:8080/v1/check \
  -H 'X-API-Key: key-client-a' \
  -H 'Content-Type: application/json' \
  -d '{"resource":"stripe-payments","cost":1}'
```

`200` means go ahead; `429` means hold off, with `Retry-After` telling the caller how long.
Staying out of the data path keeps the limiter fast and means an outage here can never
corrupt or delay the actual business traffic.

### The three properties that drive the design

**1. Accuracy across the cluster.** Every instance talks to one Redis, and the entire
decision — read the counters, compare to the limit, increment — happens inside a single Lua
script (`internal/limiter/script.lua`). Redis executes scripts single-threaded, so that
sequence cannot interleave with another instance's check. A read-then-write implementation
would over-admit under concurrency; this cannot. The instances share nothing else, so any
of them can answer any request and any of them can die.

The algorithm is a **sliding window counter**: two integers per client, with the previous
window's contribution interpolated as the current one fills. A fixed window would let a
client spend its whole budget twice across the boundary; a sliding window *log* would be
exact but cost one Redis entry per request (5000 per minute for a large client). This gets
well under 1% error at O(1) memory.

**2. Speed.** Nothing on the hot path touches Postgres. Client authentication and limit
lookup both read an in-memory snapshot that a background goroutine refreshes every 10
seconds, so a check is one Redis round trip and nothing else. Measured decision latency is
**p50 340µs, p99 2.3ms** (see [Performance](#performance)).

**3. Not blocking traffic when dependencies fail.** This is the part most rate limiters get
wrong in one of two ways — either they fail closed (a Redis blip takes down every service
that depends on them) or they fail open (traffic floods through and you pay the overage
penalties this service exists to prevent).

Instead it **degrades**. A circuit breaker opens after 5 consecutive Redis failures, and
each instance falls back to a local token bucket sized at its fair share of the budget:

```
per-instance allowance = limit × 0.9 / instance_count
```

With 3 instances and a 100 req/min limit, each independently allows 30/min — so the cluster
admits at most 90/min during the outage. Traffic keeps flowing *and* the third party's quota
is still respected. The trade is that uneven load balancing may under-admit slightly while
degraded, which is the right direction to be wrong in. Every degraded decision is flagged in
the response (`X-RateLimit-Mode: local`) and counted in the dashboard, so these windows are
visible rather than silent.

The breaker also protects latency: without it, every request during an outage would wait out
its own timeout. Once open, checks skip Redis entirely and stay in the microsecond range.

**4. Logging every request without slowing anything down.** Recording an event is a
non-blocking send on a buffered channel (~150ns). Background workers batch and `COPY` them
into Postgres. If the buffer fills because Postgres is down, events are **dropped and
counted** — never blocked on. Losing analytics rows is an acceptable degradation; adding
milliseconds to every check is not. The drop counter is exposed at `/metrics` so the loss is
never silent, and the buffer is drained on shutdown so deploys don't lose billing data.

**5. Dashboard queries that can't slow down ingest.** A rollup job (leader-elected via a
Postgres advisory lock, so only one instance does the work) compacts raw events into
per-minute buckets. Every dashboard query reads those rollups, never the raw table — so a
30-day trend graph with filters scans thousands of narrow rows instead of millions of wide
ones.

---

## Dashboard

At `http://localhost:8080` — real-time usage plus historical analytics:

- **Live quota gauges** read Redis directly with a cost-0 peek, so they show true
  cluster-wide consumption right now, not the up-to-a-minute-old rollup.
- **Trend graphs** over 24h / 10 / 15 / 30 / 90 days, with auto or explicit granularity.
- **Filters**: resource, time range, bucket size, minimum average latency
  ("show me when the provider got slow"), degraded-only ("show me when we ran without Redis").
- **Metrics**: approved, rate-limited, reject rate, average and peak third-party response
  time, degraded-decision count.

Response-time data comes from callers reporting outcomes back after their upstream call:

```bash
curl -X POST http://localhost:8080/v1/report \
  -H 'X-API-Key: key-client-b' -H 'Content-Type: application/json' \
  -d '{"resource":"dhl-logistics","status":200,"latency_ms":240}'
```

The dashboard is embedded in the Go binary — no CDN, no build step, works air-gapped.

---

## Running the tests

```bash
docker compose up -d redis postgres     # test dependencies
docker compose run --rm tests           # full suite, race detector on
```

This runs `go test -race ./...`, including the Redis integration tests. Without a running
Redis those integration tests skip, so plain `go test ./...` also works on a bare machine.

### What's covered

**Race condition tests** — the core correctness claims:

| Test | What it proves |
|---|---|
| `TestRedisRaceConditionExactCount` | 200 goroutines × 10 requests against a limit of 500 admit **exactly 500**. A non-atomic check-then-increment over-admits here. |
| `TestRedisMultipleInstancesShareOneBudget` | Ten independent service instances (separate connection pools, as ten pods would have) share one budget of 300 and admit exactly 300 — the precise failure from the brief. |
| `TestServiceGlobalCountIsExactUnderConcurrency` | Requests landing on any of 5 instances still total exactly the limit. |
| `TestLocalBackendRaceCondition` | 10 000 concurrent checks against the degraded limiter admit exactly the bucket capacity — no lost or duplicated tokens. |
| `TestServiceRaceConditionMidOutage` | Redis flapping up/down every 2ms under 50 concurrent goroutines: every request still gets a decision, no deadlock, no race. |
| `TestBreakerHalfOpenAdmitsExactlyOneProbe` | 50 goroutines racing a recovering breaker produce exactly one probe. |
| `TestRecordConcurrent` | No analytics event is lost without being counted. |

**Fail-safe tests:**

| Test | What it proves |
|---|---|
| `TestServiceFailsSafeWhenBackendDown` | Zero requests blocked while Redis is down. |
| `TestServiceStillCapsTrafficWhenBackendDown` | ...but the degraded budget still holds — fail-safe is not fail-open. |
| `TestServiceSlowBackendDoesNotBlowLatencyBudget` | A *hung* Redis (alive but not answering) doesn't stall the hot path. |
| `TestServiceRecoversWhenBackendReturns` | Automatic return to global mode. |
| `TestRecordIsNonBlockingWhenBufferFull` | Analytics never applies back-pressure to the limiter. |

**Correctness / edge cases:** sliding-window boundary behaviour, token refill, retry-after
accuracy, tiny limits not being starved to zero across many instances, live config edits
under load, and SQL-injection rejection in the analytics filters.

**Load & performance:**

```bash
docker compose run --rm loadtest       # 50 workers, 30s, asserts decision p99
go test -bench=. -benchmem ./...       # microbenchmarks
```

---

## Performance

Measured on this stack — 8-CPU laptop running the load generator *and* all six containers.

Isolated Redis backend, race detector enabled:

```
check latency: p50=347µs  p95=551µs  p99=955µs
```

Through the full stack (nginx → 3 instances → Redis), by concurrency:

| Workers | Throughput | Decision p50 | Decision p99 | End-to-end p99 |
|--------:|-----------:|-------------:|-------------:|---------------:|
| 10      | 5 181 rps  | 340µs        | **2.3ms**    | 6.9ms          |
| 25      | 3 814 rps  | 666µs        | 12.4ms       | 29.6ms         |
| 50      | 4 995 rps  | 725µs        | 12.9ms       | 28.3ms         |

Two honest caveats:

- **Throughput flatlines around 5–6k rps because the host is saturated**, not because of the
  design. The load generator, nginx, three API instances, Redis and Postgres are all
  competing for the same 8 cores; Docker Desktop's userspace networking roughly halves
  throughput on its own (bypassing nginx measured 11.4k rps to a single instance). On real
  hardware with the load elsewhere, the ceiling is Redis, which handles ~100k ops/s per node.
- **The p99 tail above 10 workers is CPU contention.** Decision *p50* stays sub-millisecond
  throughout, and the isolated benchmark shows p99 under 1ms. The load test therefore asserts
  a deliberately loose `-max-check-p99=25ms` — loose enough to pass on a saturated laptop,
  tight enough that a real regression (a database call sneaking onto the hot path) fails it
  immediately.

---

## Verifying the edge cases by hand

With the stack running on `:8080` (adjust if you set `GATEWAY_PORT`).

### 1. The limit is global, not per-instance

`client-a` is limited to 30 req/min on `stripe-payments`. Fire 45 requests through the load
balancer — they round-robin across all three instances:

```bash
for i in $(seq 1 45); do
  curl -s -o /dev/null -w "%{http_code} " -X POST http://localhost:8080/v1/check \
    -H 'X-API-Key: key-client-a' -H 'Content-Type: application/json' \
    -d '{"resource":"stripe-payments"}'
done
```

**Expected: exactly 30 × `200`, then 15 × `429`.** Verified — and the `instance` field in the
response bodies confirms all three instances served traffic. If limits were per-instance
you'd see up to 90 admitted.

### 2. Redis dies — traffic keeps flowing, quota still respected

```bash
docker compose stop redis

curl -i -X POST http://localhost:8080/v1/check \
  -H 'X-API-Key: key-client-b' -H 'Content-Type: application/json' \
  -d '{"resource":"dhl-logistics"}'
```

**Expected: still `200`, with `X-RateLimit-Mode: local`.** Verified: 20/20 requests succeeded
with zero failures, all served locally. Keep going and you'll hit the degraded cap
(limit × 0.9 / 3) rather than an unlimited flood.

```bash
docker compose start redis      # within a few seconds, mode returns to "global"
```

Verified: automatic recovery, no restart needed. The dashboard header shows the breaker
state live.

### 3. An instance dies — the cluster keeps serving

```bash
docker compose stop api2
# ...requests keep succeeding; nginx fails over to api1 and api3
docker compose start api2
```

### 4. Analytics survive a Postgres outage without touching the hot path

```bash
docker compose stop postgres
# checks keep returning normally — analytics buffer, then drop and count
curl -s http://localhost:8080/metrics | grep -o '"dropped":[0-9]*'
docker compose start postgres
```

### 5. Live config changes propagate across the cluster

```bash
curl -X POST http://localhost:8080/admin/limits \
  -H 'X-Admin-Token: admin-secret' -H 'Content-Type: application/json' \
  -d '{"client_id":"client-a","resource":"stripe-payments","limit":5,"window_seconds":60}'
```

Within one refresh interval (10s) every instance enforces the new limit — no restart, no
inter-instance coordination.

### 6. Burst at a window boundary

Spend a full budget in the last second of a window, then immediately retry. A fixed-window
limiter would let you spend the whole budget again; the sliding window admits roughly
nothing until the previous window decays. Covered automatically by
`TestRedisSlidingWindowSmoothsBoundary`.

---

## API reference

| Endpoint | Auth | Purpose |
|---|---|---|
| `POST /v1/check` | `X-API-Key` | Hot path. `{resource, cost?}` → 200 / 429 |
| `POST /v1/report` | `X-API-Key` | Report upstream outcome `{resource, status, latency_ms}` |
| `GET /v1/limits` | `X-API-Key` | This client's configured limits |
| `GET /v1/usage/live` | `X-API-Key` | Current window consumption, straight from Redis |
| `GET /v1/analytics/series` | `X-API-Key` | Trend data — `days`, `bucket`, `resource`, `min_avg_latency_ms`, `only_degraded` |
| `GET /v1/analytics/summary` | `X-API-Key` | Headline totals |
| `GET /v1/analytics/resources` | `X-API-Key` | Per-resource breakdown |
| `GET|POST /admin/clients` | `X-Admin-Token` | Manage clients |
| `GET|POST /admin/limits` | `X-Admin-Token` | Manage limits |
| `GET /healthz` | — | Liveness |
| `GET /readyz` | — | Dependency health + breaker state |
| `GET /metrics` | — | Counters incl. analytics drops |

`/healthz` and `/readyz` return 200 even while Redis is down — an instance in degraded mode
is still doing its job and must not be killed by the orchestrator.

---

## Layout

```
cmd/server/          service entry point
cmd/loadgen/         load & performance test harness
internal/limiter/    hot path: Lua script, Redis backend, breaker, local fallback
internal/rules/      client/limit config with atomic in-memory snapshots
internal/analytics/  async ingest, rollup job, dashboard queries
internal/api/        HTTP handlers + embedded dashboard
migrations/          schema, auto-applied on first boot
docs/                architecture diagram (+ HTML source to regenerate it)
deploy/              nginx load balancer config
```

## Production notes

Things deliberately left as demo-grade, and what they'd need for real deployment:

- **Redis is a single node here.** Production wants Sentinel or Cluster. The code already
  uses `UniversalClient` and hash-tagged keys, so it works against a cluster unchanged.
- **Secrets are in `docker-compose.yml`.** Real deployments should inject `ADMIN_TOKEN`,
  database credentials and API keys from a secret manager.
- **API keys are compared in plain text** from the in-memory snapshot. Production should
  store hashes and use a constant-time comparison.
- **Raw events are pruned after 7 days** (`RAW_RETENTION`). Rollups are kept indefinitely;
  billing disputes older than the retention window would rely on those.
- **The rollup's leader election** uses a Postgres advisory lock, which is sufficient here
  but ties rollup availability to Postgres availability.
