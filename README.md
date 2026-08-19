<div align="center">

# ⚡ Scalable Order Processing Service

**A horizontally scalable order pipeline, a load-testing harness that proves how fast it is,
and the telemetry to watch it happen — live.**

[![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-async-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Docker](https://img.shields.io/badge/Docker-compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![Prometheus](https://img.shields.io/badge/Prometheus-metrics-E6522C?logo=prometheus&logoColor=white)](https://prometheus.io/)
[![Grafana](https://img.shields.io/badge/Grafana-dashboard-F46800?logo=grafana&logoColor=white)](https://grafana.com/)
[![Tests](https://img.shields.io/badge/tests-101%20passing-success)](#-tests--the-coverage-gate)
[![Coverage](https://img.shields.io/badge/coverage-96%25-brightgreen)](#-tests--the-coverage-gate)
[![Ruff](https://img.shields.io/badge/lint-ruff-D7FF64?logo=ruff&logoColor=black)](https://docs.astral.sh/ruff/)

</div>

---

## 📖 Table of contents

| | |
| --- | --- |
| [🎯 What this is](#-what-this-is) | [📊 Telemetry](#-telemetry) |
| [🏗️ Architecture](#️-architecture) | [🧪 Tests & the coverage gate](#-tests--the-coverage-gate) |
| [🚀 Quick start](#-quick-start) | [🤖 CI pipeline](#-ci-pipeline) |
| [🔌 API](#-api) | [⚙️ Configuration](#️-configuration) |
| [🔥 Load testing](#-load-testing) | [📁 Layout](#-layout) |

---

## 🎯 What this is

An order-intake backend built the way a real one is: the API does almost nothing, a queue
absorbs the burst, and a pool of workers does the slow part. That split is the whole point —
it is what lets the two halves scale on different signals.

| Tier | Stateless? | Scales on | Knob |
| --- | --- | --- | --- |
| **API** | ✅ yes | request rate | `--scale api=N` |
| **Workers** | ✅ yes | backlog depth | `--scale worker=M` |
| **Redis** | ❌ shared state | — | the queue + order store both tiers share |

Around it: a load harness that measures throughput and latency percentiles under simulated
traffic, structured JSON logging, Prometheus metrics on all four golden signals, a
provisioned Grafana dashboard, and a test suite behind a CI-enforced coverage floor.

---

## 🏗️ Architecture

```mermaid
flowchart LR
    LG["🔥 Load harness<br/><i>or real clients</i>"]
    LB["🔀 nginx<br/>:8000"]
    subgraph API_TIER["API tier — stateless producers"]
        A1["API replica 1"]
        A2["API replica 2"]
        A3["API replica N"]
    end
    Q[("🧾 Redis<br/>orders:pending")]
    subgraph WORKER_TIER["Worker tier — competing consumers"]
        W1["worker replica 1"]
        W2["worker replica M"]
    end
    P["📈 Prometheus<br/>:9090"]
    G["📊 Grafana<br/>:3000"]

    LG --> LB --> A1 & A2 & A3
    A1 & A2 & A3 -- "LPUSH" --> Q
    Q -- "BRPOP" --> W1 & W2
    A1 & A2 & A3 -. "/metrics" .-> P
    W1 & W2 -. "/metrics" .-> P
    P --> G
```

Prometheus finds replicas through Docker's DNS, so `--scale` adds scrape targets with **no
config edit**.

### The life of an order

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as API replica
    participant R as Redis queue
    participant W as Worker
    C->>A: POST /orders
    A->>A: validate + assign order_id
    A->>R: save record, LPUSH job
    A-->>C: 202 Accepted (order_id, X-Request-ID)
    Note over R,W: the API is already free for the next request
    W->>R: BRPOP (blocking, no polling)
    W->>W: process (payment, inventory, fulfilment)
    alt success
        W->>R: status = completed
    else downstream failure
        W->>R: re-enqueue (up to OPS_MAX_ATTEMPTS)
        W->>R: status = failed once retries are exhausted
    end
    C->>A: GET /orders/{id} → current status
```

```mermaid
stateDiagram-v2
    [*] --> pending: accepted + queued
    pending --> processing: worker picks it up
    processing --> completed: ✅ downstream ok
    processing --> pending: 🔁 retry (attempts < max)
    processing --> failed: ❌ retries exhausted
    completed --> [*]
    failed --> [*]
```

**Backpressure, not collapse.** Past `OPS_QUEUE_MAX_SIZE` the API stops accepting and returns
`503` with `Retry-After` instead of letting an unbounded backlog eat memory and turn every
latency number to mush.

---

## 🚀 Quick start

### Option A — local, no Docker needed

```bash
pip install -r requirements-dev.txt
uvicorn app.main:app --port 8000
```

```bash
curl -X POST localhost:8000/orders -H 'content-type: application/json' \
  -d '{"customer_id":"c-1","items":[{"sku":"SKU-1","quantity":2,"unit_price_cents":500}]}'
# → 202 {"order_id":"4ad9f0d4…","status":"pending", …}

curl localhost:8000/orders/4ad9f0d4…   # → {"status":"completed","attempts":1, …}
curl localhost:8000/metrics            # → Prometheus exposition
```

The in-memory backend means a single process runs the whole pipeline — ideal for development
and for the test suite.

### Option B — the full stack

```bash
docker compose up -d --build                          # LB + 3 API + 2 workers + Redis + Prometheus + Grafana
docker compose up -d --scale api=5 --scale worker=4   # scale either tier independently
docker compose run --rm loadgen --rps 800 --duration 60 --wait-drain 120
```

| 🔗 | Service | URL |
| --- | --- | --- |
| 🛒 | API (via load balancer) | <http://localhost:8000> |
| 📈 | Prometheus | <http://localhost:9090> |
| 📊 | Grafana (`admin` / `admin`) | <http://localhost:3000> → *Order Processing Service* |

---

## 🔌 API

| Method | Path | Response |
| --- | --- | --- |
| `POST` | `/orders` | `202` queued · `200` idempotent replay · `422` invalid · `503` + `Retry-After` when shedding load |
| `GET` | `/orders/{id}` | `pending` → `processing` → `completed` \| `failed` |
| `GET` | `/healthz` | Liveness — process only, never touches Redis |
| `GET` | `/readyz` | Readiness — pings the backend, reports `queue_depth` |
| `GET` | `/metrics` | Prometheus exposition |

<details>
<summary><b>Request / response shape</b></summary>

```jsonc
// POST /orders
{
  "customer_id": "c-1",
  "items": [{ "sku": "SKU-1", "quantity": 2, "unit_price_cents": 500 }],
  "idempotency_key": "checkout-9f2c"   // optional: replaying it returns the original order
}

// 202 Accepted
{
  "order_id": "4ad9f0d4f64e4b978ae40f2f6b325fdd",
  "customer_id": "c-1",
  "status": "pending",
  "total_cents": 1000,
  "attempts": 0,
  "error": null,
  "created_at": 1787126086.98,
  "updated_at": 1787126086.98
}
```

Unknown fields are rejected rather than silently ignored. Every response carries an
`X-Request-ID` — echoed when the caller supplies one — and that id appears on every log line
written while handling the request.

</details>

---

## 🔥 Load testing

Two arrival models, because they answer different questions:

```bash
# 👥 Closed loop — N virtual users, each sending the next request when the last returns.
#    "What does this deployment do with 50 concurrent clients?"
python -m loadtest.harness --url http://localhost:8000 --concurrency 50 --duration 30

# ⏱️ Open loop — fixed arrival rate no matter how fast the service answers, so a slowdown
#    shows up as rising latency instead of self-throttling traffic.
#    "What happens at 500 orders/second?"
python -m loadtest.harness --rps 500 --duration 60 --wait-drain 120 \
    --json results/run.json --csv results/samples.csv
```

- **Exact percentiles** — computed over every recorded sample, no reservoir sampling.
- **`--wait-drain`** — after load stops, polls `/readyz` until the queue empties and reports
  the burn-down time and peak depth: the number that says whether the worker tier is sized right.
- **`--json` / `--csv`** — machine-readable output, so runs are diffable across commits.
- **Exit code** — non-zero when the run saw errors, which is what the CI smoke test keys on.

`loadtest/locustfile.py` covers the same scenario in Locust when you want the live web UI or
distributed load generators.

### 📈 Measured results

<sub>Single process · 8 worker coroutines · in-memory backend · 25 ms ± 15 ms simulated
downstream work · Python 3.12 · Windows loopback.</sub>

| Run | Throughput | p50 | p95 | p99 | Errors | Backlog drain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 👥 Closed loop, 50 users, 20 s | **464 req/s** | 73 ms | 260 ms | 588 ms | 0 | 0.2 s |
| ⏱️ Open loop, 300 rps, 20 s | **300 req/s** *(target held)* | 11 ms | 23 ms | 42 ms | 0 | 0.2 s |

> **Reading it:** at 300 rps the service sits well inside its capacity and the tail stays
> tight. Driven by 50 always-on clients it saturates, and the queueing shows up exactly where
> it should — in p99, not in errors. Load shedding never triggered; the backlog drained in
> under a second either way.

**Resilience run** — same service with a 30% downstream failure rate injected:

| Submitted | Completed | Retried | Permanently failed | Peak queue depth |
| ---: | ---: | ---: | ---: | ---: |
| 3,088 | 3,002 | 1,199 | 86 *(≈ 0.3³ — exactly what 3 attempts predicts)* | 447 |

Nothing was lost, retries absorbed the failures, and the backlog still drained in 1.8 s.

---

## 📊 Telemetry

### Structured logging

One JSON object per line. `request_id` and `order_id` ride in ContextVars, so they attach
themselves instead of being threaded through every call signature — real output:

```json
{"ts": "2026-08-19T08:00:55.982Z", "level": "INFO", "logger": "app.worker",
 "service": "order-processing-service", "instance": "api-1", "message": "order completed",
 "order_id": "4ad9f0d4f64e4b978ae40f2f6b325fdd", "worker": 2, "attempts": 1,
 "queue_wait_ms": 4.514, "total_cents": 19578}
```

```json
{"ts": "2026-08-19T08:00:55.988Z", "level": "WARNING", "logger": "app.worker",
 "service": "order-processing-service", "instance": "api-1", "message": "order failed, requeued",
 "order_id": "aac6ceba83494b8ab7b2ca9df580ff16", "attempts": 1, "reason": "simulated downstream failure"}
```

Anything passed as `extra={...}` becomes a top-level, indexable field. uvicorn's own loggers
are rewired through the same formatter so **all** output on the stream is parseable.

### Metrics — the four golden signals

| Signal | Metrics |
| --- | --- |
| ⏱️ **Latency** | `http_request_duration_seconds` · `order_processing_duration_seconds` · `order_queue_wait_seconds` |
| 🚦 **Traffic** | `http_requests_total` · `orders_submitted_total` · `orders_processed_total` |
| ❌ **Errors** | `http_requests_total{status=~"5.."}` · `orders_processed_total{result="failed"\|"retried"}` |
| 🌡️ **Saturation** | `order_queue_depth` · `order_queue_capacity` · `worker_busy` · `worker_pool_size` · `http_requests_in_progress` |

> 🏷️ HTTP metrics are labelled by **route template** (`/orders/{order_id}`), never by concrete
> path — so cardinality stays bounded no matter how many orders flow through. There is a test
> that fails if a raw order id ever leaks into a label.

### Grafana dashboard

Provisioned automatically from `deploy/grafana/dashboards/order-processing.json` — no manual
import, no clicking:

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  intake/s │ completed/s │ error rate │  p99 latency │ queue depth │ replicas  │  ← SLO row
├──────────────────────────────────────────────────────────────────────────────┤
│  HTTP latency p50 / p90 / p99      │  queue wait vs processing time (p95)     │
├──────────────────────────────────────────────────────────────────────────────┤
│  rate by status  │  order outcomes │  per-replica request rate (LB fairness)  │
├──────────────────────────────────────────────────────────────────────────────┤
│  queue depth vs shed threshold  │ worker utilisation │ in-flight requests     │
└──────────────────────────────────────────────────────────────────────────────┘
```

Templated by job and instance, so you can watch the fleet or a single replica.

### Alerts & recording rules

`deploy/alerts.yml` ships the rules you would actually be paged on: 5xx rate above 1%, p99
above 500 ms, a backlog that is both **deep and still growing** (`deriv() > 0` — the signal
that says *add workers*), workers busy >90%, and orders exhausting their retries.

---

## 🧪 Tests & the coverage gate

```bash
pytest                    # unit + integration, coverage gate enforced
pytest tests/unit -q      # fast path
ruff check app loadtest tests && ruff format --check app loadtest tests
```

<div align="center">

**101 passing · 96% line + branch coverage · floor of 90%**

</div>

The floor lives in `pyproject.toml` (`--cov-fail-under=90`), so it fails identically on a
laptop and in CI — regressions get caught before deployment, not after.

| Layer | What it covers |
| --- | --- |
| 🔬 **Unit** | models & validation · both queue backends · worker retry/failure semantics · JSON log formatter · settings precedence · the harness's percentile maths |
| 🔗 **Integration** | full ASGI round trip (accept → queue → worker → `completed`) · idempotent replay · load shedding with `Retry-After` · readiness with a dead backend |
| 📏 **Exposition** | `/metrics` parsed with **Prometheus's own parser**, so the dashboard queries are checked against reality — not against in-process counters |
| 🌐 **Live server** | the harness drives real uvicorn over a real socket; throughput, percentile ordering and drain detection are all asserted |
| 🧾 **Redis-backed** | two backend instances standing in for two replicas: FIFO across instances, shared order store, atomic idempotency claims, two worker pools splitting one backlog |

<sub>Redis tests are skipped unless `RUN_REDIS_TESTS=1`; CI runs them against a Redis service container.</sub>

---

## 🤖 CI pipeline

```mermaid
flowchart LR
    L["🧹 lint<br/>ruff check + format"] --> T
    T["🧪 test matrix<br/>Python 3.11 + 3.12<br/>coverage ≥ 90%"] --> S
    R["🧾 redis-integration<br/>real Redis container"]
    S["🔥 smoke load test<br/>build stack → drive traffic<br/>through the LB → fail on errors"]
```

The smoke job builds the whole compose stack, runs the harness through the load balancer,
confirms Prometheus scraped every replica, and uploads the load report as an artifact — so a
**performance or telemetry** regression fails the build, not just a logic one.

---

## ⚙️ Configuration

Every setting is an environment variable prefixed `OPS_` (see `app/config.py`).

| Variable | Default | Purpose |
| --- | --- | --- |
| `OPS_BACKEND` | `memory` | `memory` (single node / tests) or `redis` (shared, multi-replica) |
| `OPS_REDIS_URL` | `redis://localhost:6379/0` | Redis connection |
| `OPS_RUN_WORKERS` | `true` | `false` for API-only replicas, so request latency stays independent of backlog |
| `OPS_WORKER_CONCURRENCY` | `4` | Worker coroutines per process |
| `OPS_QUEUE_MAX_SIZE` | `10000` | Backlog cap; past it the API sheds load with `503` |
| `OPS_MAX_ATTEMPTS` | `3` | Attempts before an order fails permanently |
| `OPS_PROCESS_TIME_MS` / `_JITTER_MS` | `25` / `15` | Simulated downstream work |
| `OPS_FAILURE_RATE` | `0.0` | Simulated failure rate, to exercise the error panels |
| `OPS_INSTANCE_ID` | *hostname* | Labels logs and metrics; under Docker/K8s this is the container name for free |

---

## 📁 Layout

```
├── app/
│   ├── main.py          FastAPI app, observability middleware, lifespan
│   ├── worker.py        worker pool: dequeue → process → retry/complete
│   ├── backends.py      MemoryBackend + RedisBackend behind one protocol
│   ├── metrics.py       Prometheus registry — the four golden signals
│   ├── logging_conf.py  JSON formatter + request/order context vars
│   ├── models.py        pydantic schemas and the order state machine
│   └── config.py        OPS_* environment settings
├── loadtest/
│   ├── harness.py       closed/open loop, exact percentiles, drain timing
│   └── locustfile.py    interactive / distributed alternative
├── tests/               unit/ + integration/ (101 tests, 96% coverage)
├── deploy/              nginx · prometheus · alerts · grafana provisioning + dashboard
├── docker-compose.yml   LB + API xN + worker xM + Redis + Prometheus + Grafana
├── Dockerfile           slim runtime image (non-root) + test stage
└── .github/workflows/   lint · test matrix · redis integration · smoke load test
```

---

<div align="center">
<sub>Built with FastAPI, Redis, Prometheus and Grafana.</sub>
</div>
