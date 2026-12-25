# ChronoQueue (C++20)

A **crash-safe, PostgreSQL 16-backed distributed job queue and worker execution engine** implemented in modern **C++20** (`libpq` + `nlohmann/json` + `CMake` + `GoogleTest`).

ChronoQueue guarantees **at-least-once delivery with idempotent completion**, recovers automatically from abrupt worker crashes (`SIGKILL`), prevents split-brain duplicate commits via **monotonic attempt fencing**, and exposes Prometheus metrics alongside structured JSON logging.

---

## Architecture

```text
                           ┌────────────────────────────────────────────┐
   HTTP Clients            │         ChronoQueue API Server             │
  POST /jobs        ──────►│  POSIX HTTP/1.1 + Router + JSON Logger     │
  POST /jobs/batch         │  GET /jobs/{id}  /stats  /healthz /readyz  │
  GET  /metrics     ◄──────│  Prometheus 0.0.4 Metrics Registry         │
                           └──────────────────────┬─────────────────────┘
                                                  │ libpq ConnectionPool
                                                  ▼
                           ┌────────────────────────────────────────────┐
                           │              PostgreSQL 16                 │
                           │  ┌──────────────────┐ ┌──────────────────┐ │
                           │  │       jobs       │ │  job_executions  │ │
                           │  │  (state machine) │ │ (unique ledger)  │ │
                           │  │  SKIP LOCKED idx │ │  PK(job_id)      │ │
                           │  │  expired lease   │ │  fenced insert   │ │
                           │  └──────────────────┘ └──────────────────┘ │
                           └──────▲────────────────▲───────────────▲────┘
                                  │                │               │
           ┌──────────────────────┴─┐   ┌──────────┴─────────┐  ┌──┴──────────────────┐
           │   Worker Process #1    │   │  Worker Process #2 │  │  Worker Process #N  │
           │  Fixed thread pool     │   │  Heartbeat (TTL/3) │  │  Lease Reaper (2s)  │
           │  stop_token cancel     │   │  Fenced Complete() │  │  Exp backoff+jitter │
           └────────────────────────┘   └────────────────────┘  └─────────────────────┘
```

### Core Guarantees

1. **Lock-Free Concurrency (`FOR UPDATE SKIP LOCKED`)**
   Workers claim batches in a single atomic SQL CTE ordered by `(run_at, id)` using the partial index `idx_jobs_claimable ON jobs (run_at, id) WHERE status = 'pending'`.
2. **Lease-Based Crash Recovery**
   Every claimed job receives a TTL lease (`lease_expires_at`). A dedicated heartbeat thread renews the lease every `lease_duration / 3`. If renewal returns 0 rows, `std::stop_source::request_stop()` cancels the handler immediately. A background reaper loop scans every 2 seconds using `idx_jobs_expired_leases` and re-queues expired jobs with exponential backoff + jitter (or moves them to `dead_letter` once `attempt_number >= max_attempts`).
3. **Monotonic Fencing Tokens**
   Every claim increments `attempt_number`. Heartbeats, failure updates, and transactional completions all require `WHERE id = $1 AND status = 'running' AND attempt_number = $2`. On completion, `INSERT INTO job_executions` and `UPDATE jobs SET status = 'completed'` run inside one PostgreSQL transaction — if the fenced `UPDATE` affects 0 rows, the entire transaction rolls back so **no stale side effect ever commits**.
4. **Idempotent Enqueue**
   `POST /jobs` and `POST /jobs/batch` deduplicate retried client requests via `idempotency_key` (`UNIQUE` constraint with `ON CONFLICT DO NOTHING`).

---

## Repository Layout

```text
Distributed_queue/
├── CMakeLists.txt                   # C++20 build (libpq, nlohmann_json, GTest, optional TSan)
├── Dockerfile                       # Multi-stage Ubuntu 24.04 build + unit test check
├── docker-compose.yml               # PostgreSQL 16 (max_connections=250), API, worker, Prometheus, tools
├── Makefile                         # Single-command up, build, test, test-tsan, chaos, bench
├── prometheus.yml                   # Scrape config targeting api:8080/metrics
├── migrations/
│   └── 001_init_schema.sql          # jobs + job_executions ledger & partial indexes
├── scripts/
│   └── chaos_test.sh                # 5,000-job SIGKILL chaos harness + 4 SQL invariant assertions
├── src/
│   ├── util/                        # UUIDv4 generator, structured JSON logger, env/duration parsers
│   ├── db/                          # RAII libpq PgConn/PgResult/Transaction, ConnectionPool, migrations
│   ├── queue/                       # Store interface, backoff calculator, PgStore (SQL engine)
│   ├── metrics/                     # Thread-safe Prometheus text exposition registry
│   ├── worker/                      # Handler registry + multi-threaded worker pool, heartbeat, reaper
│   └── api/                         # Transport-independent Router + multi-threaded POSIX HTTP server
├── cmd/
│   ├── api/main.cpp                 # HTTP enqueue, status, /stats, /healthz, /readyz, /metrics
│   ├── worker/main.cpp              # Standalone multi-instance worker binary (graceful SIGTERM)
│   └── bench/main.cpp               # 10,000-job load generator & Markdown p50/p95/p99 reporter
└── tests/
    ├── test_backoff.cpp             # Backoff, validation, UUID, duration, array escaping tests
    ├── test_metrics.cpp             # Prometheus exposition & concurrency tests
    ├── test_api.cpp                 # HTTP router unit tests (idempotency, batch, status, metrics)
    ├── test_worker.cpp              # Pool concurrency, exception handling, heartbeat cancellation tests
    └── test_integration.cpp         # Real PostgreSQL 16 integration tests (fencing & rollback)
```

---

## Quickstart

### 1. Start the cluster (PostgreSQL 16 + API + Worker + Prometheus)

```bash
# Linux / macOS
make up

# Windows PowerShell (no make required)
.\run.ps1 up
```

Services:
- **API:** `http://localhost:8080`
- **Metrics:** `http://localhost:8080/metrics`
- **Prometheus UI:** `http://localhost:9090`

### 2. Enqueue & inspect jobs

```bash
# Single idempotent job
curl -sS -X POST http://localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{"idempotency_key":"order-42","job_type":"simulate_work","payload":{"sleep_ms":100}}'

# Batch enqueue
curl -sS -X POST http://localhost:8080/jobs/batch \
  -H "Content-Type: application/json" \
  -d '{"jobs":[{"job_type":"noop"},{"job_type":"echo","payload":{"ok":true}}]}'

# Queue stats
curl -sS http://localhost:8080/stats
```

### 3. Build & Run Tests

```bash
make build              # Release build + unit & integration test binaries
make test               # GoogleTest unit tests
make test-tsan          # Unit tests compiled with ThreadSanitizer (-fsanitize=thread)
make test-integration   # Real PostgreSQL 16 integration tests (requires DATABASE_URL)
```

### 4. Chaos Testing (5,000 Jobs + Random `SIGKILL`)

```bash
# Linux / macOS
make up && make chaos

# Windows PowerShell
.\run.ps1 up
.\run.ps1 chaos
```

`scripts/chaos_test.sh` executes the exact verification sequence:
1. Truncates `job_executions` and `jobs`, spawns **6 independent OS `worker` processes** (`concurrency=16`, `lease=3s`, `heartbeat=1s`, `reaper=2s`).
2. Enqueues **5,000 jobs** (`simulate_work`, `20ms–120ms` work) via `POST /jobs/batch`.
3. Every `1.5s` while jobs drain, randomly selects a running worker PID, sends `kill -9`, waits `1s`, and spawns a replacement worker.
4. Waits until all jobs reach terminal state and prints a summary report.
5. Asserts all 4 SQL invariants (exits non-zero on any failure):

**Verified Live Run (`.\run.ps1 chaos` — 7s elapsed, 2 `SIGKILL` injections, max attempt seen: 2):**

| SQL Invariant | Expected | Actual | Status |
| :--- | :---: | :---: | :---: |
| `SELECT COUNT(*) FROM jobs WHERE status = 'completed';` | `5000` | `5000` | **PASS** |
| `SELECT COUNT(*) FROM job_executions;` | `5000` | `5000` | **PASS** |
| `SELECT COUNT(*) FROM jobs WHERE status != 'completed';` | `0` | `0` | **PASS** |
| `SELECT COUNT(*) FROM jobs WHERE attempt_number > 1;` | `> 0` | `15` | **PASS** |

### 5. Benchmarking (10,000 Lightweight Jobs Across 4 Workers)

```bash
# Linux / macOS
make bench

# Windows PowerShell
.\run.ps1 bench
```

**Verified Live Run (`.\run.ps1 bench` — 10,000 `noop` jobs, 4 pools × concurrency 16, `synchronous_commit=on`, 294.02 ms enqueue, 2.27 s total):**

| Metric | Value |
| :--- | ---: |
| Throughput (jobs/sec) | **4400.1** |
| Enqueue-to-Start Latency p50 (ms) | 888.84 |
| Enqueue-to-Start Latency p95 (ms) | 1752.43 |
| Enqueue-to-Start Latency p99 (ms) | 1859.63 |
| Enqueue-to-Start Latency avg (ms) | 958.32 |
| Enqueue-to-Start Latency min / max (ms) | 3.13 / 1877.49 |

> **Test Suite Verification:** 11/11 GoogleTest unit tests passed in 0.10s (Release build, `-Wall -Wextra -Wpedantic`, zero warnings) and 3/3 PostgreSQL 16 integration tests (`IdempotentEnqueueAndBatchDeduplication`, `ConcurrentClaimSkipLockedNoOverlap`, `AttemptFencingRollsBackStaleSideEffect`) passed in 0.42s.

---

## API Reference

| Method | Path | Description |
| :--- | :--- | :--- |
| `POST` | `/jobs` | Enqueue a single job (`201 Created`, or `200 OK` if deduplicated by `idempotency_key`) |
| `POST` | `/jobs/batch` | Enqueue up to 10,000 jobs in a single `UNNEST` SQL statement |
| `GET` | `/jobs/{id}` | Retrieve job state machine details by UUID |
| `GET` | `/stats` | Live counts by status, `job_executions` count, retried count, oldest pending age |
| `GET` | `/healthz` | Liveness probe |
| `GET` | `/readyz` | Readiness probe (pings PostgreSQL) |
| `GET` | `/metrics` | Prometheus text exposition format (`0.0.4`) |

### Built-in Job Handlers

- `noop` — returns immediately (used by `bench`).
- `echo` — validates JSON payload and completes immediately.
- `simulate_work` — sleeps for `sleep_ms` or random `[min_ms, max_ms]`, canceling immediately on lease loss.
- `fail_always` — always fails with `reason` to exercise exponential backoff and `dead_letter`.
- `fail_until_attempt` — fails until `attempt_number >= succeed_on_attempt`.
