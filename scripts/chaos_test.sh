#!/usr/bin/env bash
set -euo pipefail

# ChronoQueue deterministic chaos test:
#   1. Reset PostgreSQL tables and start 6 independent worker OS processes
#      (concurrency=16, lease TTL=3s, heartbeat=1s, reaper=2s).
#   2. Enqueue 5,000 jobs simulating 20ms-120ms of work via HTTP /jobs/batch.
#   3. Every 1.5s while jobs drain, randomly SIGKILL (kill -9) a worker, wait 1s,
#      and spawn a replacement worker process.
#   4. Wait until all 5,000 jobs reach a terminal state and print a summary report.
#   5. Assert all 4 SQL invariants and exit non-zero if any invariant fails.

DATABASE_URL="${DATABASE_URL:-postgres://chronoqueue:chronoqueue@localhost:5432/chronoqueue?sslmode=disable}"
API_URL="${API_URL:-http://localhost:8080}"
WORKER_BIN="${WORKER_BIN:-./build/bin/worker}"

TOTAL_JOBS="${TOTAL_JOBS:-5000}"
NUM_WORKERS="${NUM_WORKERS:-6}"
CONCURRENCY="${CONCURRENCY:-16}"
LEASE_DURATION="${LEASE_DURATION:-3s}"
HEARTBEAT_INTERVAL="${HEARTBEAT_INTERVAL:-1s}"
REAP_INTERVAL="${REAP_INTERVAL:-2s}"
REAPER_BASE_BACKOFF="${REAPER_BASE_BACKOFF:-200ms}"
REAPER_MAX_JITTER="${REAPER_MAX_JITTER:-200ms}"
JOB_MIN_MS="${JOB_MIN_MS:-20}"
JOB_MAX_MS="${JOB_MAX_MS:-120}"
JOB_MAX_ATTEMPTS="${JOB_MAX_ATTEMPTS:-10}"
BATCH_SIZE="${BATCH_SIZE:-500}"
CHAOS_INTERVAL="${CHAOS_INTERVAL:-1.5}"
RESPAWN_DELAY="${RESPAWN_DELAY:-1}"
MAX_WAIT_SECONDS="${MAX_WAIT_SECONDS:-180}"
WORKER_DB_MAX_CONNS="${WORKER_DB_MAX_CONNS:-18}"

LOG_DIR="$(mktemp -d "${TMPDIR:-/tmp}/chronoqueue-chaos.XXXXXX")"
WORKER_PIDS=()
NEXT_WORKER_NUM=1
KILL_COUNT=0
PASSED=0

sql_query() {
  psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -tAq -c "$1" | tr -d '[:space:]'
}

cleanup() {
  local exit_code=$?
  for pid in "${WORKER_PIDS[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  sleep 0.5
  for pid in "${WORKER_PIDS[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null || true
    fi
  done
  if [[ "$PASSED" -eq 1 ]]; then
    rm -rf "$LOG_DIR"
  else
    echo "Worker logs preserved at: $LOG_DIR" >&2
  fi
  exit "$exit_code"
}
trap cleanup EXIT INT TERM

spawn_worker() {
  local wid="chaos-worker-${NEXT_WORKER_NUM}"
  NEXT_WORKER_NUM=$((NEXT_WORKER_NUM + 1))

  "$WORKER_BIN" \
    --db-url "$DATABASE_URL" \
    --worker-id "$wid" \
    --concurrency "$CONCURRENCY" \
    --lease-duration "$LEASE_DURATION" \
    --heartbeat-interval "$HEARTBEAT_INTERVAL" \
    --reap-interval "$REAP_INTERVAL" \
    --reap-base-backoff "$REAPER_BASE_BACKOFF" \
    --reap-jitter "$REAPER_MAX_JITTER" \
    --db-max-conns "$WORKER_DB_MAX_CONNS" \
    --enable-reaper=true \
    >"${LOG_DIR}/${wid}.log" 2>&1 &

  local pid=$!
  WORKER_PIDS+=("$pid")
  echo "  [+] Spawned ${wid} (PID ${pid})"
}

stop_all_workers() {
  for pid in "${WORKER_PIDS[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  local waited=0
  while [[ "$waited" -lt 10 ]]; do
    local alive=0
    for pid in "${WORKER_PIDS[@]:-}"; do
      if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
        alive=$((alive + 1))
      fi
    done
    if [[ "$alive" -eq 0 ]]; then
      break
    fi
    sleep 0.5
    waited=$((waited + 1))
  done
  for pid in "${WORKER_PIDS[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null || true
    fi
  done
  WORKER_PIDS=()
}

generate_batch_json() {
  local count=$1
  local offset=$2
  awk -v n="$count" -v off="$offset" -v min_ms="$JOB_MIN_MS" -v max_ms="$JOB_MAX_MS" -v max_att="$JOB_MAX_ATTEMPTS" '
    BEGIN {
      printf "{\"jobs\":["
      for (i = 0; i < n; i++) {
        if (i > 0) printf ","
        printf "{\"idempotency_key\":\"chaos-%d\",\"job_type\":\"simulate_work\",\"max_attempts\":%d,\"payload\":{\"min_ms\":%d,\"max_ms\":%d}}", off + i, max_att, min_ms, max_ms
      }
      printf "]}"
    }
  '
}

echo "================================================================"
echo "ChronoQueue Chaos Test"
echo "================================================================"
echo "  API URL:        ${API_URL}"
echo "  Worker Binary:  ${WORKER_BIN}"
echo "  Total Jobs:     ${TOTAL_JOBS} (${JOB_MIN_MS}ms-${JOB_MAX_MS}ms work)"
echo "  Workers:        ${NUM_WORKERS} OS processes x concurrency ${CONCURRENCY}"
echo "  Lease / HB:     ${LEASE_DURATION} / ${HEARTBEAT_INTERVAL} (reaper ${REAP_INTERVAL})"
echo "  Kill Schedule:  SIGKILL every ${CHAOS_INTERVAL}s, respawn after ${RESPAWN_DELAY}s"
echo "----------------------------------------------------------------"

# Preflight checks.
for cmd in curl psql awk; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: required command '${cmd}' not found in PATH" >&2
    exit 1
  fi
done

if [[ ! -x "$WORKER_BIN" ]]; then
  echo "ERROR: worker binary not found at '${WORKER_BIN}'. Run 'make build' or use 'make chaos' via Docker." >&2
  exit 1
fi

# Wait for API readiness (which also confirms migrations ran).
echo "[0/5] Waiting for API readiness at ${API_URL}/readyz..."
READY=0
for _ in $(seq 1 30); do
  if curl -sf "${API_URL}/readyz" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 1
done
if [[ "$READY" -ne 1 ]]; then
  echo "ERROR: API did not become ready within 30s at ${API_URL}/readyz" >&2
  exit 1
fi

# Step 1: Reset schema tables and start 6 independent worker processes.
echo "[1/5] Resetting PostgreSQL queue tables and starting ${NUM_WORKERS} worker processes..."
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -c "TRUNCATE TABLE job_executions, jobs;" >/dev/null
for _ in $(seq 1 "$NUM_WORKERS"); do
  spawn_worker
done

# Step 2: Enqueue 5,000 jobs via HTTP batch API.
START_TS=$(date +%s)
echo "[2/5] Enqueueing ${TOTAL_JOBS} jobs via ${API_URL}/jobs/batch..."
sent=0
while [[ "$sent" -lt "$TOTAL_JOBS" ]]; do
  remaining=$((TOTAL_JOBS - sent))
  chunk="$BATCH_SIZE"
  if [[ "$chunk" -gt "$remaining" ]]; then
    chunk="$remaining"
  fi
  payload_file="${LOG_DIR}/batch.json"
  generate_batch_json "$chunk" "$sent" >"$payload_file"
  http_code=$(curl -sS -o "${LOG_DIR}/batch_resp.json" -w "%{http_code}" \
    -X POST "${API_URL}/jobs/batch" \
    -H "Content-Type: application/json" \
    --data-binary "@${payload_file}")
  if [[ "$http_code" -ne 201 && "$http_code" -ne 200 ]]; then
    echo "ERROR: batch enqueue failed with HTTP ${http_code}: $(cat "${LOG_DIR}/batch_resp.json")" >&2
    exit 1
  fi
  sent=$((sent + chunk))
done
echo "  [+] Enqueued ${sent} jobs successfully."

# Step 3: Chaos loop — randomly SIGKILL a worker every 1.5s, wait 1s, respawn.
echo "[3/5] Running chaos loop (random SIGKILL every ${CHAOS_INTERVAL}s)..."
DEADLINE=$((START_TS + MAX_WAIT_SECONDS))

while true; do
  NOW=$(date +%s)
  if [[ "$NOW" -ge "$DEADLINE" ]]; then
    echo "ERROR: timed out after ${MAX_WAIT_SECONDS}s waiting for jobs to drain" >&2
    break
  fi

  PENDING=$(sql_query "SELECT COUNT(*) FROM jobs WHERE status = 'pending';")
  RUNNING=$(sql_query "SELECT COUNT(*) FROM jobs WHERE status = 'running';")
  COMPLETED=$(sql_query "SELECT COUNT(*) FROM jobs WHERE status = 'completed';")
  IN_FLIGHT=$((PENDING + RUNNING))

  if [[ "$IN_FLIGHT" -eq 0 && "$KILL_COUNT" -gt 0 ]]; then
    echo "  [+] Queue drained (completed=${COMPLETED}, kills=${KILL_COUNT})."
    break
  fi

  sleep "$CHAOS_INTERVAL"

  # Re-check whether jobs are still draining before killing (unless we haven't killed once yet).
  PENDING=$(sql_query "SELECT COUNT(*) FROM jobs WHERE status = 'pending';")
  RUNNING=$(sql_query "SELECT COUNT(*) FROM jobs WHERE status = 'running';")
  COMPLETED=$(sql_query "SELECT COUNT(*) FROM jobs WHERE status = 'completed';")
  DEAD_LETTER=$(sql_query "SELECT COUNT(*) FROM jobs WHERE status = 'dead_letter';")
  IN_FLIGHT=$((PENDING + RUNNING))

  if [[ "$IN_FLIGHT" -eq 0 && "$KILL_COUNT" -gt 0 ]]; then
    echo "  [+] Queue drained (completed=${COMPLETED}, dead_letter=${DEAD_LETTER}, kills=${KILL_COUNT})."
    break
  fi

  # Collect currently alive worker indices.
  ALIVE_IDXS=()
  for i in "${!WORKER_PIDS[@]}"; do
    pid="${WORKER_PIDS[$i]}"
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      ALIVE_IDXS+=("$i")
    fi
  done

  if [[ "${#ALIVE_IDXS[@]}" -gt 0 ]]; then
    pick=$((RANDOM % ${#ALIVE_IDXS[@]}))
    victim_idx="${ALIVE_IDXS[$pick]}"
    victim_pid="${WORKER_PIDS[$victim_idx]}"
    KILL_COUNT=$((KILL_COUNT + 1))
    echo "  [!] CHAOS #${KILL_COUNT}: SIGKILL -> PID ${victim_pid} (completed=${COMPLETED}, running=${RUNNING}, pending=${PENDING})"
    kill -9 "$victim_pid" 2>/dev/null || true
    wait "$victim_pid" 2>/dev/null || true
    unset 'WORKER_PIDS[victim_idx]'
    WORKER_PIDS=("${WORKER_PIDS[@]}")

    sleep "$RESPAWN_DELAY"
    spawn_worker
  else
    spawn_worker
  fi
done

# Step 4: Drain confirmation and summary report.
echo "[4/5] Stopping remaining worker processes and collecting summary..."
stop_all_workers
END_TS=$(date +%s)
ELAPSED=$((END_TS - START_TS))

COMPLETED_COUNT=$(sql_query "SELECT COUNT(*) FROM jobs WHERE status = 'completed';")
EXECUTIONS_COUNT=$(sql_query "SELECT COUNT(*) FROM job_executions;")
NON_COMPLETED_COUNT=$(sql_query "SELECT COUNT(*) FROM jobs WHERE status != 'completed';")
RETRIED_COUNT=$(sql_query "SELECT COUNT(*) FROM jobs WHERE attempt_number > 1;")
MAX_ATTEMPT_SEEN=$(sql_query "SELECT COALESCE(MAX(attempt_number), 0) FROM jobs;")
DEAD_LETTER_COUNT=$(sql_query "SELECT COUNT(*) FROM jobs WHERE status = 'dead_letter';")

echo "----------------------------------------------------------------"
echo "Chaos Summary Report"
echo "----------------------------------------------------------------"
echo "  Elapsed Time:        ${ELAPSED}s"
echo "  SIGKILL Injections:  ${KILL_COUNT}"
echo "  Completed Jobs:      ${COMPLETED_COUNT}"
echo "  Execution Ledger:    ${EXECUTIONS_COUNT}"
echo "  Non-Completed Jobs:  ${NON_COMPLETED_COUNT}"
echo "  Dead-Letter Jobs:    ${DEAD_LETTER_COUNT}"
echo "  Retried Jobs (>1):   ${RETRIED_COUNT}"
echo "  Max Attempt Seen:    ${MAX_ATTEMPT_SEEN}"
echo "----------------------------------------------------------------"

# Step 5: Automated SQL invariant assertions.
echo "[5/5] Verifying SQL invariants..."
FAILURES=0

assert_eq() {
  local label=$1
  local query=$2
  local expected=$3
  local actual
  actual=$(sql_query "$query")
  if [[ "$actual" == "$expected" ]]; then
    printf "  [PASS] %s (actual=%s, expected=%s)\n" "$label" "$actual" "$expected"
  else
    printf "  [FAIL] %s (actual=%s, expected=%s)\n" "$label" "$actual" "$expected"
    FAILURES=$((FAILURES + 1))
  fi
}

assert_gt() {
  local label=$1
  local query=$2
  local threshold=$3
  local actual
  actual=$(sql_query "$query")
  if [[ "$actual" -gt "$threshold" ]]; then
    printf "  [PASS] %s (actual=%s, expected>%s)\n" "$label" "$actual" "$threshold"
  else
    printf "  [FAIL] %s (actual=%s, expected>%s)\n" "$label" "$actual" "$threshold"
    FAILURES=$((FAILURES + 1))
  fi
}

assert_eq "Completed jobs == ${TOTAL_JOBS}" \
  "SELECT COUNT(*) FROM jobs WHERE status = 'completed';" \
  "$TOTAL_JOBS"

assert_eq "job_executions ledger == ${TOTAL_JOBS}" \
  "SELECT COUNT(*) FROM job_executions;" \
  "$TOTAL_JOBS"

assert_eq "Non-completed jobs == 0" \
  "SELECT COUNT(*) FROM jobs WHERE status != 'completed';" \
  "0"

assert_gt "Jobs with attempt_number > 1 (lease recovery proven)" \
  "SELECT COUNT(*) FROM jobs WHERE attempt_number > 1;" \
  "0"

echo "================================================================"
if [[ "$FAILURES" -ne 0 ]]; then
  echo "RESULT: FAIL (${FAILURES} invariant(s) failed)"
  exit 1
fi

PASSED=1
echo "RESULT: PASS (all 4 SQL invariants verified)"
