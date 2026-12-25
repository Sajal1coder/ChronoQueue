#include "queue/pg_store.hpp"

#include <algorithm>

namespace chronoqueue::queue {

namespace {

constexpr const char* kJobColumns = R"SQL(
    id, idempotency_key, job_type, payload::text, status,
    attempt_number, max_attempts, run_at::text, lease_expires_at::text,
    worker_id, last_error, created_at::text, started_at::text, completed_at::text, updated_at::text
)SQL";

}  // namespace

Job PgStore::scan_job(const db::PgResult& res, int row, bool has_lag_col) {
    Job j;
    j.id = res.get_string(row, 0);
    j.idempotency_key = res.get_opt_string(row, 1);
    j.job_type = res.get_string(row, 2);
    const std::string payload_str = res.get_string(row, 3);
    j.payload = payload_str.empty() ? nlohmann::json::object() : nlohmann::json::parse(payload_str);
    j.status = status_from_string(res.get_string(row, 4));
    j.attempt_number = res.get_int(row, 5);
    j.max_attempts = res.get_int(row, 6);
    j.run_at = res.get_string(row, 7);
    j.lease_expires_at = res.get_opt_string(row, 8);
    j.worker_id = res.get_opt_string(row, 9);
    j.last_error = res.get_opt_string(row, 10);
    j.created_at = res.get_string(row, 11);
    j.started_at = res.get_opt_string(row, 12);
    j.completed_at = res.get_opt_string(row, 13);
    j.updated_at = res.get_string(row, 14);
    if (has_lag_col && !res.is_null(row, 15)) {
        j.enqueue_to_start_ms = std::max(0.0, res.get_double(row, 15));
    }
    return j;
}

EnqueueResult PgStore::enqueue(const EnqueueRequest& raw) {
    const EnqueueRequest req = normalize_and_validate(raw);

    std::optional<std::string> idem_key;
    if (!req.idempotency_key.empty()) {
        idem_key = req.idempotency_key;
    }

    const std::string insert_sql = std::string(R"SQL(
        INSERT INTO jobs (
            id, idempotency_key, job_type, payload, status,
            attempt_number, max_attempts, run_at, created_at, updated_at
        )
        VALUES ($1::uuid, $2, $3, $4::jsonb, 'pending', 0, $5::int4, COALESCE($6::timestamptz, NOW()), NOW(), NOW())
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING )SQL") + kJobColumns;

    auto conn = pool_.acquire();
    auto res = conn->exec_params(insert_sql, {
        req.id,
        idem_key,
        req.job_type,
        req.payload.dump(),
        std::to_string(req.max_attempts),
        req.run_at,
    });

    if (res.rows() == 1) {
        return EnqueueResult{scan_job(res, 0, false), false};
    }

    if (!idem_key.has_value()) {
        throw db::PgError("enqueue conflict without idempotency_key");
    }

    const std::string select_sql =
        std::string("SELECT ") + kJobColumns + " FROM jobs WHERE idempotency_key = $1";
    auto existing = conn->exec_params(select_sql, {idem_key});
    if (existing.rows() == 0) {
        throw db::PgError("failed to load deduplicated job for idempotency_key");
    }
    return EnqueueResult{scan_job(existing, 0, false), true};
}

BatchEnqueueResult PgStore::enqueue_batch(const std::vector<EnqueueRequest>& reqs) {
    if (reqs.empty()) {
        return BatchEnqueueResult{};
    }

    const size_t n = reqs.size();
    std::vector<std::optional<std::string>> ids;
    std::vector<std::optional<std::string>> idem_keys;
    std::vector<std::optional<std::string>> job_types;
    std::vector<std::optional<std::string>> payloads;
    std::vector<std::optional<std::string>> max_attempts;
    std::vector<std::optional<std::string>> run_ats;
    ids.reserve(n);
    idem_keys.reserve(n);
    job_types.reserve(n);
    payloads.reserve(n);
    max_attempts.reserve(n);
    run_ats.reserve(n);

    for (const auto& raw : reqs) {
        const EnqueueRequest req = normalize_and_validate(raw);
        ids.emplace_back(req.id);
        if (req.idempotency_key.empty()) {
            idem_keys.emplace_back(std::nullopt);
        } else {
            idem_keys.emplace_back(req.idempotency_key);
        }
        job_types.emplace_back(req.job_type);
        payloads.emplace_back(req.payload.dump());
        max_attempts.emplace_back(std::to_string(req.max_attempts));
        run_ats.emplace_back(req.run_at);
    }

    constexpr const char* kBatchSQL = R"SQL(
        INSERT INTO jobs (
            id, idempotency_key, job_type, payload, status,
            attempt_number, max_attempts, run_at, created_at, updated_at
        )
        SELECT
            t.id,
            t.idempotency_key,
            t.job_type,
            t.payload::jsonb,
            'pending',
            0,
            t.max_attempts,
            COALESCE(t.run_at, NOW()),
            NOW(),
            NOW()
        FROM UNNEST(
            $1::uuid[],
            $2::text[],
            $3::text[],
            $4::text[],
            $5::int4[],
            $6::timestamptz[]
        ) AS t(id, idempotency_key, job_type, payload, max_attempts, run_at)
        ON CONFLICT (idempotency_key) DO NOTHING
    )SQL";

    auto conn = pool_.acquire();
    auto res = conn->exec_params(kBatchSQL, {
        db::PgConn::format_array_literal(ids),
        db::PgConn::format_array_literal(idem_keys),
        db::PgConn::format_array_literal(job_types),
        db::PgConn::format_array_literal(payloads),
        db::PgConn::format_array_literal(max_attempts),
        db::PgConn::format_array_literal(run_ats),
    });

    const int inserted = static_cast<int>(res.rows_affected());
    return BatchEnqueueResult{
        static_cast<int>(n),
        inserted,
        static_cast<int>(n) - inserted,
    };
}

std::optional<Job> PgStore::get_job(const std::string& id) {
    const std::string sql =
        std::string("SELECT ") + kJobColumns + " FROM jobs WHERE id = $1::uuid";
    auto conn = pool_.acquire();
    auto res = conn->exec_params(sql, {id});
    if (res.rows() == 0) {
        return std::nullopt;
    }
    return scan_job(res, 0, false);
}

std::vector<Job> PgStore::claim(
    const std::string& worker_id,
    std::chrono::milliseconds lease_duration,
    int batch_size) {
    if (batch_size <= 0) {
        return {};
    }
    const int64_t lease_ms = std::max<int64_t>(1, lease_duration.count());

    constexpr const char* kClaimSQL = R"SQL(
        WITH candidate AS (
            SELECT id
            FROM jobs
            WHERE status = 'pending'
              AND run_at <= NOW()
            ORDER BY run_at ASC, id ASC
            LIMIT $3::int4
            FOR UPDATE SKIP LOCKED
        )
        UPDATE jobs j
        SET status           = 'running',
            attempt_number   = j.attempt_number + 1,
            worker_id        = $1,
            lease_expires_at = NOW() + ($2::bigint * interval '1 millisecond'),
            started_at       = COALESCE(j.started_at, NOW()),
            updated_at       = NOW()
        FROM candidate c
        WHERE j.id = c.id
        RETURNING
            j.id, j.idempotency_key, j.job_type, j.payload::text, j.status,
            j.attempt_number, j.max_attempts, j.run_at::text, j.lease_expires_at::text,
            j.worker_id, j.last_error, j.created_at::text, j.started_at::text,
            j.completed_at::text, j.updated_at::text,
            EXTRACT(EPOCH FROM (COALESCE(j.started_at, NOW()) - j.created_at)) * 1000.0
    )SQL";

    auto conn = pool_.acquire();
    auto res = conn->exec_params(kClaimSQL, {
        worker_id,
        std::to_string(lease_ms),
        std::to_string(batch_size),
    });

    std::vector<Job> jobs;
    jobs.reserve(static_cast<size_t>(res.rows()));
    for (int i = 0; i < res.rows(); ++i) {
        jobs.push_back(scan_job(res, i, true));
    }
    return jobs;
}

LeaseResult PgStore::extend_lease(
    const std::string& job_id,
    int attempt_number,
    std::chrono::milliseconds lease_duration) {
    const int64_t lease_ms = std::max<int64_t>(1, lease_duration.count());

    constexpr const char* kHeartbeatSQL = R"SQL(
        UPDATE jobs
        SET lease_expires_at = NOW() + ($3::bigint * interval '1 millisecond'),
            updated_at       = NOW()
        WHERE id = $1::uuid
          AND status = 'running'
          AND attempt_number = $2::int4
    )SQL";

    auto conn = pool_.acquire();
    auto res = conn->exec_params(kHeartbeatSQL, {
        job_id,
        std::to_string(attempt_number),
        std::to_string(lease_ms),
    });
    return res.rows_affected() == 0 ? LeaseResult::LeaseLost : LeaseResult::Ok;
}

CompleteResult PgStore::complete(
    const std::string& job_id,
    int attempt_number,
    const std::string& worker_id) {
    auto conn = pool_.acquire();
    db::Transaction tx(*conn);

    try {
        conn->exec_params(R"SQL(
            INSERT INTO job_executions (job_id, attempt_number, worker_id, completed_at)
            VALUES ($1::uuid, $2::int4, $3, NOW())
        )SQL", {
            job_id,
            std::to_string(attempt_number),
            worker_id,
        });
    } catch (const db::PgError& e) {
        if (e.is_unique_violation()) {
            // Destructor rolls back transaction.
            return CompleteResult::DuplicateExecution;
        }
        throw;
    }

    auto res = conn->exec_params(R"SQL(
        UPDATE jobs
        SET status           = 'completed',
            completed_at     = NOW(),
            lease_expires_at = NULL,
            updated_at       = NOW()
        WHERE id = $1::uuid
          AND status = 'running'
          AND attempt_number = $2::int4
    )SQL", {
        job_id,
        std::to_string(attempt_number),
    });

    if (res.rows_affected() == 0) {
        // Returning without commit triggers automatic ROLLBACK of job_executions insert.
        return CompleteResult::LeaseLost;
    }

    tx.commit();
    return CompleteResult::Ok;
}

FailResult PgStore::fail(
    const std::string& job_id,
    int attempt_number,
    const std::string& error_msg,
    std::chrono::milliseconds backoff) {
    std::string truncated = error_msg.size() > 1024 ? error_msg.substr(0, 1024) : error_msg;
    const int64_t backoff_ms = std::max<int64_t>(0, backoff.count());

    constexpr const char* kFailSQL = R"SQL(
        UPDATE jobs
        SET status = CASE
                WHEN attempt_number < max_attempts THEN 'pending'
                ELSE 'dead_letter'
            END,
            run_at = CASE
                WHEN attempt_number < max_attempts
                THEN NOW() + ($4::bigint * interval '1 millisecond')
                ELSE run_at
            END,
            lease_expires_at = NULL,
            worker_id        = NULL,
            last_error       = $3,
            updated_at       = NOW()
        WHERE id = $1::uuid
          AND status = 'running'
          AND attempt_number = $2::int4
        RETURNING status, attempt_number, run_at::text
    )SQL";

    auto conn = pool_.acquire();
    auto res = conn->exec_params(kFailSQL, {
        job_id,
        std::to_string(attempt_number),
        truncated,
        std::to_string(backoff_ms),
    });

    FailResult out;
    if (res.rows() == 0) {
        out.lease_lost = true;
        return out;
    }
    out.status = status_from_string(res.get_string(0, 0));
    out.attempt_number = res.get_int(0, 1);
    if (out.status == JobStatus::Pending) {
        out.next_run_at = res.get_string(0, 2);
    }
    return out;
}

std::vector<ReapedJob> PgStore::reap(int batch_size, const ReaperOptions& opts) {
    if (batch_size <= 0) {
        return {};
    }
    const int64_t base_ms = std::max<int64_t>(1, opts.base_backoff.count());
    const int64_t max_ms = std::max<int64_t>(base_ms, opts.max_backoff.count());
    const int64_t jitter_ms = std::max<int64_t>(0, opts.max_jitter.count());

    constexpr const char* kReapSQL = R"SQL(
        WITH expired AS (
            SELECT id
            FROM jobs
            WHERE status = 'running'
              AND lease_expires_at < NOW()
            ORDER BY lease_expires_at ASC
            LIMIT $1::int4
            FOR UPDATE SKIP LOCKED
        )
        UPDATE jobs j
        SET status = CASE
                WHEN j.attempt_number < j.max_attempts THEN 'pending'
                ELSE 'dead_letter'
            END,
            run_at = CASE
                WHEN j.attempt_number < j.max_attempts
                THEN NOW() + (
                    LEAST(POWER(2, LEAST(j.attempt_number, 10)) * $2::double precision, $3::double precision)
                    + (random() * $4::double precision)
                ) * interval '1 millisecond'
                ELSE j.run_at
            END,
            lease_expires_at = NULL,
            worker_id        = NULL,
            last_error       = CASE
                WHEN j.attempt_number < j.max_attempts THEN 'lease expired: re-queued by reaper'
                ELSE 'lease expired: max attempts exhausted'
            END,
            updated_at       = NOW()
        FROM expired e
        WHERE j.id = e.id
        RETURNING j.id, j.status, j.attempt_number
    )SQL";

    auto conn = pool_.acquire();
    auto res = conn->exec_params(kReapSQL, {
        std::to_string(batch_size),
        std::to_string(base_ms),
        std::to_string(max_ms),
        std::to_string(jitter_ms),
    });

    std::vector<ReapedJob> reaped;
    reaped.reserve(static_cast<size_t>(res.rows()));
    for (int i = 0; i < res.rows(); ++i) {
        reaped.push_back(ReapedJob{
            res.get_string(i, 0),
            status_from_string(res.get_string(i, 1)),
            res.get_int(i, 2),
        });
    }
    return reaped;
}

QueueStats PgStore::get_stats() {
    auto conn = pool_.acquire();
    auto res = conn->exec(R"SQL(
        SELECT
            COUNT(*) FILTER (WHERE status = 'pending'),
            COUNT(*) FILTER (WHERE status = 'running'),
            COUNT(*) FILTER (WHERE status = 'completed'),
            COUNT(*) FILTER (WHERE status = 'dead_letter'),
            COUNT(*) FILTER (WHERE attempt_number > 1),
            COALESCE(
                EXTRACT(EPOCH FROM (NOW() - MIN(run_at) FILTER (WHERE status = 'pending' AND run_at <= NOW()))),
                0
            )::double precision
        FROM jobs
    )SQL");

    QueueStats s;
    if (res.rows() == 1) {
        s.pending = res.get_int64(0, 0);
        s.running = res.get_int64(0, 1);
        s.completed = res.get_int64(0, 2);
        s.dead_letter = res.get_int64(0, 3);
        s.retried_jobs = res.get_int64(0, 4);
        s.oldest_pending_age_seconds = std::max(0.0, res.get_double(0, 5));
    }

    auto exec_res = conn->exec("SELECT COUNT(*) FROM job_executions");
    if (exec_res.rows() == 1) {
        s.total_executions = exec_res.get_int64(0, 0);
    }
    return s;
}

LatencyReport PgStore::latency_percentiles() {
    auto conn = pool_.acquire();
    auto res = conn->exec(R"SQL(
        SELECT
            COUNT(*),
            COALESCE(MIN(ms), 0),
            COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY ms), 0),
            COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms), 0),
            COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms), 0),
            COALESCE(MAX(ms), 0),
            COALESCE(AVG(ms), 0)
        FROM (
            SELECT GREATEST(EXTRACT(EPOCH FROM (started_at - created_at)) * 1000.0, 0) AS ms
            FROM jobs
            WHERE started_at IS NOT NULL
        ) samples
    )SQL");

    LatencyReport r;
    if (res.rows() == 1) {
        r.sample_count = res.get_int64(0, 0);
        r.min_ms = res.get_double(0, 1);
        r.p50_ms = res.get_double(0, 2);
        r.p95_ms = res.get_double(0, 3);
        r.p99_ms = res.get_double(0, 4);
        r.max_ms = res.get_double(0, 5);
        r.avg_ms = res.get_double(0, 6);
    }
    return r;
}

void PgStore::reset() {
    auto conn = pool_.acquire();
    conn->exec("TRUNCATE TABLE job_executions, jobs");
}

}  // namespace chronoqueue::queue
