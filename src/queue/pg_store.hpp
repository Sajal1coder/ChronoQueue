#pragma once

#include "db/pool.hpp"
#include "queue/types.hpp"

namespace chronoqueue::queue {

// PostgreSQL 16-backed ChronoQueue store implementing:
//   - Idempotent enqueue & UNNEST batch enqueue
//   - Lock-free FOR UPDATE SKIP LOCKED CTE claiming
//   - Monotonic attempt_number fencing on heartbeat, completion, and failure
//   - Transactional side-effect ledger (job_executions) rollback on stale attempt
//   - Expired-lease reaper with exponential backoff + jitter and dead-lettering
class PgStore final : public Store {
public:
    explicit PgStore(db::ConnectionPool& pool) noexcept : pool_(pool) {}

    EnqueueResult enqueue(const EnqueueRequest& req) override;
    BatchEnqueueResult enqueue_batch(const std::vector<EnqueueRequest>& reqs) override;
    std::optional<Job> get_job(const std::string& id) override;
    std::vector<Job> claim(
        const std::string& worker_id,
        std::chrono::milliseconds lease_duration,
        int batch_size) override;
    LeaseResult extend_lease(
        const std::string& job_id,
        int attempt_number,
        std::chrono::milliseconds lease_duration) override;
    CompleteResult complete(
        const std::string& job_id,
        int attempt_number,
        const std::string& worker_id) override;
    FailResult fail(
        const std::string& job_id,
        int attempt_number,
        const std::string& error_msg,
        std::chrono::milliseconds backoff) override;
    std::vector<ReapedJob> reap(int batch_size, const ReaperOptions& opts) override;
    QueueStats get_stats() override;

    // Benchmark & test helpers.
    LatencyReport latency_percentiles();
    void reset();

private:
    static Job scan_job(const db::PgResult& res, int row, bool has_lag_col);

    db::ConnectionPool& pool_;
};

}  // namespace chronoqueue::queue
