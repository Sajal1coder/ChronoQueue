#pragma once

#include <chrono>
#include <cstdint>
#include <nlohmann/json.hpp>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace chronoqueue::queue {

inline constexpr int kDefaultMaxAttempts = 5;

enum class JobStatus {
    Pending,
    Running,
    Completed,
    DeadLetter,
};

inline std::string status_to_string(JobStatus s) {
    switch (s) {
        case JobStatus::Pending:
            return "pending";
        case JobStatus::Running:
            return "running";
        case JobStatus::Completed:
            return "completed";
        case JobStatus::DeadLetter:
            return "dead_letter";
    }
    return "pending";
}

inline JobStatus status_from_string(const std::string& s) {
    if (s == "running") return JobStatus::Running;
    if (s == "completed") return JobStatus::Completed;
    if (s == "dead_letter") return JobStatus::DeadLetter;
    return JobStatus::Pending;
}

class InvalidJobError : public std::invalid_argument {
public:
    using std::invalid_argument::invalid_argument;
};

class JobNotFoundError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct Job {
    std::string id;
    std::optional<std::string> idempotency_key;
    std::string job_type;
    nlohmann::json payload = nlohmann::json::object();
    JobStatus status = JobStatus::Pending;
    int attempt_number = 0;
    int max_attempts = kDefaultMaxAttempts;
    std::string run_at;
    std::optional<std::string> lease_expires_at;
    std::optional<std::string> worker_id;
    std::optional<std::string> last_error;
    std::string created_at;
    std::optional<std::string> started_at;
    std::optional<std::string> completed_at;
    std::string updated_at;
    // Server-side enqueue-to-start latency computed on claim (ms, >= 0).
    double enqueue_to_start_ms = -1.0;

    nlohmann::json to_json() const {
        nlohmann::json j = {
            {"id", id},
            {"job_type", job_type},
            {"payload", payload},
            {"status", status_to_string(status)},
            {"attempt_number", attempt_number},
            {"max_attempts", max_attempts},
            {"run_at", run_at},
            {"created_at", created_at},
            {"updated_at", updated_at},
        };
        if (idempotency_key) j["idempotency_key"] = *idempotency_key;
        if (lease_expires_at) j["lease_expires_at"] = *lease_expires_at;
        if (worker_id) j["worker_id"] = *worker_id;
        if (last_error) j["last_error"] = *last_error;
        if (started_at) j["started_at"] = *started_at;
        if (completed_at) j["completed_at"] = *completed_at;
        return j;
    }
};

struct EnqueueRequest {
    std::string id;
    std::string idempotency_key;
    std::string job_type;
    nlohmann::json payload = nlohmann::json::object();
    int max_attempts = kDefaultMaxAttempts;
    std::optional<std::string> run_at;
};

struct EnqueueResult {
    Job job;
    bool deduplicated = false;
};

struct BatchEnqueueResult {
    int total = 0;
    int inserted = 0;
    int deduplicated = 0;
};

enum class LeaseResult {
    Ok,
    LeaseLost,
};

enum class CompleteResult {
    Ok,
    LeaseLost,
    DuplicateExecution,
};

struct FailResult {
    bool lease_lost = false;
    JobStatus status = JobStatus::Pending;
    int attempt_number = 0;
    std::optional<std::string> next_run_at;
};

struct ReapedJob {
    std::string id;
    JobStatus status = JobStatus::Pending;
    int attempt_number = 0;
};

struct ReaperOptions {
    std::chrono::milliseconds base_backoff{200};
    std::chrono::milliseconds max_backoff{30000};
    std::chrono::milliseconds max_jitter{250};
};

struct QueueStats {
    int64_t pending = 0;
    int64_t running = 0;
    int64_t completed = 0;
    int64_t dead_letter = 0;
    int64_t total_executions = 0;
    int64_t retried_jobs = 0;
    double oldest_pending_age_seconds = 0.0;

    nlohmann::json to_json() const {
        return {
            {"pending", pending},
            {"running", running},
            {"completed", completed},
            {"dead_letter", dead_letter},
            {"total_executions", total_executions},
            {"retried_jobs", retried_jobs},
            {"oldest_pending_age_seconds", oldest_pending_age_seconds},
        };
    }
};

struct LatencyReport {
    int64_t sample_count = 0;
    double min_ms = 0.0;
    double p50_ms = 0.0;
    double p95_ms = 0.0;
    double p99_ms = 0.0;
    double max_ms = 0.0;
    double avg_ms = 0.0;
};

// Abstract queue persistence interface (implemented by PgStore and test fakes).
class Store {
public:
    virtual ~Store() = default;

    virtual EnqueueResult enqueue(const EnqueueRequest& req) = 0;
    virtual BatchEnqueueResult enqueue_batch(const std::vector<EnqueueRequest>& reqs) = 0;
    virtual std::optional<Job> get_job(const std::string& id) = 0;
    virtual std::vector<Job> claim(
        const std::string& worker_id,
        std::chrono::milliseconds lease_duration,
        int batch_size) = 0;
    virtual LeaseResult extend_lease(
        const std::string& job_id,
        int attempt_number,
        std::chrono::milliseconds lease_duration) = 0;
    virtual CompleteResult complete(
        const std::string& job_id,
        int attempt_number,
        const std::string& worker_id) = 0;
    virtual FailResult fail(
        const std::string& job_id,
        int attempt_number,
        const std::string& error_msg,
        std::chrono::milliseconds backoff) = 0;
    virtual std::vector<ReapedJob> reap(int batch_size, const ReaperOptions& opts) = 0;
    virtual QueueStats get_stats() = 0;
};

// Validates and normalizes an enqueue request (assigning UUIDv4 and defaults).
EnqueueRequest normalize_and_validate(EnqueueRequest req);

}  // namespace chronoqueue::queue
