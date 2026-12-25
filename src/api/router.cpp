#include "api/router.hpp"

#include <chrono>
#include <exception>
#include <unordered_map>

#include "util/uuid.hpp"

namespace chronoqueue::api {

Router::Router(
    queue::Store& store,
    std::shared_ptr<metrics::Registry> metrics,
    std::shared_ptr<util::Logger> logger,
    ReadinessFn ready_fn)
    : store_(store),
      metrics_(metrics ? std::move(metrics) : std::make_shared<metrics::Registry>()),
      logger_(logger ? std::move(logger) : std::make_shared<util::Logger>()),
      ready_fn_(std::move(ready_fn)) {
    if (!ready_fn_) {
        ready_fn_ = [this]() {
            try {
                (void)store_.get_stats();
                return true;
            } catch (...) {
                return false;
            }
        };
    }
}

HttpResponse Router::dispatch(const HttpRequest& req) const {
    // Strip query string if present.
    const size_t qpos = req.path.find('?');
    const std::string clean_path = qpos == std::string::npos ? req.path : req.path.substr(0, qpos);

    if (req.method == "POST" && clean_path == "/jobs") {
        return handle_enqueue(req);
    }
    if (req.method == "POST" && clean_path == "/jobs/batch") {
        return handle_enqueue_batch(req);
    }
    if (req.method == "GET" && clean_path.rfind("/jobs/", 0) == 0) {
        const std::string id = clean_path.substr(6);
        if (!id.empty() && id.find('/') == std::string::npos) {
            return handle_get_job(id);
        }
    }
    if (req.method == "GET" && clean_path == "/stats") {
        return handle_stats();
    }
    if (req.method == "GET" && clean_path == "/healthz") {
        return handle_healthz();
    }
    if (req.method == "GET" && clean_path == "/readyz") {
        return handle_readyz();
    }
    if (req.method == "GET" && clean_path == "/metrics") {
        return handle_metrics();
    }

    return HttpResponse::error(404, "not found");
}

queue::EnqueueRequest Router::parse_enqueue_json(const nlohmann::json& j) {
    if (!j.is_object()) {
        throw queue::InvalidJobError("queue: job entry must be a JSON object");
    }
    queue::EnqueueRequest req;
    if (j.contains("id") && j["id"].is_string()) {
        req.id = j["id"].get<std::string>();
    }
    if (j.contains("idempotency_key") && j["idempotency_key"].is_string()) {
        req.idempotency_key = j["idempotency_key"].get<std::string>();
    }
    if (j.contains("job_type") && j["job_type"].is_string()) {
        req.job_type = j["job_type"].get<std::string>();
    }
    if (j.contains("payload")) {
        req.payload = j["payload"];
    }
    if (j.contains("max_attempts") && j["max_attempts"].is_number_integer()) {
        req.max_attempts = j["max_attempts"].get<int>();
    }
    if (j.contains("run_at") && j["run_at"].is_string()) {
        req.run_at = j["run_at"].get<std::string>();
    }
    return req;
}

HttpResponse Router::handle_enqueue(const HttpRequest& req) const {
    nlohmann::json body;
    try {
        body = nlohmann::json::parse(req.body);
    } catch (const std::exception& e) {
        return HttpResponse::error(400, std::string("invalid JSON body: ") + e.what());
    }

    try {
        const auto enq = parse_enqueue_json(body);
        const auto res = store_.enqueue(enq);
        metrics_->inc_counter(
            "chronoqueue_jobs_enqueued_total",
            {{"job_type", res.job.job_type}, {"deduplicated", res.deduplicated ? "true" : "false"}});
        return HttpResponse::json(
            res.deduplicated ? 200 : 201,
            {
                {"job", res.job.to_json()},
                {"deduplicated", res.deduplicated},
            });
    } catch (const queue::InvalidJobError& e) {
        return HttpResponse::error(400, e.what());
    } catch (const std::exception& e) {
        logger_->error("enqueue failed", {{"error", e.what()}});
        return HttpResponse::error(500, "failed to enqueue job");
    }
}

HttpResponse Router::handle_enqueue_batch(const HttpRequest& req) const {
    nlohmann::json body;
    try {
        body = nlohmann::json::parse(req.body);
    } catch (const std::exception& e) {
        return HttpResponse::error(400, std::string("invalid JSON body: ") + e.what());
    }

    if (!body.is_object() || !body.contains("jobs") || !body["jobs"].is_array()) {
        return HttpResponse::error(400, "request must contain a 'jobs' array");
    }
    const auto& arr = body["jobs"];
    if (arr.empty()) {
        return HttpResponse::error(400, "jobs array must not be empty");
    }
    if (arr.size() > kMaxBatchSize) {
        return HttpResponse::error(400, "batch exceeds max size of " + std::to_string(kMaxBatchSize));
    }

    std::vector<queue::EnqueueRequest> reqs;
    reqs.reserve(arr.size());
    std::unordered_map<std::string, double> type_counts;
    try {
        for (const auto& item : arr) {
            auto enq = parse_enqueue_json(item);
            type_counts[enq.job_type] += 1.0;
            reqs.push_back(std::move(enq));
        }

        const auto start = std::chrono::steady_clock::now();
        const auto res = store_.enqueue_batch(reqs);
        const double duration_ms =
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();

        for (const auto& [jt, count] : type_counts) {
            metrics_->inc_counter(
                "chronoqueue_jobs_enqueued_total",
                {{"job_type", jt}, {"deduplicated", "batch"}},
                count);
        }

        return HttpResponse::json(201, {
            {"total", res.total},
            {"inserted", res.inserted},
            {"deduplicated", res.deduplicated},
            {"duration_ms", duration_ms},
        });
    } catch (const queue::InvalidJobError& e) {
        return HttpResponse::error(400, e.what());
    } catch (const std::exception& e) {
        logger_->error("batch enqueue failed", {{"error", e.what()}});
        return HttpResponse::error(500, "failed to enqueue batch");
    }
}

HttpResponse Router::handle_get_job(const std::string& id) const {
    if (!util::is_valid_uuid(id)) {
        return HttpResponse::error(400, "invalid job id UUID");
    }
    try {
        auto job = store_.get_job(id);
        if (!job.has_value()) {
            return HttpResponse::error(404, "job not found");
        }
        return HttpResponse::json(200, job->to_json());
    } catch (const std::exception& e) {
        logger_->error("get job failed", {{"job_id", id}, {"error", e.what()}});
        return HttpResponse::error(500, "failed to fetch job");
    }
}

HttpResponse Router::handle_stats() const {
    try {
        auto stats = store_.get_stats();
        metrics_->update_queue_stats(stats);
        return HttpResponse::json(200, stats.to_json());
    } catch (const std::exception& e) {
        logger_->error("get stats failed", {{"error", e.what()}});
        return HttpResponse::error(500, "failed to fetch queue stats");
    }
}

HttpResponse Router::handle_healthz() const {
    return HttpResponse::json(200, {{"status", "ok"}});
}

HttpResponse Router::handle_readyz() const {
    if (ready_fn_()) {
        return HttpResponse::json(200, {{"status", "ready"}});
    }
    return HttpResponse::json(503, {{"status", "not_ready"}});
}

HttpResponse Router::handle_metrics() const {
    return HttpResponse{
        200,
        "text/plain; version=0.0.4; charset=utf-8",
        metrics_->render_prometheus(),
    };
}

}  // namespace chronoqueue::api
