#include <gtest/gtest.h>

#include <memory>
#include <mutex>
#include <unordered_map>

#include "api/router.hpp"
#include "util/logger.hpp"

using namespace chronoqueue;

namespace {

class InMemoryStore final : public queue::Store {
public:
    queue::EnqueueResult enqueue(const queue::EnqueueRequest& raw) override {
        auto req = queue::normalize_and_validate(raw);
        std::lock_guard lock(mu_);
        if (!req.idempotency_key.empty()) {
            auto it = by_key_.find(req.idempotency_key);
            if (it != by_key_.end()) {
                return queue::EnqueueResult{jobs_.at(it->second), true};
            }
        }
        queue::Job j;
        j.id = req.id;
        if (!req.idempotency_key.empty()) {
            j.idempotency_key = req.idempotency_key;
            by_key_[req.idempotency_key] = j.id;
        }
        j.job_type = req.job_type;
        j.payload = req.payload;
        j.status = queue::JobStatus::Pending;
        j.max_attempts = req.max_attempts;
        j.run_at = "2026-01-01T00:00:00Z";
        j.created_at = j.run_at;
        j.updated_at = j.run_at;
        jobs_[j.id] = j;
        return queue::EnqueueResult{j, false};
    }

    queue::BatchEnqueueResult enqueue_batch(const std::vector<queue::EnqueueRequest>& reqs) override {
        int inserted = 0;
        int dedup = 0;
        for (const auto& r : reqs) {
            auto res = enqueue(r);
            if (res.deduplicated) ++dedup;
            else ++inserted;
        }
        return queue::BatchEnqueueResult{static_cast<int>(reqs.size()), inserted, dedup};
    }

    std::optional<queue::Job> get_job(const std::string& id) override {
        std::lock_guard lock(mu_);
        auto it = jobs_.find(id);
        if (it == jobs_.end()) return std::nullopt;
        return it->second;
    }

    std::vector<queue::Job> claim(const std::string&, std::chrono::milliseconds, int) override { return {}; }
    queue::LeaseResult extend_lease(const std::string&, int, std::chrono::milliseconds) override {
        return queue::LeaseResult::Ok;
    }
    queue::CompleteResult complete(const std::string&, int, const std::string&) override {
        return queue::CompleteResult::Ok;
    }
    queue::FailResult fail(const std::string&, int, const std::string&, std::chrono::milliseconds) override {
        return {};
    }
    std::vector<queue::ReapedJob> reap(int, const queue::ReaperOptions&) override { return {}; }

    queue::QueueStats get_stats() override {
        std::lock_guard lock(mu_);
        queue::QueueStats s;
        for (const auto& [_, j] : jobs_) {
            if (j.status == queue::JobStatus::Pending) ++s.pending;
        }
        return s;
    }

private:
    std::mutex mu_;
    std::unordered_map<std::string, queue::Job> jobs_;
    std::unordered_map<std::string, std::string> by_key_;
};

}  // namespace

TEST(ApiRouterTest, EnqueueIdempotencyAndGetJob) {
    InMemoryStore store;
    auto m = std::make_shared<metrics::Registry>();
    auto log = std::make_shared<util::Logger>(util::LogLevel::Silent);
    api::Router router(store, m, log, []() { return true; });

    auto r1 = router.dispatch({"POST", "/jobs", R"({"job_type":"noop","idempotency_key":"abc","payload":{"x":1}})"});
    EXPECT_EQ(r1.status, 201);
    auto j1 = nlohmann::json::parse(r1.body);
    EXPECT_FALSE(j1["deduplicated"].get<bool>());
    const std::string id = j1["job"]["id"].get<std::string>();

    // Duplicate idempotency_key returns 200 OK with same job ID.
    auto r2 = router.dispatch({"POST", "/jobs", R"({"job_type":"noop","idempotency_key":"abc"})"});
    EXPECT_EQ(r2.status, 200);
    auto j2 = nlohmann::json::parse(r2.body);
    EXPECT_TRUE(j2["deduplicated"].get<bool>());
    EXPECT_EQ(j2["job"]["id"].get<std::string>(), id);

    // Fetch existing job.
    auto get_ok = router.dispatch({"GET", "/jobs/" + id, ""});
    EXPECT_EQ(get_ok.status, 200);
    EXPECT_EQ(nlohmann::json::parse(get_ok.body)["status"], "pending");

    // Invalid UUID and missing job.
    EXPECT_EQ(router.dispatch({"GET", "/jobs/not-a-uuid", ""}).status, 400);
    EXPECT_EQ(router.dispatch({"GET", "/jobs/00000000-0000-4000-8000-000000000000", ""}).status, 404);
}

TEST(ApiRouterTest, BatchHealthReadyStatsAndMetrics) {
    InMemoryStore store;
    auto m = std::make_shared<metrics::Registry>();
    auto log = std::make_shared<util::Logger>(util::LogLevel::Silent);
    api::Router router(store, m, log, []() { return true; });

    auto batch = router.dispatch({
        "POST",
        "/jobs/batch",
        R"({"jobs":[{"job_type":"noop","idempotency_key":"b1"},{"job_type":"noop","idempotency_key":"b1"},{"job_type":"noop"}]})",
    });
    EXPECT_EQ(batch.status, 201);
    auto bj = nlohmann::json::parse(batch.body);
    EXPECT_EQ(bj["total"], 3);
    EXPECT_EQ(bj["inserted"], 2);
    EXPECT_EQ(bj["deduplicated"], 1);

    EXPECT_EQ(router.dispatch({"POST", "/jobs/batch", R"({"jobs":[]})"}).status, 400);
    EXPECT_EQ(router.dispatch({"GET", "/healthz", ""}).status, 200);
    EXPECT_EQ(router.dispatch({"GET", "/readyz", ""}).status, 200);

    auto stats = router.dispatch({"GET", "/stats", ""});
    EXPECT_EQ(stats.status, 200);
    EXPECT_EQ(nlohmann::json::parse(stats.body)["pending"], 2);

    auto prom = router.dispatch({"GET", "/metrics", ""});
    EXPECT_EQ(prom.status, 200);
    EXPECT_NE(prom.body.find("chronoqueue_queue_depth{status=\"pending\"} 2"), std::string::npos);

    api::Router unready(store, m, log, []() { return false; });
    EXPECT_EQ(unready.dispatch({"GET", "/readyz", ""}).status, 503);
}
