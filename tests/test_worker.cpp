#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <deque>
#include <memory>
#include <mutex>
#include <stop_token>
#include <thread>
#include <unordered_map>

#include "util/logger.hpp"
#include "worker/pool.hpp"

using namespace chronoqueue;

namespace {

class FakeWorkerStore final : public queue::Store {
public:
    void push_job(const std::string& id, const std::string& job_type, int max_attempts = 5) {
        std::lock_guard lock(mu_);
        queue::Job j;
        j.id = id;
        j.job_type = job_type;
        j.payload = nlohmann::json::object();
        j.status = queue::JobStatus::Pending;
        j.max_attempts = max_attempts;
        jobs_[id] = j;
        pending_.push_back(id);
    }

    // Simulate another worker stealing the lease by incrementing attempt_number.
    void steal_lease(const std::string& id) {
        std::lock_guard lock(mu_);
        auto& j = jobs_.at(id);
        j.attempt_number += 1;
        j.worker_id = "other-worker";
    }

    void trigger_reap_return(int count) {
        std::lock_guard lock(mu_);
        reap_calls_ += count;
    }

    queue::Job snapshot(const std::string& id) {
        std::lock_guard lock(mu_);
        return jobs_.at(id);
    }

    int completed_count() {
        std::lock_guard lock(mu_);
        return completed_;
    }

    int fenced_count() {
        std::lock_guard lock(mu_);
        return fenced_rejects_;
    }

    int reap_count() {
        std::lock_guard lock(mu_);
        return reap_calls_;
    }

    queue::EnqueueResult enqueue(const queue::EnqueueRequest&) override { return {}; }
    queue::BatchEnqueueResult enqueue_batch(const std::vector<queue::EnqueueRequest>&) override { return {}; }
    std::optional<queue::Job> get_job(const std::string& id) override { return snapshot(id); }

    std::vector<queue::Job> claim(
        const std::string& worker_id,
        std::chrono::milliseconds,
        int batch_size) override {
        std::lock_guard lock(mu_);
        std::vector<queue::Job> out;
        while (!pending_.empty() && static_cast<int>(out.size()) < batch_size) {
            std::string id = pending_.front();
            pending_.pop_front();
            auto& j = jobs_.at(id);
            j.status = queue::JobStatus::Running;
            j.attempt_number += 1;
            j.worker_id = worker_id;
            j.enqueue_to_start_ms = 2.5;
            out.push_back(j);
        }
        return out;
    }

    queue::LeaseResult extend_lease(
        const std::string& job_id,
        int attempt_number,
        std::chrono::milliseconds) override {
        std::lock_guard lock(mu_);
        auto& j = jobs_.at(job_id);
        if (j.status != queue::JobStatus::Running || j.attempt_number != attempt_number) {
            ++fenced_rejects_;
            return queue::LeaseResult::LeaseLost;
        }
        return queue::LeaseResult::Ok;
    }

    queue::CompleteResult complete(
        const std::string& job_id,
        int attempt_number,
        const std::string&) override {
        std::lock_guard lock(mu_);
        auto& j = jobs_.at(job_id);
        if (j.status != queue::JobStatus::Running || j.attempt_number != attempt_number) {
            ++fenced_rejects_;
            return queue::CompleteResult::LeaseLost;
        }
        j.status = queue::JobStatus::Completed;
        ++completed_;
        return queue::CompleteResult::Ok;
    }

    queue::FailResult fail(
        const std::string& job_id,
        int attempt_number,
        const std::string& err_msg,
        std::chrono::milliseconds) override {
        std::lock_guard lock(mu_);
        auto& j = jobs_.at(job_id);
        queue::FailResult res;
        if (j.status != queue::JobStatus::Running || j.attempt_number != attempt_number) {
            ++fenced_rejects_;
            res.lease_lost = true;
            return res;
        }
        j.last_error = err_msg;
        j.attempt_number = attempt_number;
        if (j.attempt_number < j.max_attempts) {
            j.status = queue::JobStatus::Pending;
            pending_.push_back(job_id);
        } else {
            j.status = queue::JobStatus::DeadLetter;
        }
        res.status = j.status;
        res.attempt_number = j.attempt_number;
        return res;
    }

    std::vector<queue::ReapedJob> reap(int, const queue::ReaperOptions&) override {
        std::lock_guard lock(mu_);
        ++reap_calls_;
        return {};
    }

    queue::QueueStats get_stats() override { return {}; }

private:
    std::mutex mu_;
    std::unordered_map<std::string, queue::Job> jobs_;
    std::deque<std::string> pending_;
    int completed_ = 0;
    int fenced_rejects_ = 0;
    int reap_calls_ = 0;
};

}  // namespace

TEST(WorkerPoolTest, ProcessesJobsConcurrentlyAndHandlesExceptions) {
    FakeWorkerStore store;
    for (int i = 0; i < 40; ++i) {
        store.push_job("job-" + std::to_string(i), "noop");
    }
    store.push_job("job-boom", "throws", 1);

    auto reg = worker::Registry::create_default();
    reg.register_handler("throws", [](std::stop_token, const queue::Job&) -> std::optional<std::string> {
        throw std::runtime_error("boom");
    });

    worker::PoolConfig cfg;
    cfg.worker_id = "test-w1";
    cfg.concurrency = 8;
    cfg.lease_duration = std::chrono::milliseconds{300};
    cfg.heartbeat_interval = std::chrono::milliseconds{100};
    cfg.poll_interval = std::chrono::milliseconds{5};
    cfg.reap_interval = std::chrono::milliseconds{50};
    cfg.enable_reaper = true;

    auto m = std::make_shared<metrics::Registry>();
    auto log = std::make_shared<util::Logger>(util::LogLevel::Silent);
    worker::Pool pool(store, std::move(reg), cfg, m, log);

    std::stop_source stop_src;
    std::thread runner([&]() { pool.run(stop_src.get_token()); });

    for (int i = 0; i < 200; ++i) {
        if (store.completed_count() == 40 &&
            store.snapshot("job-boom").status == queue::JobStatus::DeadLetter &&
            store.reap_count() >= 1) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    stop_src.request_stop();
    runner.join();

    EXPECT_EQ(store.completed_count(), 40);
    EXPECT_EQ(store.snapshot("job-boom").status, queue::JobStatus::DeadLetter);
    EXPECT_GE(store.reap_count(), 1);
}

TEST(WorkerPoolTest, HeartbeatLeaseLossCancelsContextAndPreventsCommit) {
    FakeWorkerStore store;
    store.push_job("job-lease-loss", "slow");

    std::atomic<bool> started{false};
    std::atomic<bool> canceled{false};

    worker::Registry reg;
    reg.register_handler("slow", [&](std::stop_token st, const queue::Job&) -> std::optional<std::string> {
        started.store(true, std::memory_order_release);
        for (int i = 0; i < 200; ++i) {
            if (st.stop_requested()) {
                canceled.store(true, std::memory_order_release);
                return std::string("canceled");
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return std::nullopt;
    });

    worker::PoolConfig cfg;
    cfg.worker_id = "stale-worker";
    cfg.concurrency = 1;
    cfg.lease_duration = std::chrono::milliseconds{150};
    cfg.heartbeat_interval = std::chrono::milliseconds{30};
    cfg.poll_interval = std::chrono::milliseconds{5};
    cfg.enable_reaper = false;

    auto m = std::make_shared<metrics::Registry>();
    auto log = std::make_shared<util::Logger>(util::LogLevel::Silent);
    worker::Pool pool(store, std::move(reg), cfg, m, log);

    std::stop_source stop_src;
    std::thread runner([&]() { pool.run(stop_src.get_token()); });

    for (int i = 0; i < 100 && !started.load(std::memory_order_acquire); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ASSERT_TRUE(started.load());

    // Simulate reaper/another worker bumping attempt_number.
    store.steal_lease("job-lease-loss");

    for (int i = 0; i < 100 && !canceled.load(std::memory_order_acquire); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    stop_src.request_stop();
    runner.join();

    EXPECT_TRUE(canceled.load());
    EXPECT_EQ(store.completed_count(), 0);
    EXPECT_GE(store.fenced_count(), 1);
    EXPECT_EQ(store.snapshot("job-lease-loss").status, queue::JobStatus::Running);
}
