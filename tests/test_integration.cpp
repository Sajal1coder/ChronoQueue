#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

#include "db/migrate.hpp"
#include "db/pool.hpp"
#include "queue/pg_store.hpp"

using namespace chronoqueue;

namespace {

std::string get_db_url() {
    const char* env = std::getenv("DATABASE_URL");
    return env ? std::string(env) : std::string{};
}

}  // namespace

class PgIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        db_url_ = get_db_url();
        if (db_url_.empty()) {
            GTEST_SKIP() << "DATABASE_URL not set; skipping PostgreSQL integration test.";
        }
        db::PoolConfig cfg;
        cfg.url = db_url_;
        cfg.max_conns = 16;
        cfg.min_conns = 2;
        pool_ = std::make_unique<db::ConnectionPool>(cfg);
        (void)db::apply_migrations(*pool_, "migrations");
        store_ = std::make_unique<queue::PgStore>(*pool_);
        store_->reset();
    }

    std::string db_url_;
    std::unique_ptr<db::ConnectionPool> pool_;
    std::unique_ptr<queue::PgStore> store_;
};

TEST_F(PgIntegrationTest, IdempotentEnqueueAndBatchDeduplication) {
    queue::EnqueueRequest req;
    req.job_type = "noop";
    req.idempotency_key = "idem-1";
    auto r1 = store_->enqueue(req);
    auto r2 = store_->enqueue(req);

    EXPECT_FALSE(r1.deduplicated);
    EXPECT_TRUE(r2.deduplicated);
    EXPECT_EQ(r1.job.id, r2.job.id);

    std::vector<queue::EnqueueRequest> batch;
    for (int i = 0; i < 5; ++i) {
        queue::EnqueueRequest b;
        b.job_type = "noop";
        b.idempotency_key = (i < 2) ? "dup-key" : ("uniq-" + std::to_string(i));
        batch.push_back(b);
    }
    auto res = store_->enqueue_batch(batch);
    EXPECT_EQ(res.total, 5);
    EXPECT_EQ(res.inserted, 4);
    EXPECT_EQ(res.deduplicated, 1);
}

TEST_F(PgIntegrationTest, ConcurrentClaimSkipLockedNoOverlap) {
    std::vector<queue::EnqueueRequest> batch;
    for (int i = 0; i < 200; ++i) {
        queue::EnqueueRequest r;
        r.job_type = "noop";
        batch.push_back(r);
    }
    ASSERT_EQ(store_->enqueue_batch(batch).inserted, 200);

    std::mutex mu;
    std::set<std::string> claimed_ids;
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&, t]() {
            const std::string wid = "claim-w-" + std::to_string(t);
            while (true) {
                auto jobs = store_->claim(wid, std::chrono::seconds{5}, 10);
                if (jobs.empty()) break;
                std::lock_guard lock(mu);
                for (const auto& j : jobs) {
                    EXPECT_TRUE(claimed_ids.insert(j.id).second) << "duplicate claim on " << j.id;
                    EXPECT_EQ(j.attempt_number, 1);
                }
            }
        });
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(claimed_ids.size(), 200u);
}

TEST_F(PgIntegrationTest, AttemptFencingRollsBackStaleSideEffect) {
    queue::EnqueueRequest req;
    req.job_type = "simulate_work";
    req.max_attempts = 2;
    auto enq = store_->enqueue(req);

    // Worker 1 claims attempt 1 with a very short lease.
    auto c1 = store_->claim("worker-1", std::chrono::milliseconds{80}, 1);
    ASSERT_EQ(c1.size(), 1u);
    ASSERT_EQ(c1[0].attempt_number, 1);

    // Wait for lease expiration and reap.
    std::this_thread::sleep_for(std::chrono::milliseconds{150});
    queue::ReaperOptions ropts{std::chrono::milliseconds{10}, std::chrono::milliseconds{50}, std::chrono::milliseconds{0}};
    auto reaped = store_->reap(10, ropts);
    ASSERT_EQ(reaped.size(), 1u);
    EXPECT_EQ(reaped[0].status, queue::JobStatus::Pending);

    // Wait past backoff and let Worker 2 claim attempt 2.
    std::this_thread::sleep_for(std::chrono::milliseconds{60});
    auto c2 = store_->claim("worker-2", std::chrono::seconds{5}, 1);
    ASSERT_EQ(c2.size(), 1u);
    ASSERT_EQ(c2[0].attempt_number, 2);

    // Stale Worker 1 tries to extend lease and complete attempt 1 -> MUST be rejected & rolled back!
    EXPECT_EQ(store_->extend_lease(enq.job.id, 1, std::chrono::seconds{5}), queue::LeaseResult::LeaseLost);
    EXPECT_EQ(store_->complete(enq.job.id, 1, "worker-1"), queue::CompleteResult::LeaseLost);

    auto mid_stats = store_->get_stats();
    EXPECT_EQ(mid_stats.total_executions, 0);

    // Worker 2 commits attempt 2 -> succeeds!
    EXPECT_EQ(store_->complete(enq.job.id, 2, "worker-2"), queue::CompleteResult::Ok);
    auto final_stats = store_->get_stats();
    EXPECT_EQ(final_stats.completed, 1);
    EXPECT_EQ(final_stats.total_executions, 1);
    EXPECT_EQ(final_stats.retried_jobs, 1);
}
