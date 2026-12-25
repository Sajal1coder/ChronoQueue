#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "metrics/registry.hpp"
#include "queue/backoff.hpp"
#include "queue/types.hpp"
#include "util/logger.hpp"
#include "worker/registry.hpp"

namespace chronoqueue::worker {

struct PoolConfig {
    std::string worker_id;
    int concurrency = 16;
    std::chrono::milliseconds lease_duration{3000};
    std::chrono::milliseconds heartbeat_interval{0};  // 0 => lease_duration / 3
    std::chrono::milliseconds poll_interval{25};
    int max_claim_batch = 0;  // 0 => concurrency
    std::chrono::milliseconds reap_interval{2000};
    int reap_batch_size = 100;
    std::chrono::milliseconds shutdown_timeout{10000};
    bool enable_reaper = true;
    queue::BackoffConfig backoff{};
    queue::ReaperOptions reaper_options{};

    static PoolConfig create_default();
    void normalize();
};

// High-concurrency worker pool with:
//   - Fixed executor thread pool + adaptive batch FOR UPDATE SKIP LOCKED claiming
//   - Dedicated lease heartbeat per running job (ticks every lease_duration / 3)
//   - Immediate std::stop_token cancellation on lease loss
//   - Fenced transactional completion & fenced failure updates
//   - Background expired-lease reaper thread (ticks every 2s)
//   - Graceful SIGTERM drain with bounded shutdown timeout
class Pool {
public:
    Pool(
        queue::Store& store,
        Registry registry,
        PoolConfig cfg,
        std::shared_ptr<metrics::Registry> metrics,
        std::shared_ptr<util::Logger> logger);

    ~Pool();

    Pool(const Pool&) = delete;
    Pool& operator=(const Pool&) = delete;

    const std::string& worker_id() const noexcept { return cfg_.worker_id; }

    // Blocks until stop_token is requested and all in-flight jobs finish (or timeout expires).
    void run(std::stop_token stop);

private:
    void executor_loop();
    void execute_job(const queue::Job& job);
    void reaper_loop(std::stop_token stop);
    std::optional<std::string> invoke_handler(std::stop_token st, const queue::Job& job);
    void register_active_stop(std::stop_source* src);
    void unregister_active_stop(std::stop_source* src);
    void cancel_all_active_jobs();

    queue::Store& store_;
    Registry registry_;
    PoolConfig cfg_;
    std::shared_ptr<metrics::Registry> metrics_;
    std::shared_ptr<util::Logger> logger_;

    std::mutex q_mu_;
    std::condition_variable q_cv_;
    std::condition_variable slot_cv_;
    std::deque<queue::Job> ready_queue_;
    int in_flight_ = 0;
    bool stopping_ = false;
    bool force_shutdown_ = false;

    std::mutex active_mu_;
    std::vector<std::stop_source*> active_stops_;
};

}  // namespace chronoqueue::worker
