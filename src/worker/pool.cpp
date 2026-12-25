#include "worker/pool.hpp"

#include <unistd.h>

#include <algorithm>
#include <exception>

#include "util/uuid.hpp"

namespace chronoqueue::worker {

namespace {

std::string default_worker_id() {
    char host[128] = {0};
    if (gethostname(host, sizeof(host) - 1) != 0 || host[0] == '\0') {
        return "worker-" + std::to_string(getpid()) + "-" + util::generate_uuid_v4().substr(0, 8);
    }
    return std::string(host) + "-" + std::to_string(getpid()) + "-" + util::generate_uuid_v4().substr(0, 8);
}

}  // namespace

PoolConfig PoolConfig::create_default() {
    PoolConfig cfg;
    cfg.worker_id = default_worker_id();
    cfg.concurrency = 16;
    cfg.lease_duration = std::chrono::milliseconds{3000};
    cfg.heartbeat_interval = std::chrono::milliseconds{1000};
    cfg.poll_interval = std::chrono::milliseconds{25};
    cfg.max_claim_batch = 16;
    cfg.reap_interval = std::chrono::milliseconds{2000};
    cfg.reap_batch_size = 100;
    cfg.shutdown_timeout = std::chrono::milliseconds{10000};
    cfg.enable_reaper = true;
    return cfg;
}

void PoolConfig::normalize() {
    if (worker_id.empty()) {
        worker_id = default_worker_id();
    }
    if (concurrency <= 0) {
        concurrency = 16;
    }
    if (lease_duration.count() <= 0) {
        lease_duration = std::chrono::milliseconds{3000};
    }
    if (heartbeat_interval.count() <= 0) {
        heartbeat_interval = std::chrono::milliseconds{std::max<int64_t>(10, lease_duration.count() / 3)};
    }
    if (poll_interval.count() <= 0) {
        poll_interval = std::chrono::milliseconds{25};
    }
    if (max_claim_batch <= 0 || max_claim_batch > concurrency) {
        max_claim_batch = concurrency;
    }
    if (reap_interval.count() <= 0) {
        reap_interval = std::chrono::milliseconds{2000};
    }
    if (reap_batch_size <= 0) {
        reap_batch_size = 100;
    }
    if (shutdown_timeout.count() <= 0) {
        shutdown_timeout = std::chrono::milliseconds{10000};
    }
}

Pool::Pool(
    queue::Store& store,
    Registry registry,
    PoolConfig cfg,
    std::shared_ptr<metrics::Registry> metrics,
    std::shared_ptr<util::Logger> logger)
    : store_(store),
      registry_(std::move(registry)),
      cfg_(std::move(cfg)),
      metrics_(metrics ? std::move(metrics) : std::make_shared<metrics::Registry>()),
      logger_(logger ? std::move(logger) : std::make_shared<util::Logger>()) {
    cfg_.normalize();
}

Pool::~Pool() = default;

void Pool::run(std::stop_token stop) {
    {
        std::lock_guard lock(q_mu_);
        stopping_ = false;
        force_shutdown_ = false;
    }

    logger_->info("worker pool starting", {
        {"worker_id", cfg_.worker_id},
        {"concurrency", cfg_.concurrency},
        {"lease_duration_ms", cfg_.lease_duration.count()},
        {"heartbeat_interval_ms", cfg_.heartbeat_interval.count()},
        {"reap_interval_ms", cfg_.reap_interval.count()},
        {"reaper_enabled", cfg_.enable_reaper},
    });

    std::stop_source reaper_stop_src;
    std::thread reaper_thread;
    if (cfg_.enable_reaper) {
        reaper_thread = std::thread([this, st = reaper_stop_src.get_token()]() {
            reaper_loop(st);
        });
    }

    std::vector<std::thread> executors;
    executors.reserve(static_cast<size_t>(cfg_.concurrency));
    for (int i = 0; i < cfg_.concurrency; ++i) {
        executors.emplace_back([this]() { executor_loop(); });
    }

    // Wake claim loop promptly when stop is requested.
    std::stop_callback stop_cb(stop, [this]() {
        {
            std::lock_guard lock(q_mu_);
            stopping_ = true;
        }
        slot_cv_.notify_all();
        q_cv_.notify_all();
    });

    // Adaptive claim loop: coalesce free concurrency slots into a single SKIP LOCKED CTE.
    while (!stop.stop_requested()) {
        int batch_size = 0;
        {
            std::unique_lock lock(q_mu_);
            slot_cv_.wait(lock, [this, &stop]() {
                if (stop.stop_requested()) return true;
                const int reserved = in_flight_ + static_cast<int>(ready_queue_.size());
                return reserved < cfg_.concurrency;
            });
            if (stop.stop_requested()) break;
            const int reserved = in_flight_ + static_cast<int>(ready_queue_.size());
            batch_size = std::min(cfg_.concurrency - reserved, cfg_.max_claim_batch);
        }

        std::vector<queue::Job> claimed;
        try {
            claimed = store_.claim(cfg_.worker_id, cfg_.lease_duration, batch_size);
        } catch (const std::exception& e) {
            if (stop.stop_requested()) break;
            logger_->error("claim failed", {
                {"worker_id", cfg_.worker_id},
                {"error", e.what()},
            });
            std::unique_lock lock(q_mu_);
            slot_cv_.wait_for(lock, cfg_.poll_interval, [&stop]() { return stop.stop_requested(); });
            continue;
        }

        if (claimed.empty()) {
            std::unique_lock lock(q_mu_);
            slot_cv_.wait_for(lock, cfg_.poll_interval, [&stop]() { return stop.stop_requested(); });
            continue;
        }

        {
            std::lock_guard lock(q_mu_);
            for (auto& job : claimed) {
                ready_queue_.push_back(std::move(job));
            }
        }
        q_cv_.notify_all();
    }

    logger_->info("worker pool draining in-flight jobs", {
        {"worker_id", cfg_.worker_id},
        {"timeout_ms", cfg_.shutdown_timeout.count()},
    });

    {
        std::lock_guard lock(q_mu_);
        stopping_ = true;
    }
    q_cv_.notify_all();

    // Wait up to shutdown_timeout for executors to drain cleanly; cancel active jobs if exceeded.
    {
        std::unique_lock lock(q_mu_);
        const bool drained = slot_cv_.wait_for(lock, cfg_.shutdown_timeout, [this]() {
            return in_flight_ == 0 && ready_queue_.empty();
        });
        if (!drained) {
            force_shutdown_ = true;
            logger_->warn("shutdown timeout exceeded; canceling remaining jobs", {
                {"worker_id", cfg_.worker_id},
                {"in_flight", in_flight_},
                {"queued", ready_queue_.size()},
            });
            ready_queue_.clear();
            lock.unlock();
            cancel_all_active_jobs();
            q_cv_.notify_all();
        }
    }

    for (auto& t : executors) {
        if (t.joinable()) t.join();
    }

    reaper_stop_src.request_stop();
    if (reaper_thread.joinable()) {
        reaper_thread.join();
    }

    logger_->info("worker pool stopped", {{"worker_id", cfg_.worker_id}});
}

void Pool::executor_loop() {
    while (true) {
        queue::Job job;
        {
            std::unique_lock lock(q_mu_);
            q_cv_.wait(lock, [this]() {
                return !ready_queue_.empty() || stopping_;
            });
            if (ready_queue_.empty()) {
                return;
            }
            if (force_shutdown_) {
                ready_queue_.clear();
                return;
            }
            job = std::move(ready_queue_.front());
            ready_queue_.pop_front();
            ++in_flight_;
        }

        execute_job(job);

        {
            std::lock_guard lock(q_mu_);
            --in_flight_;
        }
        slot_cv_.notify_all();
    }
}

void Pool::execute_job(const queue::Job& job) {
    metrics_->add_gauge("chronoqueue_active_jobs", {}, 1.0);
    struct ActiveGuard {
        std::shared_ptr<metrics::Registry> m;
        ~ActiveGuard() { m->add_gauge("chronoqueue_active_jobs", {}, -1.0); }
    } active_guard{metrics_};

    metrics_->inc_counter("chronoqueue_jobs_claimed_total", {{"job_type", job.job_type}});
    if (job.enqueue_to_start_ms >= 0.0) {
        metrics_->observe_histogram(
            "chronoqueue_enqueue_to_start_seconds",
            {},
            job.enqueue_to_start_ms / 1000.0,
            metrics::Registry::default_latency_buckets());
    }

    std::stop_source job_stop_src;
    register_active_stop(&job_stop_src);
    struct StopGuard {
        Pool* self;
        std::stop_source* src;
        ~StopGuard() { self->unregister_active_stop(src); }
    } stop_guard{this, &job_stop_src};

    // Heartbeat synchronization so stopping wakes immediately (sub-millisecond).
    std::mutex hb_mu;
    std::condition_variable hb_cv;
    bool hb_stop = false;
    std::atomic<bool> lease_lost{false};

    std::thread hb_thread([&]() {
        while (true) {
            {
                std::unique_lock lock(hb_mu);
                if (hb_cv.wait_for(lock, cfg_.heartbeat_interval, [&]() { return hb_stop; })) {
                    return;
                }
            }
            try {
                auto res = store_.extend_lease(job.id, job.attempt_number, cfg_.lease_duration);
                if (res == queue::LeaseResult::Ok) {
                    metrics_->inc_counter("chronoqueue_lease_heartbeats_total", {{"result", "ok"}});
                    continue;
                }
                metrics_->inc_counter("chronoqueue_lease_heartbeats_total", {{"result", "lost"}});
                metrics_->inc_counter("chronoqueue_fenced_rejections_total");
                lease_lost.store(true, std::memory_order_release);
                logger_->warn("lease lost during heartbeat; canceling job execution", {
                    {"worker_id", cfg_.worker_id},
                    {"job_id", job.id},
                    {"attempt_number", job.attempt_number},
                });
                job_stop_src.request_stop();
                return;
            } catch (const std::exception& e) {
                metrics_->inc_counter("chronoqueue_lease_heartbeats_total", {{"result", "error"}});
                logger_->warn("heartbeat error", {
                    {"worker_id", cfg_.worker_id},
                    {"job_id", job.id},
                    {"attempt_number", job.attempt_number},
                    {"error", e.what()},
                });
            }
        }
    });

    const auto start = std::chrono::steady_clock::now();
    const auto handler_err = invoke_handler(job_stop_src.get_token(), job);
    const auto elapsed_sec =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

    {
        std::lock_guard lock(hb_mu);
        hb_stop = true;
    }
    hb_cv.notify_all();
    hb_thread.join();

    metrics_->observe_histogram(
        "chronoqueue_job_duration_seconds",
        {{"job_type", job.job_type}},
        elapsed_sec,
        metrics::Registry::default_duration_buckets());

    if (lease_lost.load(std::memory_order_acquire)) {
        logger_->warn("skipping state update because lease was lost", {
            {"worker_id", cfg_.worker_id},
            {"job_id", job.id},
            {"attempt_number", job.attempt_number},
        });
        return;
    }

    if (handler_err.has_value()) {
        bool forced = false;
        {
            std::lock_guard lock(q_mu_);
            forced = force_shutdown_;
        }
        if (forced) {
            logger_->warn("job interrupted by shutdown timeout; leaving for lease reaper", {
                {"worker_id", cfg_.worker_id},
                {"job_id", job.id},
            });
            return;
        }
        try {
            const auto backoff = queue::calculate_backoff(job.attempt_number, cfg_.backoff);
            auto res = store_.fail(job.id, job.attempt_number, *handler_err, backoff);
            if (res.lease_lost) {
                metrics_->inc_counter("chronoqueue_fenced_rejections_total");
                logger_->warn("fenced failure rejected; newer attempt owns lease", {
                    {"worker_id", cfg_.worker_id},
                    {"job_id", job.id},
                    {"attempt_number", job.attempt_number},
                });
                return;
            }
            const std::string next_status = queue::status_to_string(res.status);
            metrics_->inc_counter(
                "chronoqueue_jobs_failed_total",
                {{"job_type", job.job_type}, {"status", next_status}});
            logger_->info("job attempt failed", {
                {"worker_id", cfg_.worker_id},
                {"job_id", job.id},
                {"job_type", job.job_type},
                {"attempt_number", job.attempt_number},
                {"next_status", next_status},
                {"error", *handler_err},
            });
        } catch (const std::exception& e) {
            logger_->error("failed to record job failure", {
                {"worker_id", cfg_.worker_id},
                {"job_id", job.id},
                {"error", e.what()},
            });
        }
        return;
    }

    try {
        const auto res = store_.complete(job.id, job.attempt_number, cfg_.worker_id);
        if (res == queue::CompleteResult::LeaseLost ||
            res == queue::CompleteResult::DuplicateExecution) {
            metrics_->inc_counter("chronoqueue_fenced_rejections_total");
            logger_->warn("fenced completion rejected; stale side effect rolled back", {
                {"worker_id", cfg_.worker_id},
                {"job_id", job.id},
                {"attempt_number", job.attempt_number},
                {"reason", res == queue::CompleteResult::LeaseLost ? "lease_lost" : "duplicate_execution"},
            });
            return;
        }
        metrics_->inc_counter("chronoqueue_jobs_completed_total", {{"job_type", job.job_type}});
    } catch (const std::exception& e) {
        logger_->error("failed to commit job completion", {
            {"worker_id", cfg_.worker_id},
            {"job_id", job.id},
            {"attempt_number", job.attempt_number},
            {"error", e.what()},
        });
    }
}

std::optional<std::string> Pool::invoke_handler(std::stop_token st, const queue::Job& job) {
    auto handler = registry_.lookup(job.job_type);
    if (!handler.has_value()) {
        return "no handler registered for job_type: " + job.job_type;
    }
    try {
        return (*handler)(st, job);
    } catch (const std::exception& e) {
        return std::string("handler exception: ") + e.what();
    } catch (...) {
        return std::string("handler threw unknown exception");
    }
}

void Pool::reaper_loop(std::stop_token stop) {
    std::mutex mu;
    std::condition_variable_any cv;
    while (!stop.stop_requested()) {
        {
            std::unique_lock lock(mu);
            if (cv.wait_for(lock, stop, cfg_.reap_interval, [&stop]() { return stop.stop_requested(); })) {
                return;
            }
        }
        try {
            auto reaped = store_.reap(cfg_.reap_batch_size, cfg_.reaper_options);
            int requeued = 0;
            int dead_lettered = 0;
            for (const auto& r : reaped) {
                if (r.status == queue::JobStatus::DeadLetter) {
                    ++dead_lettered;
                    metrics_->inc_counter("chronoqueue_lease_expirations_total", {{"outcome", "dead_letter"}});
                } else {
                    ++requeued;
                    metrics_->inc_counter("chronoqueue_lease_expirations_total", {{"outcome", "requeued"}});
                }
            }
            if (!reaped.empty()) {
                logger_->warn("lease reaper recovered expired jobs", {
                    {"worker_id", cfg_.worker_id},
                    {"requeued", requeued},
                    {"dead_lettered", dead_lettered},
                });
            }
        } catch (const std::exception& e) {
            if (stop.stop_requested()) return;
            logger_->error("lease reaper error", {
                {"worker_id", cfg_.worker_id},
                {"error", e.what()},
            });
        }
    }
}

void Pool::register_active_stop(std::stop_source* src) {
    std::lock_guard lock(active_mu_);
    active_stops_.push_back(src);
}

void Pool::unregister_active_stop(std::stop_source* src) {
    std::lock_guard lock(active_mu_);
    active_stops_.erase(
        std::remove(active_stops_.begin(), active_stops_.end(), src),
        active_stops_.end());
}

void Pool::cancel_all_active_jobs() {
    std::lock_guard lock(active_mu_);
    for (auto* src : active_stops_) {
        src->request_stop();
    }
}

}  // namespace chronoqueue::worker
