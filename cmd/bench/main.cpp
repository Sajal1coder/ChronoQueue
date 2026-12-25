#include <chrono>
#include <csignal>
#include <iomanip>
#include <iostream>
#include <memory>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "db/migrate.hpp"
#include "db/pool.hpp"
#include "metrics/registry.hpp"
#include "queue/pg_store.hpp"
#include "util/env.hpp"
#include "util/logger.hpp"
#include "worker/pool.hpp"
#include "worker/registry.hpp"

int main(int argc, char** argv) {
    using namespace chronoqueue;

    std::string db_url = util::env_or(
        "DATABASE_URL",
        "postgres://chronoqueue:chronoqueue@localhost:5432/chronoqueue?sslmode=disable");
    std::string migrations_dir = util::env_or("MIGRATIONS_DIR", "migrations");
    int total_jobs = 10000;
    int num_workers = 4;
    int concurrency = 16;
    int batch_size = 500;
    std::string job_type = "noop";
    std::chrono::milliseconds lease_duration{3000};
    std::chrono::milliseconds poll_interval{10};
    std::string mode = "concurrent";
    bool reset = true;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) throw std::invalid_argument("missing value for " + arg);
            return argv[++i];
        };
        if (arg == "--db-url") db_url = next();
        else if (arg == "--migrations-dir") migrations_dir = next();
        else if (arg == "--jobs") total_jobs = std::stoi(next());
        else if (arg == "--workers") num_workers = std::stoi(next());
        else if (arg == "--concurrency") concurrency = std::stoi(next());
        else if (arg == "--batch-size") batch_size = std::stoi(next());
        else if (arg == "--job-type") job_type = next();
        else if (arg == "--lease-duration") lease_duration = util::parse_duration(next());
        else if (arg == "--poll-interval") poll_interval = util::parse_duration(next());
        else if (arg == "--mode") mode = next();
        else if (arg == "--reset") reset = (next() == "true");
        else if (arg == "--help" || arg == "-h") {
            std::cout << "Usage: bench [--db-url URL] [--jobs 10000] [--workers 4] "
                         "[--concurrency 16] [--batch-size 500] [--job-type noop] "
                         "[--mode concurrent|drain] [--reset true|false]\n";
            return 0;
        }
    }

    if (total_jobs <= 0 || num_workers <= 0 || concurrency <= 0) {
        std::cerr << "error: --jobs, --workers, and --concurrency must be > 0\n";
        return 1;
    }

    auto quiet_logger = std::make_shared<util::Logger>(util::LogLevel::Silent);

    try {
        db::PoolConfig loader_cfg;
        loader_cfg.url = db_url;
        loader_cfg.max_conns = 12;
        loader_cfg.min_conns = 2;
        db::ConnectionPool loader_pool(loader_cfg);

        (void)db::apply_migrations(loader_pool, migrations_dir);

        queue::PgStore loader_store(loader_pool);
        if (reset) {
            loader_store.reset();
        }

        // Create 4 independent worker pools, each with its own libpq connection pool.
        std::vector<std::unique_ptr<db::ConnectionPool>> worker_db_pools;
        std::vector<std::unique_ptr<queue::PgStore>> worker_stores;
        std::vector<std::unique_ptr<worker::Pool>> workers;
        worker_db_pools.reserve(static_cast<size_t>(num_workers));
        worker_stores.reserve(static_cast<size_t>(num_workers));
        workers.reserve(static_cast<size_t>(num_workers));

        for (int i = 1; i <= num_workers; ++i) {
            db::PoolConfig w_db_cfg;
            w_db_cfg.url = db_url;
            w_db_cfg.max_conns = static_cast<size_t>(concurrency + 4);
            w_db_cfg.min_conns = 2;
            worker_db_pools.push_back(std::make_unique<db::ConnectionPool>(w_db_cfg));
            worker_stores.push_back(std::make_unique<queue::PgStore>(*worker_db_pools.back()));

            worker::PoolConfig wcfg;
            wcfg.worker_id = "bench-worker-" + std::to_string(i);
            wcfg.concurrency = concurrency;
            wcfg.lease_duration = lease_duration;
            wcfg.heartbeat_interval = lease_duration / 3;
            wcfg.poll_interval = poll_interval;
            wcfg.max_claim_batch = concurrency;
            wcfg.reap_interval = std::chrono::milliseconds{2000};
            wcfg.reap_batch_size = 200;
            wcfg.shutdown_timeout = std::chrono::milliseconds{15000};
            wcfg.enable_reaper = (i == 1);

            workers.push_back(std::make_unique<worker::Pool>(
                *worker_stores.back(),
                worker::Registry::create_default(),
                wcfg,
                std::make_shared<metrics::Registry>(),
                quiet_logger));
        }

        std::stop_source stop_src;
        std::vector<std::thread> worker_threads;
        auto start_workers = [&]() {
            worker_threads.reserve(workers.size());
            for (auto& w : workers) {
                worker_threads.emplace_back([&w, st = stop_src.get_token()]() { w->run(st); });
            }
        };

        auto enqueue_all = [&]() {
            for (int sent = 0; sent < total_jobs; sent += batch_size) {
                int chunk = std::min(batch_size, total_jobs - sent);
                std::vector<queue::EnqueueRequest> reqs;
                reqs.reserve(static_cast<size_t>(chunk));
                for (int i = 0; i < chunk; ++i) {
                    queue::EnqueueRequest req;
                    req.job_type = job_type;
                    req.payload = nlohmann::json::object();
                    req.max_attempts = queue::kDefaultMaxAttempts;
                    reqs.push_back(std::move(req));
                }
                (void)loader_store.enqueue_batch(reqs);
            }
        };

        std::chrono::steady_clock::time_point start_time;
        double enqueue_ms = 0.0;

        if (mode == "drain") {
            const auto enq_t0 = std::chrono::steady_clock::now();
            enqueue_all();
            enqueue_ms = std::chrono::duration<double, std::milli>(
                             std::chrono::steady_clock::now() - enq_t0)
                             .count();
            start_time = std::chrono::steady_clock::now();
            start_workers();
        } else {
            start_time = std::chrono::steady_clock::now();
            start_workers();
            const auto enq_t0 = std::chrono::steady_clock::now();
            enqueue_all();
            enqueue_ms = std::chrono::duration<double, std::milli>(
                             std::chrono::steady_clock::now() - enq_t0)
                             .count();
        }

        queue::QueueStats stats;
        while (true) {
            stats = loader_store.get_stats();
            if (stats.completed + stats.dead_letter >= total_jobs) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        const double total_elapsed_s =
            std::chrono::duration<double>(std::chrono::steady_clock::now() - start_time).count();

        stop_src.request_stop();
        for (auto& t : worker_threads) {
            if (t.joinable()) t.join();
        }

        const auto latency = loader_store.latency_percentiles();
        const double throughput =
            total_elapsed_s > 0.0 ? static_cast<double>(stats.completed) / total_elapsed_s : 0.0;

        std::cout << std::fixed << std::setprecision(2);
        std::cout << "## ChronoQueue Benchmark Results (C++20)\n\n";
        std::cout << "- **Jobs:** " << total_jobs << " (`" << job_type << "`, mode: `" << mode << "`)\n";
        std::cout << "- **Workers:** " << num_workers << " independent pools x concurrency "
                  << concurrency << " (" << (num_workers * concurrency) << " total slots)\n";
        std::cout << "- **Enqueue Time:** " << enqueue_ms << " ms (batch size " << batch_size << ")\n";
        std::cout << "- **Total Elapsed:** " << total_elapsed_s << " s\n";
        std::cout << "- **Ledger Rows (`job_executions`):** " << stats.total_executions
                  << " | **Dead-Letter:** " << stats.dead_letter << "\n\n";

        std::cout << "| Metric | Value |\n";
        std::cout << "| :--- | ---: |\n";
        std::cout << std::setprecision(1);
        std::cout << "| Throughput (jobs/sec) | **" << throughput << "** |\n";
        std::cout << std::setprecision(2);
        std::cout << "| Enqueue-to-Start Latency p50 (ms) | " << latency.p50_ms << " |\n";
        std::cout << "| Enqueue-to-Start Latency p95 (ms) | " << latency.p95_ms << " |\n";
        std::cout << "| Enqueue-to-Start Latency p99 (ms) | " << latency.p99_ms << " |\n";
        std::cout << "| Enqueue-to-Start Latency avg (ms) | " << latency.avg_ms << " |\n";
        std::cout << "| Enqueue-to-Start Latency min / max (ms) | "
                  << latency.min_ms << " / " << latency.max_ms << " |\n";

        if (stats.completed != total_jobs || stats.total_executions != total_jobs) {
            std::cerr << "\nerror: expected " << total_jobs << " completed & executions, got completed="
                      << stats.completed << " executions=" << stats.total_executions << "\n";
            return 1;
        }
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "benchmark error: " << e.what() << "\n";
        return 1;
    }
}
