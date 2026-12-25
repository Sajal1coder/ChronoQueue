#include <csignal>
#include <iostream>
#include <memory>
#include <stop_token>
#include <string>
#include <thread>

#include "db/pool.hpp"
#include "metrics/registry.hpp"
#include "queue/pg_store.hpp"
#include "util/env.hpp"
#include "util/logger.hpp"
#include "worker/pool.hpp"
#include "worker/registry.hpp"

namespace {

volatile std::sig_atomic_t g_stop_flag = 0;

void handle_signal(int) {
    g_stop_flag = 1;
}

}  // namespace

int main(int argc, char** argv) {
    using namespace chronoqueue;

    auto cfg = worker::PoolConfig::create_default();
    std::string db_url = util::env_or(
        "DATABASE_URL",
        "postgres://chronoqueue:chronoqueue@localhost:5432/chronoqueue?sslmode=disable");
    cfg.worker_id = util::env_or("WORKER_ID", cfg.worker_id);
    cfg.concurrency = util::env_int("CONCURRENCY", cfg.concurrency);
    cfg.lease_duration = util::env_duration("LEASE_DURATION", cfg.lease_duration);
    cfg.heartbeat_interval = util::env_duration("HEARTBEAT_INTERVAL", std::chrono::milliseconds{0});
    cfg.poll_interval = util::env_duration("POLL_INTERVAL", cfg.poll_interval);
    cfg.max_claim_batch = util::env_int("MAX_CLAIM_BATCH", 0);
    cfg.reap_interval = util::env_duration("REAP_INTERVAL", cfg.reap_interval);
    cfg.reaper_options.base_backoff = util::env_duration("REAPER_BASE_BACKOFF", cfg.reaper_options.base_backoff);
    cfg.reaper_options.max_backoff = util::env_duration("REAPER_MAX_BACKOFF", cfg.reaper_options.max_backoff);
    cfg.reaper_options.max_jitter = util::env_duration("REAPER_MAX_JITTER", cfg.reaper_options.max_jitter);
    cfg.enable_reaper = util::env_bool("ENABLE_REAPER", true);
    cfg.shutdown_timeout = util::env_duration("SHUTDOWN_TIMEOUT", cfg.shutdown_timeout);
    int max_conns = util::env_int("DB_MAX_CONNS", 18);
    std::string log_level = util::env_or("LOG_LEVEL", "info");

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) throw std::invalid_argument("missing value for " + arg);
            return argv[++i];
        };
        if (arg == "--db-url") db_url = next();
        else if (arg == "--worker-id") cfg.worker_id = next();
        else if (arg == "--concurrency") cfg.concurrency = std::stoi(next());
        else if (arg == "--lease-duration") cfg.lease_duration = util::parse_duration(next());
        else if (arg == "--heartbeat-interval") cfg.heartbeat_interval = util::parse_duration(next());
        else if (arg == "--poll-interval") cfg.poll_interval = util::parse_duration(next());
        else if (arg == "--max-claim-batch") cfg.max_claim_batch = std::stoi(next());
        else if (arg == "--reap-interval") cfg.reap_interval = util::parse_duration(next());
        else if (arg == "--reap-base-backoff") cfg.reaper_options.base_backoff = util::parse_duration(next());
        else if (arg == "--reap-max-backoff") cfg.reaper_options.max_backoff = util::parse_duration(next());
        else if (arg == "--reap-jitter") cfg.reaper_options.max_jitter = util::parse_duration(next());
        else if (arg == "--enable-reaper") cfg.enable_reaper = (next() == "true");
        else if (arg == "--enable-reaper=true") cfg.enable_reaper = true;
        else if (arg == "--enable-reaper=false") cfg.enable_reaper = false;
        else if (arg == "--shutdown-timeout") cfg.shutdown_timeout = util::parse_duration(next());
        else if (arg == "--db-max-conns") max_conns = std::stoi(next());
        else if (arg == "--log-level") log_level = next();
        else if (arg == "--help" || arg == "-h") {
            std::cout << "Usage: worker [--db-url URL] [--worker-id ID] [--concurrency N] "
                         "[--lease-duration 3s] [--heartbeat-interval 1s] [--reap-interval 2s] "
                         "[--reap-base-backoff 200ms] [--reap-jitter 200ms] [--enable-reaper true|false] "
                         "[--db-max-conns N] [--log-level debug|info|warn|error]\n";
            return 0;
        }
    }

    auto logger = std::make_shared<util::Logger>(util::parse_log_level(log_level));

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    std::stop_source stop_src;
    std::thread sig_watcher([&stop_src]() {
        while (!stop_src.stop_requested()) {
            if (g_stop_flag != 0) {
                stop_src.request_stop();
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    });

    try {
        db::PoolConfig db_cfg;
        db_cfg.url = db_url;
        db_cfg.max_conns = static_cast<size_t>(std::max(2, max_conns));
        db_cfg.min_conns = 2;

        db::ConnectionPool pool(db_cfg);
        queue::PgStore store(pool);
        auto metrics = std::make_shared<metrics::Registry>();

        worker::Pool wp(store, worker::Registry::create_default(), cfg, metrics, logger);
        wp.run(stop_src.get_token());

        stop_src.request_stop();
        sig_watcher.join();
        return 0;
    } catch (const std::exception& e) {
        logger->error("fatal worker error", {{"worker_id", cfg.worker_id}, {"error", e.what()}});
        stop_src.request_stop();
        sig_watcher.join();
        return 1;
    }
}
