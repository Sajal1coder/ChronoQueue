#include <condition_variable>
#include <csignal>
#include <iostream>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <thread>

#include "api/router.hpp"
#include "api/server.hpp"
#include "db/migrate.hpp"
#include "db/pool.hpp"
#include "metrics/registry.hpp"
#include "queue/pg_store.hpp"
#include "util/env.hpp"
#include "util/logger.hpp"

namespace {

volatile std::sig_atomic_t g_stop_flag = 0;

void handle_signal(int) {
    g_stop_flag = 1;
}

}  // namespace

int main(int argc, char** argv) {
    using namespace chronoqueue;

    std::string db_url = util::env_or(
        "DATABASE_URL",
        "postgres://chronoqueue:chronoqueue@localhost:5432/chronoqueue?sslmode=disable");
    std::string host = util::env_or("API_HOST", "0.0.0.0");
    int port = util::env_int("API_PORT", 8080);
    std::string migrations_dir = util::env_or("MIGRATIONS_DIR", "migrations");
    bool auto_migrate = util::env_bool("AUTO_MIGRATE", true);
    bool migrate_only = false;
    int max_conns = util::env_int("DB_MAX_CONNS", 24);
    int stats_interval_ms = static_cast<int>(
        util::env_duration("STATS_REFRESH_INTERVAL", std::chrono::milliseconds{2000}).count());
    std::string log_level = util::env_or("LOG_LEVEL", "info");

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) throw std::invalid_argument("missing value for " + arg);
            return argv[++i];
        };
        if (arg == "--db-url") db_url = next();
        else if (arg == "--host") host = next();
        else if (arg == "--port") port = std::stoi(next());
        else if (arg == "--migrations-dir") migrations_dir = next();
        else if (arg == "--auto-migrate") auto_migrate = (next() == "true");
        else if (arg == "--migrate-only") migrate_only = true;
        else if (arg == "--db-max-conns") max_conns = std::stoi(next());
        else if (arg == "--log-level") log_level = next();
        else if (arg == "--help" || arg == "-h") {
            std::cout << "Usage: api [--db-url URL] [--host HOST] [--port PORT] "
                         "[--migrations-dir DIR] [--auto-migrate true|false] [--migrate-only] "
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

        if (auto_migrate || migrate_only) {
            auto applied = db::apply_migrations(pool, migrations_dir);
            if (!applied.empty()) {
                logger->info("applied database migrations", {{"migrations", applied}});
            } else {
                logger->info("database schema is up to date");
            }
            if (migrate_only) {
                stop_src.request_stop();
                sig_watcher.join();
                return 0;
            }
        }

        queue::PgStore store(pool);
        auto metrics = std::make_shared<metrics::Registry>();

        // Periodically refresh Prometheus queue-depth gauges.
        std::thread stats_thread([&, st = stop_src.get_token()]() {
            std::mutex mu;
            std::condition_variable_any cv;
            auto refresh = [&]() {
                try {
                    metrics->update_queue_stats(store.get_stats());
                } catch (...) {
                    // Best-effort refresh.
                }
            };
            refresh();
            while (!st.stop_requested()) {
                std::unique_lock lock(mu);
                cv.wait_for(
                    lock,
                    st,
                    std::chrono::milliseconds(std::max(250, stats_interval_ms)),
                    [&st]() { return st.stop_requested(); });
                if (!st.stop_requested()) {
                    refresh();
                }
            }
        });

        api::Router router(store, metrics, logger, [&pool]() { return pool.ping(); });
        api::HttpServer server(host, port, router, logger, 16);
        server.serve(stop_src.get_token());

        stop_src.request_stop();
        stats_thread.join();
        sig_watcher.join();
        return 0;
    } catch (const std::exception& e) {
        logger->error("fatal API error", {{"error", e.what()}});
        stop_src.request_stop();
        sig_watcher.join();
        return 1;
    }
}
