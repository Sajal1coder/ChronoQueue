#include "db/pool.hpp"

#include <algorithm>
#include <thread>

namespace chronoqueue::db {

ConnectionPool::ConnectionPool(PoolConfig cfg) : cfg_(std::move(cfg)) {
    if (cfg_.url.empty()) {
        throw PgError("ConnectionPool requires a non-empty database URL");
    }
    if (cfg_.max_conns == 0) {
        cfg_.max_conns = 1;
    }
    if (cfg_.min_conns > cfg_.max_conns) {
        cfg_.min_conns = cfg_.max_conns;
    }

    const auto deadline = std::chrono::steady_clock::now() + cfg_.connect_timeout;
    // Always verify connectivity with at least one connection on startup.
    const size_t initial = std::max<size_t>(1, cfg_.min_conns);
    for (size_t i = 0; i < initial; ++i) {
        auto conn = open_with_retry(deadline);
        std::lock_guard lock(mu_);
        idle_.push(std::move(conn));
        ++open_count_;
    }
}

ConnectionPool::~ConnectionPool() {
    std::lock_guard lock(mu_);
    closing_ = true;
    while (!idle_.empty()) {
        idle_.pop();
    }
    cv_.notify_all();
}

std::unique_ptr<PgConn> ConnectionPool::open_with_retry(std::chrono::steady_clock::time_point deadline) {
    std::string last_err;
    while (true) {
        try {
            return std::make_unique<PgConn>(cfg_.url);
        } catch (const PgError& e) {
            last_err = e.what();
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            throw PgError("failed to connect to PostgreSQL within timeout: " + last_err);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
    }
}

ConnectionPool::Lease ConnectionPool::acquire() {
    const auto deadline = std::chrono::steady_clock::now() + cfg_.acquire_timeout;
    std::unique_ptr<PgConn> candidate;
    bool need_new = false;

    {
        std::unique_lock lock(mu_);
        while (true) {
            if (closing_) {
                throw PgError("ConnectionPool is shutting down");
            }
            if (!idle_.empty()) {
                candidate = std::move(idle_.front());
                idle_.pop();
                break;
            }
            if (open_count_ < cfg_.max_conns) {
                ++open_count_;
                need_new = true;
                break;
            }
            if (cv_.wait_until(lock, deadline) == std::cv_status::timeout) {
                throw PgError("timed out waiting for PostgreSQL connection from pool");
            }
        }
    }

    if (need_new) {
        try {
            candidate = std::make_unique<PgConn>(cfg_.url);
        } catch (...) {
            std::lock_guard lock(mu_);
            --open_count_;
            cv_.notify_one();
            throw;
        }
        return Lease(*this, std::move(candidate));
    }

    // Validate recycled connections lightly before handing them out.
    if (!candidate->healthy()) {
        try {
            candidate = std::make_unique<PgConn>(cfg_.url);
        } catch (...) {
            std::lock_guard lock(mu_);
            --open_count_;
            cv_.notify_one();
            throw;
        }
    }

    return Lease(*this, std::move(candidate));
}

void ConnectionPool::return_conn(std::unique_ptr<PgConn> conn, bool discard) noexcept {
    std::lock_guard lock(mu_);
    if (closing_ || discard || !conn) {
        if (open_count_ > 0) --open_count_;
        cv_.notify_one();
        return;
    }
    idle_.push(std::move(conn));
    cv_.notify_one();
}

bool ConnectionPool::ping() {
    try {
        auto lease = acquire();
        return lease->healthy();
    } catch (...) {
        return false;
    }
}

}  // namespace chronoqueue::db
