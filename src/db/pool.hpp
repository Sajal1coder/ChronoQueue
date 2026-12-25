#pragma once

#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <queue>
#include <string>

#include "db/connection.hpp"

namespace chronoqueue::db {

struct PoolConfig {
    std::string url;
    size_t max_conns = 24;
    size_t min_conns = 2;
    std::chrono::milliseconds connect_timeout{15000};
    std::chrono::milliseconds acquire_timeout{5000};
};

// Thread-safe RAII PostgreSQL connection pool built on libpq.
class ConnectionPool {
public:
    class Lease {
    public:
        Lease(ConnectionPool& pool, std::unique_ptr<PgConn> conn) noexcept
            : pool_(&pool), conn_(std::move(conn)) {}
        ~Lease() { release(); }

        Lease(const Lease&) = delete;
        Lease& operator=(const Lease&) = delete;

        Lease(Lease&& other) noexcept : pool_(other.pool_), conn_(std::move(other.conn_)) {
            other.pool_ = nullptr;
        }
        Lease& operator=(Lease&& other) noexcept {
            if (this != &other) {
                release();
                pool_ = other.pool_;
                conn_ = std::move(other.conn_);
                other.pool_ = nullptr;
            }
            return *this;
        }

        PgConn& operator*() noexcept { return *conn_; }
        PgConn* operator->() noexcept { return conn_.get(); }

        void discard() noexcept { discard_ = true; }

    private:
        void release() noexcept {
            if (pool_ && conn_) {
                pool_->return_conn(std::move(conn_), discard_);
            }
            pool_ = nullptr;
        }

        ConnectionPool* pool_ = nullptr;
        std::unique_ptr<PgConn> conn_;
        bool discard_ = false;
    };

    explicit ConnectionPool(PoolConfig cfg);
    ~ConnectionPool();

    ConnectionPool(const ConnectionPool&) = delete;
    ConnectionPool& operator=(const ConnectionPool&) = delete;

    Lease acquire();
    bool ping();

    size_t max_conns() const noexcept { return cfg_.max_conns; }

private:
    friend class Lease;
    void return_conn(std::unique_ptr<PgConn> conn, bool discard) noexcept;
    std::unique_ptr<PgConn> open_with_retry(std::chrono::steady_clock::time_point deadline);

    PoolConfig cfg_;
    std::mutex mu_;
    std::condition_variable cv_;
    std::queue<std::unique_ptr<PgConn>> idle_;
    size_t open_count_ = 0;
    bool closing_ = false;
};

}  // namespace chronoqueue::db
