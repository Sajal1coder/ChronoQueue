#pragma once

#include <libpq-fe.h>

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace chronoqueue::db {

class PgError : public std::runtime_error {
public:
    PgError(std::string msg, std::string sqlstate = {})
        : std::runtime_error(std::move(msg)), sqlstate_(std::move(sqlstate)) {}

    const std::string& sqlstate() const noexcept { return sqlstate_; }
    bool is_unique_violation() const noexcept { return sqlstate_ == "23505"; }

private:
    std::string sqlstate_;
};

// RAII wrapper for PGresult.
class PgResult {
public:
    explicit PgResult(PGresult* res = nullptr) noexcept : res_(res) {}
    ~PgResult() { reset(); }

    PgResult(const PgResult&) = delete;
    PgResult& operator=(const PgResult&) = delete;

    PgResult(PgResult&& other) noexcept : res_(other.res_) { other.res_ = nullptr; }
    PgResult& operator=(PgResult&& other) noexcept {
        if (this != &other) {
            reset();
            res_ = other.res_;
            other.res_ = nullptr;
        }
        return *this;
    }

    void reset() noexcept {
        if (res_ != nullptr) {
            PQclear(res_);
            res_ = nullptr;
        }
    }

    PGresult* get() const noexcept { return res_; }
    explicit operator bool() const noexcept { return res_ != nullptr; }

    ExecStatusType status() const noexcept {
        return res_ ? PQresultStatus(res_) : PGRES_FATAL_ERROR;
    }

    bool ok() const noexcept {
        auto st = status();
        return st == PGRES_COMMAND_OK || st == PGRES_TUPLES_OK;
    }

    std::string sqlstate() const {
        if (!res_) return {};
        const char* code = PQresultErrorField(res_, PG_DIAG_SQLSTATE);
        return code ? std::string(code) : std::string{};
    }

    std::string error_message() const {
        if (!res_) return "null PGresult";
        const char* msg = PQresultErrorMessage(res_);
        return msg ? std::string(msg) : std::string("unknown PostgreSQL error");
    }

    int rows() const noexcept { return res_ ? PQntuples(res_) : 0; }
    int cols() const noexcept { return res_ ? PQnfields(res_) : 0; }

    int64_t rows_affected() const {
        if (!res_) return 0;
        const char* t = PQcmdTuples(res_);
        if (!t || *t == '\0') return 0;
        return std::stoll(t);
    }

    bool is_null(int row, int col) const noexcept {
        return PQgetisnull(res_, row, col) != 0;
    }

    std::string get_string(int row, int col) const {
        if (is_null(row, col)) return {};
        return std::string(PQgetvalue(res_, row, col), static_cast<size_t>(PQgetlength(res_, row, col)));
    }

    std::optional<std::string> get_opt_string(int row, int col) const {
        if (is_null(row, col)) return std::nullopt;
        return get_string(row, col);
    }

    int get_int(int row, int col) const {
        return std::stoi(get_string(row, col));
    }

    int64_t get_int64(int row, int col) const {
        return std::stoll(get_string(row, col));
    }

    double get_double(int row, int col) const {
        return std::stod(get_string(row, col));
    }

private:
    PGresult* res_ = nullptr;
};

using ParamList = std::vector<std::optional<std::string>>;

// RAII wrapper for a single libpq PGconn.
class PgConn {
public:
    explicit PgConn(const std::string& conninfo);
    ~PgConn();

    PgConn(const PgConn&) = delete;
    PgConn& operator=(const PgConn&) = delete;
    PgConn(PgConn&& other) noexcept : conn_(other.conn_) { other.conn_ = nullptr; }
    PgConn& operator=(PgConn&& other) noexcept {
        if (this != &other) {
            close();
            conn_ = other.conn_;
            other.conn_ = nullptr;
        }
        return *this;
    }

    void close() noexcept;
    bool healthy() const noexcept;
    std::string error_message() const;

    PgResult exec(const std::string& sql);
    PgResult exec_params(const std::string& sql, const ParamList& params);

    // Formats a vector of optional strings as a PostgreSQL text[] literal.
    static std::string format_array_literal(const std::vector<std::optional<std::string>>& items);

private:
    PGconn* conn_ = nullptr;
};

// Scoped transaction guard that rolls back automatically unless commit() succeeds.
class Transaction {
public:
    explicit Transaction(PgConn& conn);
    ~Transaction();

    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;

    void commit();
    void rollback() noexcept;

private:
    PgConn& conn_;
    bool active_ = false;
};

}  // namespace chronoqueue::db
