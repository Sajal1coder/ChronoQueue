#include "db/connection.hpp"

#include <utility>

namespace chronoqueue::db {

PgConn::PgConn(const std::string& conninfo) : conn_(PQconnectdb(conninfo.c_str())) {
    if (!conn_) {
        throw PgError("libpq failed to allocate PGconn");
    }
    if (PQstatus(conn_) != CONNECTION_OK) {
        std::string msg = error_message();
        close();
        throw PgError("PostgreSQL connect failed: " + msg);
    }
}

PgConn::~PgConn() {
    close();
}

void PgConn::close() noexcept {
    if (conn_ != nullptr) {
        PQfinish(conn_);
        conn_ = nullptr;
    }
}

bool PgConn::healthy() const noexcept {
    if (!conn_ || PQstatus(conn_) != CONNECTION_OK) {
        return false;
    }
    PgResult res(PQexec(conn_, "SELECT 1"));
    return res.ok();
}

std::string PgConn::error_message() const {
    if (!conn_) return "connection closed";
    const char* msg = PQerrorMessage(conn_);
    return msg ? std::string(msg) : std::string("unknown connection error");
}

PgResult PgConn::exec(const std::string& sql) {
    if (!conn_) {
        throw PgError("exec on closed PostgreSQL connection");
    }
    PgResult res(PQexec(conn_, sql.c_str()));
    if (!res.ok()) {
        throw PgError(res.error_message(), res.sqlstate());
    }
    return res;
}

PgResult PgConn::exec_params(const std::string& sql, const ParamList& params) {
    if (!conn_) {
        throw PgError("exec_params on closed PostgreSQL connection");
    }
    std::vector<const char*> values;
    values.reserve(params.size());
    for (const auto& p : params) {
        values.push_back(p.has_value() ? p->c_str() : nullptr);
    }
    PgResult res(PQexecParams(
        conn_,
        sql.c_str(),
        static_cast<int>(params.size()),
        nullptr,
        values.empty() ? nullptr : values.data(),
        nullptr,
        nullptr,
        0));
    if (!res.ok()) {
        throw PgError(res.error_message(), res.sqlstate());
    }
    return res;
}

std::string PgConn::format_array_literal(const std::vector<std::optional<std::string>>& items) {
    std::string out;
    out.push_back('{');
    for (size_t i = 0; i < items.size(); ++i) {
        if (i > 0) out.push_back(',');
        if (!items[i].has_value()) {
            out.append("NULL");
            continue;
        }
        out.push_back('"');
        for (char c : *items[i]) {
            if (c == '\\' || c == '"') {
                out.push_back('\\');
            }
            out.push_back(c);
        }
        out.push_back('"');
    }
    out.push_back('}');
    return out;
}

Transaction::Transaction(PgConn& conn) : conn_(conn) {
    conn_.exec("BEGIN");
    active_ = true;
}

Transaction::~Transaction() {
    if (active_) {
        rollback();
    }
}

void Transaction::commit() {
    if (!active_) {
        throw PgError("commit called on inactive transaction");
    }
    conn_.exec("COMMIT");
    active_ = false;
}

void Transaction::rollback() noexcept {
    if (!active_) return;
    active_ = false;
    try {
        conn_.exec("ROLLBACK");
    } catch (...) {
        // Best-effort rollback on connection error.
    }
}

}  // namespace chronoqueue::db
