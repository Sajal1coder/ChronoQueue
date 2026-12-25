#include "db/migrate.hpp"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <sstream>

namespace chronoqueue::db {

std::vector<std::string> apply_migrations(ConnectionPool& pool, const std::string& dir) {
    namespace fs = std::filesystem;

    auto conn = pool.acquire();
    conn->exec(R"SQL(
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version    TEXT        PRIMARY KEY,
            applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
    )SQL");

    std::vector<fs::path> files;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.is_regular_file() && entry.path().extension() == ".sql") {
            files.push_back(entry.path());
        }
    }
    std::sort(files.begin(), files.end());

    std::vector<std::string> applied;
    for (const auto& path : files) {
        const std::string version = path.filename().string();
        auto check = conn->exec_params(
            "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)",
            {version});
        if (check.rows() > 0 && check.get_string(0, 0) == "t") {
            continue;
        }

        std::ifstream ifs(path);
        if (!ifs.is_open()) {
            throw PgError("failed to open migration file: " + path.string());
        }
        std::ostringstream buffer;
        buffer << ifs.rdbuf();

        Transaction tx(*conn);
        conn->exec(buffer.str());
        conn->exec_params("INSERT INTO schema_migrations (version) VALUES ($1)", {version});
        tx.commit();
        applied.push_back(version);
    }
    return applied;
}

}  // namespace chronoqueue::db
