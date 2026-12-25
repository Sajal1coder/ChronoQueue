#pragma once

#include <string>
#include <vector>

#include "db/pool.hpp"

namespace chronoqueue::db {

// Reads .sql files from dir in lexical order and applies any unapplied migrations
// inside individual PostgreSQL transactions, tracked in schema_migrations.
std::vector<std::string> apply_migrations(ConnectionPool& pool, const std::string& dir);

}  // namespace chronoqueue::db
