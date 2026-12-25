#pragma once

#include <chrono>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <nlohmann/json.hpp>
#include <sstream>
#include <string>
#include <string_view>

namespace chronoqueue::util {

enum class LogLevel {
    Debug = 0,
    Info = 1,
    Warn = 2,
    Error = 3,
    Silent = 4,
};

inline LogLevel parse_log_level(std::string_view s) {
    if (s == "debug" || s == "DEBUG") return LogLevel::Debug;
    if (s == "warn" || s == "WARN") return LogLevel::Warn;
    if (s == "error" || s == "ERROR") return LogLevel::Error;
    if (s == "silent" || s == "SILENT") return LogLevel::Silent;
    return LogLevel::Info;
}

inline std::string_view level_name(LogLevel lvl) {
    switch (lvl) {
        case LogLevel::Debug:
            return "debug";
        case LogLevel::Info:
            return "info";
        case LogLevel::Warn:
            return "warn";
        case LogLevel::Error:
            return "error";
        default:
            return "silent";
    }
}

inline std::string iso8601_utc_now() {
    using namespace std::chrono;
    const auto now = system_clock::now();
    const auto secs = system_clock::to_time_t(now);
    const auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;
    std::tm tm_utc{};
#if defined(_WIN32)
    gmtime_s(&tm_utc, &secs);
#else
    gmtime_r(&secs, &tm_utc);
#endif
    std::ostringstream oss;
    oss << std::put_time(&tm_utc, "%Y-%m-%dT%H:%M:%S")
        << '.' << std::setw(3) << std::setfill('0') << ms.count() << 'Z';
    return oss.str();
}

// Thread-safe structured JSON logger (slog-equivalent).
class Logger {
public:
    explicit Logger(LogLevel level = LogLevel::Info, std::ostream& out = std::cout)
        : level_(level), out_(out) {}

    void set_level(LogLevel lvl) {
        std::lock_guard lock(mu_);
        level_ = lvl;
    }

    LogLevel level() const {
        std::lock_guard lock(mu_);
        return level_;
    }

    void log(LogLevel lvl, std::string_view msg, const nlohmann::json& fields = nlohmann::json::object()) {
        std::lock_guard lock(mu_);
        if (lvl < level_ || level_ == LogLevel::Silent) {
            return;
        }
        nlohmann::json entry = nlohmann::json::object();
        entry["time"] = iso8601_utc_now();
        entry["level"] = level_name(lvl);
        entry["msg"] = msg;
        if (fields.is_object()) {
            for (const auto& [k, v] : fields.items()) {
                entry[k] = v;
            }
        }
        out_ << entry.dump() << '\n';
        out_.flush();
    }

    void debug(std::string_view msg, const nlohmann::json& fields = nlohmann::json::object()) {
        log(LogLevel::Debug, msg, fields);
    }
    void info(std::string_view msg, const nlohmann::json& fields = nlohmann::json::object()) {
        log(LogLevel::Info, msg, fields);
    }
    void warn(std::string_view msg, const nlohmann::json& fields = nlohmann::json::object()) {
        log(LogLevel::Warn, msg, fields);
    }
    void error(std::string_view msg, const nlohmann::json& fields = nlohmann::json::object()) {
        log(LogLevel::Error, msg, fields);
    }

private:
    mutable std::mutex mu_;
    LogLevel level_;
    std::ostream& out_;
};

}  // namespace chronoqueue::util
