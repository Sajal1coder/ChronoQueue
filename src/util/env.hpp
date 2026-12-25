#pragma once

#include <chrono>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <string_view>

namespace chronoqueue::util {

inline std::string env_or(const char* key, std::string_view def) {
    if (const char* v = std::getenv(key); v != nullptr && *v != '\0') {
        return std::string(v);
    }
    return std::string(def);
}

inline int env_int(const char* key, int def) {
    if (const char* v = std::getenv(key); v != nullptr && *v != '\0') {
        try {
            return std::stoi(v);
        } catch (...) {
            return def;
        }
    }
    return def;
}

inline bool env_bool(const char* key, bool def) {
    if (const char* v = std::getenv(key); v != nullptr && *v != '\0') {
        std::string_view s(v);
        if (s == "true" || s == "1" || s == "yes" || s == "on") return true;
        if (s == "false" || s == "0" || s == "no" || s == "off") return false;
    }
    return def;
}

// Parses durations like "25ms", "3s", "1500ms", "2m", "1h" into milliseconds.
inline std::chrono::milliseconds parse_duration(std::string_view s) {
    if (s.empty()) {
        throw std::invalid_argument("empty duration");
    }
    size_t idx = 0;
    while (idx < s.size() && ((s[idx] >= '0' && s[idx] <= '9') || s[idx] == '.')) {
        ++idx;
    }
    if (idx == 0) {
        throw std::invalid_argument("invalid duration: " + std::string(s));
    }
    double val = std::stod(std::string(s.substr(0, idx)));
    std::string_view unit = s.substr(idx);
    if (unit == "ms" || unit.empty()) {
        return std::chrono::milliseconds(static_cast<int64_t>(val));
    }
    if (unit == "s") {
        return std::chrono::milliseconds(static_cast<int64_t>(val * 1000.0));
    }
    if (unit == "m") {
        return std::chrono::milliseconds(static_cast<int64_t>(val * 60000.0));
    }
    if (unit == "h") {
        return std::chrono::milliseconds(static_cast<int64_t>(val * 3600000.0));
    }
    throw std::invalid_argument("unsupported duration unit: " + std::string(unit));
}

inline std::chrono::milliseconds env_duration(const char* key, std::chrono::milliseconds def) {
    if (const char* v = std::getenv(key); v != nullptr && *v != '\0') {
        try {
            return parse_duration(v);
        } catch (...) {
            return def;
        }
    }
    return def;
}

}  // namespace chronoqueue::util
