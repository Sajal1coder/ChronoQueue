#pragma once

#include <array>
#include <cctype>
#include <cstdint>
#include <iomanip>
#include <random>
#include <sstream>
#include <string>
#include <string_view>

namespace chronoqueue::util {

// Generates a lowercase RFC 4122 version 4 UUID string.
inline std::string generate_uuid_v4() {
    thread_local std::random_device rd;
    thread_local std::mt19937_64 gen(
        (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd()));

    std::array<uint8_t, 16> bytes{};
    uint64_t hi = gen();
    uint64_t lo = gen();
    for (int i = 0; i < 8; ++i) {
        bytes[i] = static_cast<uint8_t>((hi >> (8 * i)) & 0xFF);
        bytes[i + 8] = static_cast<uint8_t>((lo >> (8 * i)) & 0xFF);
    }

    // Set version (4) and RFC 4122 variant (10xx).
    bytes[6] = static_cast<uint8_t>((bytes[6] & 0x0F) | 0x40);
    bytes[8] = static_cast<uint8_t>((bytes[8] & 0x3F) | 0x80);

    std::ostringstream oss;
    oss << std::hex << std::setfill('0');
    for (size_t i = 0; i < bytes.size(); ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) {
            oss << '-';
        }
        oss << std::setw(2) << static_cast<int>(bytes[i]);
    }
    return oss.str();
}

// Validates canonical 36-character UUID syntax (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx).
inline bool is_valid_uuid(std::string_view s) {
    if (s.size() != 36) {
        return false;
    }
    for (size_t i = 0; i < s.size(); ++i) {
        if (i == 8 || i == 13 || i == 18 || i == 23) {
            if (s[i] != '-') {
                return false;
            }
        } else if (!std::isxdigit(static_cast<unsigned char>(s[i]))) {
            return false;
        }
    }
    return true;
}

}  // namespace chronoqueue::util
