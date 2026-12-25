#include "queue/backoff.hpp"

#include <algorithm>
#include <cmath>
#include <random>

#include "queue/types.hpp"
#include "util/uuid.hpp"

namespace chronoqueue::queue {

namespace {

std::string trim(std::string s) {
    auto not_space = [](unsigned char ch) { return !std::isspace(ch); };
    s.erase(s.begin(), std::find_if(s.begin(), s.end(), not_space));
    s.erase(std::find_if(s.rbegin(), s.rend(), not_space).base(), s.end());
    return s;
}

}  // namespace

EnqueueRequest normalize_and_validate(EnqueueRequest req) {
    req.job_type = trim(req.job_type);
    if (req.job_type.empty()) {
        throw InvalidJobError("queue: job_type is required");
    }
    req.idempotency_key = trim(req.idempotency_key);
    req.id = trim(req.id);
    if (req.id.empty()) {
        req.id = util::generate_uuid_v4();
    } else if (!util::is_valid_uuid(req.id)) {
        throw InvalidJobError("queue: id must be a valid UUID");
    }
    if (req.max_attempts <= 0) {
        req.max_attempts = kDefaultMaxAttempts;
    }
    if (req.payload.is_null()) {
        req.payload = nlohmann::json::object();
    }
    return req;
}

std::chrono::milliseconds calculate_backoff_deterministic(
    int attempt,
    const BackoffConfig& cfg,
    double jitter_fraction) {
    const int safe_attempt = std::clamp(attempt, 0, 30);
    const auto base = cfg.base.count() > 0 ? cfg.base : std::chrono::milliseconds{250};
    auto max_delay = cfg.max.count() > 0 ? cfg.max : std::chrono::milliseconds{30000};
    if (max_delay < base) {
        max_delay = base;
    }

    double scaled = static_cast<double>(base.count()) * std::pow(2.0, static_cast<double>(safe_attempt));
    if (scaled > static_cast<double>(max_delay.count())) {
        scaled = static_cast<double>(max_delay.count());
    }
    auto delay = std::chrono::milliseconds(static_cast<int64_t>(scaled));

    if (cfg.jitter.count() > 0) {
        const double frac = std::clamp(jitter_fraction, 0.0, 1.0);
        delay += std::chrono::milliseconds(static_cast<int64_t>(static_cast<double>(cfg.jitter.count()) * frac));
    }
    return delay;
}

std::chrono::milliseconds calculate_backoff(int attempt, const BackoffConfig& cfg) {
    if (cfg.jitter.count() <= 0) {
        return calculate_backoff_deterministic(attempt, cfg, 0.0);
    }
    thread_local std::mt19937_64 rng(std::random_device{}());
    std::uniform_real_distribution<double> dist(0.0, 1.0);
    return calculate_backoff_deterministic(attempt, cfg, dist(rng));
}

}  // namespace chronoqueue::queue
