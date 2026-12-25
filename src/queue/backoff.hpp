#pragma once

#include <chrono>

namespace chronoqueue::queue {

struct BackoffConfig {
    std::chrono::milliseconds base{250};
    std::chrono::milliseconds max{30000};
    std::chrono::milliseconds jitter{250};
};

// Computes min(base * 2^attempt, max) + uniform(0, jitter).
std::chrono::milliseconds calculate_backoff(int attempt, const BackoffConfig& cfg);

// Deterministic variant used by unit tests (jitter_fraction clamped to [0, 1]).
std::chrono::milliseconds calculate_backoff_deterministic(
    int attempt,
    const BackoffConfig& cfg,
    double jitter_fraction);

}  // namespace chronoqueue::queue
