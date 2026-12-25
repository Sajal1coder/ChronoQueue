#include "worker/registry.hpp"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <random>

namespace chronoqueue::worker {

namespace {

// Interruptible sleep that wakes immediately when stop_token is requested.
bool sleep_interruptible(std::stop_token st, std::chrono::milliseconds duration) {
    if (st.stop_requested()) return false;
    std::mutex mu;
    std::condition_variable_any cv;
    std::unique_lock lock(mu);
    const bool stopped = cv.wait_for(lock, st, duration, [&st]() { return st.stop_requested(); });
    return !stopped;
}

std::optional<std::string> simulate_work_handler(std::stop_token st, const queue::Job& job) {
    int delay_ms = 0;
    int min_ms = 20;
    int max_ms = 120;

    if (job.payload.is_object()) {
        if (job.payload.contains("sleep_ms") && job.payload["sleep_ms"].is_number_integer()) {
            delay_ms = job.payload["sleep_ms"].get<int>();
        }
        if (job.payload.contains("min_ms") && job.payload["min_ms"].is_number_integer()) {
            min_ms = job.payload["min_ms"].get<int>();
        }
        if (job.payload.contains("max_ms") && job.payload["max_ms"].is_number_integer()) {
            max_ms = job.payload["max_ms"].get<int>();
        }
    }

    if (delay_ms <= 0) {
        if (min_ms <= 0) min_ms = 1;
        if (max_ms < min_ms) max_ms = min_ms;
        if (max_ms == min_ms) {
            delay_ms = min_ms;
        } else {
            thread_local std::mt19937 rng(std::random_device{}());
            std::uniform_int_distribution<int> dist(min_ms, max_ms);
            delay_ms = dist(rng);
        }
    }

    if (!sleep_interruptible(st, std::chrono::milliseconds(delay_ms))) {
        return std::string("context canceled");
    }
    return std::nullopt;
}

std::optional<std::string> fail_always_handler(std::stop_token, const queue::Job& job) {
    if (job.payload.is_object() && job.payload.contains("reason") && job.payload["reason"].is_string()) {
        return job.payload["reason"].get<std::string>();
    }
    return std::string("simulated permanent handler failure");
}

std::optional<std::string> fail_until_attempt_handler(std::stop_token, const queue::Job& job) {
    int succeed_on = 2;
    if (job.payload.is_object() && job.payload.contains("succeed_on_attempt") &&
        job.payload["succeed_on_attempt"].is_number_integer()) {
        succeed_on = job.payload["succeed_on_attempt"].get<int>();
    }
    if (succeed_on <= 0) succeed_on = 2;
    if (job.attempt_number < succeed_on) {
        return "simulated transient failure on attempt " + std::to_string(job.attempt_number) +
               " (succeeds on " + std::to_string(succeed_on) + ")";
    }
    return std::nullopt;
}

}  // namespace

Registry::Registry(Registry&& other) noexcept {
    std::lock_guard lock(other.mu_);
    handlers_ = std::move(other.handlers_);
}

Registry& Registry::operator=(Registry&& other) noexcept {
    if (this != &other) {
        std::scoped_lock lock(mu_, other.mu_);
        handlers_ = std::move(other.handlers_);
    }
    return *this;
}

void Registry::register_handler(std::string job_type, HandlerFunc fn) {
    std::lock_guard lock(mu_);
    handlers_[std::move(job_type)] = std::move(fn);
}

std::optional<HandlerFunc> Registry::lookup(const std::string& job_type) const {
    std::lock_guard lock(mu_);
    auto it = handlers_.find(job_type);
    if (it == handlers_.end()) return std::nullopt;
    return it->second;
}

Registry Registry::create_default() {
    Registry r;
    r.register_handler("noop", [](std::stop_token, const queue::Job&) -> std::optional<std::string> {
        return std::nullopt;
    });
    r.register_handler("echo", [](std::stop_token, const queue::Job&) -> std::optional<std::string> {
        return std::nullopt;
    });
    r.register_handler("simulate_work", simulate_work_handler);
    r.register_handler("fail_always", fail_always_handler);
    r.register_handler("fail_until_attempt", fail_until_attempt_handler);
    return r;
}

}  // namespace chronoqueue::worker
