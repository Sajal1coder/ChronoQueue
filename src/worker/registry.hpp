#pragma once

#include <functional>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <unordered_map>

#include "queue/types.hpp"

namespace chronoqueue::worker {

// Handler function invoked for a claimed job.
// Returning std::nullopt signals success; returning a string records a failure message.
// Implementations must observe stop_token promptly to abort work on lease loss.
using HandlerFunc = std::function<std::optional<std::string>(std::stop_token, const queue::Job&)>;

// Thread-safe job_type -> HandlerFunc registry.
class Registry {
public:
    Registry() = default;
    Registry(Registry&& other) noexcept;
    Registry& operator=(Registry&& other) noexcept;
    Registry(const Registry&) = delete;
    Registry& operator=(const Registry&) = delete;

    void register_handler(std::string job_type, HandlerFunc fn);
    std::optional<HandlerFunc> lookup(const std::string& job_type) const;

    // Pre-populated built-in handlers:
    //   noop, echo, simulate_work, fail_always, fail_until_attempt
    static Registry create_default();

private:
    mutable std::mutex mu_;
    std::unordered_map<std::string, HandlerFunc> handlers_;
};

}  // namespace chronoqueue::worker
