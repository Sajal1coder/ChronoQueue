#pragma once

#include <functional>
#include <memory>
#include <string>

#include "metrics/registry.hpp"
#include "queue/types.hpp"
#include "util/logger.hpp"

namespace chronoqueue::api {

inline constexpr size_t kMaxBatchSize = 10000;

struct HttpRequest {
    std::string method;
    std::string path;
    std::string body;
};

struct HttpResponse {
    int status = 200;
    std::string content_type = "application/json";
    std::string body;

    static HttpResponse json(int code, const nlohmann::json& payload) {
        return HttpResponse{code, "application/json", payload.dump() + "\n"};
    }
    static HttpResponse error(int code, const std::string& msg) {
        return json(code, {{"error", msg}});
    }
};

// Transport-independent HTTP router (directly unit-testable without opening sockets).
class Router {
public:
    using ReadinessFn = std::function<bool()>;

    Router(
        queue::Store& store,
        std::shared_ptr<metrics::Registry> metrics,
        std::shared_ptr<util::Logger> logger,
        ReadinessFn ready_fn = {});

    HttpResponse dispatch(const HttpRequest& req) const;

private:
    HttpResponse handle_enqueue(const HttpRequest& req) const;
    HttpResponse handle_enqueue_batch(const HttpRequest& req) const;
    HttpResponse handle_get_job(const std::string& id) const;
    HttpResponse handle_stats() const;
    HttpResponse handle_healthz() const;
    HttpResponse handle_readyz() const;
    HttpResponse handle_metrics() const;

    static queue::EnqueueRequest parse_enqueue_json(const nlohmann::json& j);

    queue::Store& store_;
    std::shared_ptr<metrics::Registry> metrics_;
    std::shared_ptr<util::Logger> logger_;
    ReadinessFn ready_fn_;
};

}  // namespace chronoqueue::api
