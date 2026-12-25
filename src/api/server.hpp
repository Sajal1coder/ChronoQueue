#pragma once

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <queue>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "api/router.hpp"
#include "util/logger.hpp"

namespace chronoqueue::api {

// Minimal, zero-dependency multi-threaded POSIX HTTP/1.1 server with bounded worker threads
// and clean SIGTERM shutdown.
class HttpServer {
public:
    HttpServer(
        std::string host,
        int port,
        const Router& router,
        std::shared_ptr<util::Logger> logger,
        int worker_threads = 16);

    ~HttpServer();

    HttpServer(const HttpServer&) = delete;
    HttpServer& operator=(const HttpServer&) = delete;

    // Blocks until stop is requested and all active HTTP requests finish.
    void serve(std::stop_token stop);

private:
    void worker_loop();
    void handle_client(int client_fd);
    static const char* reason_phrase(int status);

    std::string host_;
    int port_;
    const Router& router_;
    std::shared_ptr<util::Logger> logger_;
    int worker_threads_;

    int listen_fd_ = -1;
    std::mutex q_mu_;
    std::condition_variable q_cv_;
    std::queue<int> client_fds_;
    bool stopping_ = false;
};

}  // namespace chronoqueue::api
