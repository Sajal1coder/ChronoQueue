#include "api/server.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstring>
#include <sstream>
#include <stdexcept>

namespace chronoqueue::api {

namespace {

constexpr size_t kMaxHeaderBytes = 64 * 1024;
constexpr size_t kMaxBodyBytes = 32 * 1024 * 1024;

std::string to_lower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    return s;
}

bool send_all(int fd, const std::string& data) {
    size_t sent = 0;
    while (sent < data.size()) {
        ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        sent += static_cast<size_t>(n);
    }
    return true;
}

bool read_http_request(int fd, HttpRequest& out, std::string& err_msg) {
    std::string buffer;
    buffer.reserve(4096);
    char chunk[8192];
    size_t header_end = std::string::npos;

    while (header_end == std::string::npos) {
        ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
        if (n <= 0) {
            err_msg = "connection closed before headers completed";
            return false;
        }
        buffer.append(chunk, static_cast<size_t>(n));
        header_end = buffer.find("\r\n\r\n");
        if (buffer.size() > kMaxHeaderBytes && header_end == std::string::npos) {
            err_msg = "HTTP headers exceed limit";
            return false;
        }
    }

    const std::string header_block = buffer.substr(0, header_end);
    std::string body = buffer.substr(header_end + 4);

    std::istringstream iss(header_block);
    std::string request_line;
    if (!std::getline(iss, request_line)) {
        err_msg = "missing request line";
        return false;
    }
    if (!request_line.empty() && request_line.back() == '\r') {
        request_line.pop_back();
    }

    std::istringstream rl(request_line);
    std::string version;
    if (!(rl >> out.method >> out.path >> version)) {
        err_msg = "malformed HTTP request line";
        return false;
    }

    size_t content_length = 0;
    std::string line;
    while (std::getline(iss, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        const size_t colon = line.find(':');
        if (colon == std::string::npos) continue;
        std::string key = to_lower(line.substr(0, colon));
        std::string val = line.substr(colon + 1);
        val.erase(val.begin(), std::find_if(val.begin(), val.end(), [](unsigned char c) {
            return !std::isspace(c);
        }));
        if (key == "content-length") {
            try {
                content_length = std::stoull(val);
            } catch (...) {
                err_msg = "invalid Content-Length header";
                return false;
            }
            if (content_length > kMaxBodyBytes) {
                err_msg = "request body exceeds maximum allowed size";
                return false;
            }
        }
    }

    while (body.size() < content_length) {
        const size_t remaining = content_length - body.size();
        const size_t to_read = std::min(remaining, sizeof(chunk));
        ssize_t n = ::recv(fd, chunk, to_read, 0);
        if (n <= 0) {
            err_msg = "connection closed before full body received";
            return false;
        }
        body.append(chunk, static_cast<size_t>(n));
    }

    if (body.size() > content_length) {
        body.resize(content_length);
    }
    out.body = std::move(body);
    return true;
}

}  // namespace

HttpServer::HttpServer(
    std::string host,
    int port,
    const Router& router,
    std::shared_ptr<util::Logger> logger,
    int worker_threads)
    : host_(std::move(host)),
      port_(port),
      router_(router),
      logger_(logger ? std::move(logger) : std::make_shared<util::Logger>()),
      worker_threads_(std::max(1, worker_threads)) {}

HttpServer::~HttpServer() {
    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
}

const char* HttpServer::reason_phrase(int status) {
    switch (status) {
        case 200: return "OK";
        case 201: return "Created";
        case 400: return "Bad Request";
        case 404: return "Not Found";
        case 413: return "Payload Too Large";
        case 500: return "Internal Server Error";
        case 503: return "Service Unavailable";
        default: return "OK";
    }
}

void HttpServer::serve(std::stop_token stop) {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        throw std::runtime_error(std::string("socket() failed: ") + std::strerror(errno));
    }

    int opt = 1;
    ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port_));
    if (host_.empty() || host_ == "0.0.0.0") {
        addr.sin_addr.s_addr = INADDR_ANY;
    } else if (::inet_pton(AF_INET, host_.c_str(), &addr.sin_addr) != 1) {
        addr.sin_addr.s_addr = INADDR_ANY;
    }

    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::string err = std::strerror(errno);
        ::close(listen_fd_);
        listen_fd_ = -1;
        throw std::runtime_error("bind() failed: " + err);
    }

    if (::listen(listen_fd_, 128) < 0) {
        std::string err = std::strerror(errno);
        ::close(listen_fd_);
        listen_fd_ = -1;
        throw std::runtime_error("listen() failed: " + err);
    }

    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(worker_threads_));
    for (int i = 0; i < worker_threads_; ++i) {
        workers.emplace_back([this]() { worker_loop(); });
    }

    logger_->info("ChronoQueue HTTP API server listening", {
        {"host", host_},
        {"port", port_},
        {"http_threads", worker_threads_},
    });

    while (!stop.stop_requested()) {
        pollfd pfd{};
        pfd.fd = listen_fd_;
        pfd.events = POLLIN;
        int rc = ::poll(&pfd, 1, 200);
        if (rc < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (rc == 0) continue;

        sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);
        int client_fd = ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&client_addr), &client_len);
        if (client_fd < 0) {
            if (errno == EINTR || errno == EAGAIN) continue;
            continue;
        }

        {
            std::lock_guard lock(q_mu_);
            client_fds_.push(client_fd);
        }
        q_cv_.notify_one();
    }

    logger_->info("shutting down HTTP API server");
    ::close(listen_fd_);
    listen_fd_ = -1;

    {
        std::lock_guard lock(q_mu_);
        stopping_ = true;
    }
    q_cv_.notify_all();

    for (auto& t : workers) {
        if (t.joinable()) t.join();
    }
    logger_->info("HTTP API server stopped cleanly");
}

void HttpServer::worker_loop() {
    while (true) {
        int fd = -1;
        {
            std::unique_lock lock(q_mu_);
            q_cv_.wait(lock, [this]() { return !client_fds_.empty() || stopping_; });
            if (client_fds_.empty()) {
                return;
            }
            fd = client_fds_.front();
            client_fds_.pop();
        }
        handle_client(fd);
        ::close(fd);
    }
}

void HttpServer::handle_client(int client_fd) {
    timeval tv{};
    tv.tv_sec = 30;
    tv.tv_usec = 0;
    ::setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(client_fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    HttpRequest req;
    std::string parse_err;
    HttpResponse resp;
    if (!read_http_request(client_fd, req, parse_err)) {
        resp = HttpResponse::error(400, parse_err);
    } else {
        resp = router_.dispatch(req);
    }

    std::ostringstream oss;
    oss << "HTTP/1.1 " << resp.status << ' ' << reason_phrase(resp.status) << "\r\n"
        << "Content-Type: " << resp.content_type << "\r\n"
        << "Content-Length: " << resp.body.size() << "\r\n"
        << "Connection: close\r\n"
        << "\r\n"
        << resp.body;

    (void)send_all(client_fd, oss.str());
}

}  // namespace chronoqueue::api
