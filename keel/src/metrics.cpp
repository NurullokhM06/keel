#include "metrics.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdio>
#include <cstring>
#include <sstream>

namespace metrics {

void Histogram::observe(double seconds) {
  size_t index = 0;
  while (index < kBounds.size() && seconds > kBounds[index]) index++;
  buckets_[index].fetch_add(1, std::memory_order_relaxed);
  count_.fetch_add(1, std::memory_order_relaxed);
  sum_micros_.fetch_add(static_cast<uint64_t>(seconds * 1e6), std::memory_order_relaxed);
}

void Histogram::render(std::string* out, const std::string& name, const std::string& labels) const {
  const std::string sep = labels.empty() ? "" : labels + ",";
  uint64_t cumulative = 0;
  char line[256];
  for (size_t i = 0; i < kBounds.size(); i++) {
    cumulative += buckets_[i].load(std::memory_order_relaxed);
    std::snprintf(line, sizeof(line), "%s_bucket{%sle=\"%g\"} %llu\n",
                  name.c_str(), sep.c_str(), kBounds[i], static_cast<unsigned long long>(cumulative));
    *out += line;
  }
  cumulative += buckets_[kBounds.size()].load(std::memory_order_relaxed);
  const std::string braces = labels.empty() ? "" : "{" + labels + "}";
  std::snprintf(line, sizeof(line), "%s_bucket{%sle=\"+Inf\"} %llu\n%s_sum%s %.6f\n%s_count%s %llu\n",
                name.c_str(), sep.c_str(), static_cast<unsigned long long>(cumulative),
                name.c_str(), braces.c_str(), sum_micros_.load() / 1e6,
                name.c_str(), braces.c_str(), static_cast<unsigned long long>(count_.load()));
  *out += line;
}

Counter& Registry::counter(const std::string& name, const std::string& help, const std::string& labels) {
  std::lock_guard<std::mutex> guard(mutex_);
  Family& family = families_[name];
  family.help = help;
  family.type = "counter";
  auto& slot = family.counters[labels];
  if (!slot) slot = std::make_unique<Counter>();
  return *slot;
}

Histogram& Registry::histogram(const std::string& name, const std::string& help, const std::string& labels) {
  std::lock_guard<std::mutex> guard(mutex_);
  Family& family = families_[name];
  family.help = help;
  family.type = "histogram";
  auto& slot = family.histograms[labels];
  if (!slot) slot = std::make_unique<Histogram>();
  return *slot;
}

void Registry::gauge(const std::string& name, const std::string& help, std::function<double()> read) {
  std::lock_guard<std::mutex> guard(mutex_);
  Family& family = families_[name];
  family.help = help;
  family.type = "gauge";
  family.gauge = std::move(read);
}

std::string Registry::render() const {
  std::lock_guard<std::mutex> guard(mutex_);
  std::string out;
  for (const auto& [name, family] : families_) {
    out += "# HELP " + name + " " + family.help + "\n";
    out += "# TYPE " + name + " " + family.type + "\n";
    for (const auto& [labels, counter] : family.counters) {
      out += name + (labels.empty() ? "" : "{" + labels + "}") + " " + std::to_string(counter->value()) + "\n";
    }
    for (const auto& [labels, histogram] : family.histograms) {
      histogram->render(&out, name, labels);
    }
    if (family.gauge) {
      std::ostringstream value;
      value << family.gauge();
      out += name + " " + value.str() + "\n";
    }
  }
  return out;
}

HttpServer::HttpServer(Registry* registry, int port, std::function<bool()> healthy)
    : registry_(registry), port_(port), healthy_(std::move(healthy)) {}

HttpServer::~HttpServer() { stop(); }

bool HttpServer::start(std::string* error) {
  listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd_ < 0) {
    *error = std::strerror(errno);
    return false;
  }
  int one = 1;
  ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_ANY);
  address.sin_port = htons(static_cast<uint16_t>(port_));
  if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0
      || ::listen(listen_fd_, 16) < 0) {
    *error = std::strerror(errno);
    ::close(listen_fd_);
    listen_fd_ = -1;
    return false;
  }

  running_ = true;
  thread_ = std::thread([this]() { loop(); });
  return true;
}

void HttpServer::stop() {
  if (!running_.exchange(false)) return;
  if (thread_.joinable()) thread_.join();
  if (listen_fd_ >= 0) ::close(listen_fd_);
  listen_fd_ = -1;
}

void HttpServer::loop() {
  while (running_) {
    pollfd fd{listen_fd_, POLLIN, 0};
    if (::poll(&fd, 1, 200) <= 0) continue;

    int client = ::accept(listen_fd_, nullptr, nullptr);
    if (client < 0) continue;

    timeval timeout{1, 0};
    ::setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    char buffer[1024];
    ssize_t received = ::recv(client, buffer, sizeof(buffer) - 1, 0);
    buffer[received > 0 ? received : 0] = '\0';
    const std::string request(buffer);

    std::string status = "200 OK";
    std::string body;
    if (request.rfind("GET /metrics", 0) == 0) {
      body = registry_->render();
    } else if (request.rfind("GET /healthz", 0) == 0) {
      const bool ok = healthy_ ? healthy_() : true;
      status = ok ? "200 OK" : "503 Service Unavailable";
      body = ok ? "ok\n" : "redis unavailable\n";
    } else {
      status = "404 Not Found";
      body = "not found\n";
    }

    std::string response = "HTTP/1.1 " + status
        + "\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: " + std::to_string(body.size())
        + "\r\nConnection: close\r\n\r\n" + body;
    size_t sent = 0;
    while (sent < response.size()) {
      ssize_t n = ::send(client, response.data() + sent, response.size() - sent, MSG_NOSIGNAL);
      if (n <= 0) break;
      sent += static_cast<size_t>(n);
    }
    ::close(client);
  }
}

}  // namespace metrics
