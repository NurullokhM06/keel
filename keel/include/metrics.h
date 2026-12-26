#pragma once

// Minimal Prometheus instrumentation: counters, histograms and callback
// gauges rendered in the text exposition format, served by a tiny HTTP
// endpoint. Hand-rolled to avoid pulling prometheus-cpp into the build.

#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace metrics {

class Counter {
public:
  void inc(uint64_t by = 1) { value_.fetch_add(by, std::memory_order_relaxed); }
  uint64_t value() const { return value_.load(std::memory_order_relaxed); }

private:
  std::atomic<uint64_t> value_{0};
};

// Fixed-bucket latency histogram, values in seconds.
class Histogram {
public:
  static constexpr std::array<double, 14> kBounds = {
      0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01,
      0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0};

  void observe(double seconds);
  void render(std::string* out, const std::string& name, const std::string& labels) const;

private:
  std::array<std::atomic<uint64_t>, kBounds.size() + 1> buckets_{};
  std::atomic<uint64_t> count_{0};
  std::atomic<uint64_t> sum_micros_{0};
};

class Registry {
public:
  // Labelled families. `labels` is the rendered label set, e.g. method="Lease".
  Counter& counter(const std::string& name, const std::string& help, const std::string& labels = "");
  Histogram& histogram(const std::string& name, const std::string& help, const std::string& labels = "");
  void gauge(const std::string& name, const std::string& help, std::function<double()> read);

  std::string render() const;

private:
  struct Family {
    std::string help;
    std::string type;
    std::map<std::string, std::unique_ptr<Counter>> counters;
    std::map<std::string, std::unique_ptr<Histogram>> histograms;
    std::function<double()> gauge;
  };

  mutable std::mutex mutex_;
  std::map<std::string, Family> families_;
};

// Serves GET /metrics and GET /healthz on its own thread.
class HttpServer {
public:
  HttpServer(Registry* registry, int port, std::function<bool()> healthy);
  ~HttpServer();
  bool start(std::string* error);
  void stop();

private:
  void loop();

  Registry* registry_;
  int port_;
  std::function<bool()> healthy_;
  int listen_fd_ = -1;
  std::atomic<bool> running_{false};
  std::thread thread_;
};

}  // namespace metrics
