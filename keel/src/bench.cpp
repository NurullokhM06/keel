// Load generator: submits N small tasks, drains them with K in-process worker
// threads, and reports throughput plus per-RPC latency percentiles.
//
//   keel_bench <coordinator_addr> [--workers K] [--tasks N]
//                   [--chunks-per-task C] [--chunk-size S] [--json]

#include "keel.grpc.pb.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct Samples {
  std::mutex mutex;
  std::vector<double> micros;

  void add(double value) {
    std::lock_guard<std::mutex> guard(mutex);
    micros.push_back(value);
  }

  double percentile(double p) {
    std::lock_guard<std::mutex> guard(mutex);
    if (micros.empty()) return 0;
    std::vector<double> sorted = micros;
    std::sort(sorted.begin(), sorted.end());
    size_t index = static_cast<size_t>(p * static_cast<double>(sorted.size() - 1));
    return sorted[index];
  }

  size_t count() {
    std::lock_guard<std::mutex> guard(mutex);
    return micros.size();
  }
};

double elapsedMicros(Clock::time_point start) {
  return std::chrono::duration<double, std::micro>(Clock::now() - start).count();
}

bool isPrime(int64_t value) {
  if (value < 2) return false;
  if (value % 2 == 0) return value == 2;
  for (int64_t i = 3; i <= value / i; i += 2) {
    if (value % i == 0) return false;
  }
  return true;
}

std::unique_ptr<keel::KeelService::Stub> makeStub(const std::string& address) {
  grpc::ChannelArguments args;
  // A distinct channel per thread so threads don't share one HTTP/2 connection.
  args.SetInt("grpc.use_local_subchannel_pool", 1);
  auto channel = grpc::CreateCustomChannel(address, grpc::InsecureChannelCredentials(), args);
  return keel::KeelService::NewStub(channel);
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 2) {
    std::cerr << "usage: keel_bench <coordinator_addr> [--workers K] [--tasks N] "
                 "[--chunks-per-task C] [--chunk-size S] [--json]\n";
    return 1;
  }

  // Comma-separated coordinators; thread t talks to coordinator t % n.
  std::vector<std::string> addresses;
  {
    std::stringstream stream(argv[1]);
    std::string part;
    while (std::getline(stream, part, ',')) if (!part.empty()) addresses.push_back(part);
  }
  if (addresses.empty()) return 1;
  const std::string address = addresses[0];
  int workers = 4;
  int tasks = 2000;
  int chunks_per_task = 4;
  int chunk_size = 250;
  bool json = false;

  for (int i = 2; i < argc; i++) {
    std::string arg = argv[i];
    if (arg == "--workers" && i + 1 < argc) workers = std::stoi(argv[++i]);
    else if (arg == "--tasks" && i + 1 < argc) tasks = std::stoi(argv[++i]);
    else if (arg == "--chunks-per-task" && i + 1 < argc) chunks_per_task = std::stoi(argv[++i]);
    else if (arg == "--chunk-size" && i + 1 < argc) chunk_size = std::stoi(argv[++i]);
    else if (arg == "--json") json = true;
    else {
      std::cerr << "unknown argument " << arg << "\n";
      return 1;
    }
  }

  {
    auto stub = makeStub(address);
    grpc::ClientContext context;
    keel::ClearTasksRequest request;
    keel::BasicReply reply;
    grpc::Status status = stub->ClearTasks(&context, request, &reply);
    if (!status.ok()) {
      std::cerr << "coordinator unreachable: " << status.error_message() << "\n";
      return 1;
    }
  }

  Samples submit_latency;
  Samples lease_latency;
  Samples checkpoint_latency;
  Samples complete_latency;

  // Phase 1: submit.
  const int64_t span = static_cast<int64_t>(chunks_per_task) * chunk_size;
  std::atomic<int> next_submit(0);
  auto submit_start = Clock::now();
  {
    std::vector<std::thread> threads;
    for (int t = 0; t < std::max(1, workers); t++) {
      threads.emplace_back([&, t]() {
        auto stub = makeStub(addresses[t % addresses.size()]);
        while (true) {
          int i = next_submit.fetch_add(1);
          if (i >= tasks) return;
          grpc::ClientContext context;
          keel::SubmitTaskRequest request;
          keel::SubmitTaskReply reply;
          request.set_name("bench-" + std::to_string(i));
          request.set_kind(keel::PRIME_COUNT);
          request.set_range_start(1 + static_cast<int64_t>(i) * span);
          request.set_range_end(static_cast<int64_t>(i + 1) * span);
          request.set_chunk_size(chunk_size);
          request.set_priority(1 + (i % 5));
          request.set_max_attempts(3);
          auto start = Clock::now();
          grpc::Status status = stub->SubmitTask(&context, request, &reply);
          if (status.ok() && reply.ok()) submit_latency.add(elapsedMicros(start));
        }
      });
    }
    for (auto& thread : threads) thread.join();
  }
  const double submit_seconds = elapsedMicros(submit_start) / 1e6;

  // Phase 2: drain with K worker threads.
  std::atomic<int> completed(0);
  std::atomic<int> errors(0);
  auto drain_start = Clock::now();
  {
    std::vector<std::thread> threads;
    for (int t = 0; t < workers; t++) {
      threads.emplace_back([&, t]() {
        auto stub = makeStub(addresses[t % addresses.size()]);
        const std::string worker_id = "bench-worker-" + std::to_string(t);
        int empty_polls = 0;
        while (completed.load() < tasks && empty_polls < 50) {
          keel::LeaseTaskReply lease;
          {
            grpc::ClientContext context;
            keel::LeaseTaskRequest request;
            request.set_worker_id(worker_id);
            auto start = Clock::now();
            grpc::Status status = stub->LeaseTask(&context, request, &lease);
            if (!status.ok()) {
              errors++;
              continue;
            }
            lease_latency.add(elapsedMicros(start));
          }
          if (!lease.found()) {
            empty_polls++;
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
            continue;
          }
          empty_polls = 0;

          const keel::Task& task = lease.task();
          int64_t cursor = std::max(task.checkpoint(), task.range_start());
          int64_t result = task.result();
          bool lost = false;
          while (cursor <= task.range_end()) {
            int64_t chunk_end = std::min<int64_t>(task.range_end(), cursor + task.chunk_size() - 1);
            for (int64_t v = cursor; v <= chunk_end; v++) result += isPrime(v) ? 1 : 0;

            grpc::ClientContext context;
            keel::CheckpointRequest request;
            keel::BasicReply reply;
            request.set_task_id(task.id());
            request.set_worker_id(worker_id);
#ifndef BENCH_LEGACY
            request.set_lease_token(task.lease_token());
            request.set_expected_checkpoint(cursor);
#endif
            request.set_checkpoint(chunk_end + 1);
            request.set_partial_result(result);
            request.set_progress_percent(static_cast<int>(
                ((chunk_end + 1 - task.range_start()) * 100) / (task.range_end() - task.range_start() + 1)));
            auto start = Clock::now();
            grpc::Status status = stub->Checkpoint(&context, request, &reply);
            if (!status.ok() || !reply.ok()) {
              errors++;
              lost = true;
              break;
            }
            checkpoint_latency.add(elapsedMicros(start));
            cursor = chunk_end + 1;
          }
          if (lost) continue;

          grpc::ClientContext context;
          keel::CompleteTaskRequest request;
          keel::BasicReply reply;
          request.set_task_id(task.id());
          request.set_worker_id(worker_id);
#ifndef BENCH_LEGACY
          request.set_lease_token(task.lease_token());
#endif
          request.set_success(true);
          request.set_result(result);
          auto start = Clock::now();
          grpc::Status status = stub->CompleteTask(&context, request, &reply);
          if (status.ok() && reply.ok()) {
            complete_latency.add(elapsedMicros(start));
            completed++;
          } else {
            errors++;
          }
        }
      });
    }
    for (auto& thread : threads) thread.join();
  }
  const double drain_seconds = elapsedMicros(drain_start) / 1e6;

  const double tasks_per_sec = completed.load() / drain_seconds;
  const double rpcs = static_cast<double>(lease_latency.count() + checkpoint_latency.count()
                                          + complete_latency.count());

  if (json) {
    std::printf(
        "{\"coordinators\":%zu,\"workers\":%d,\"tasks\":%d,\"completed\":%d,\"errors\":%d,"
        "\"submit_per_sec\":%.1f,\"tasks_per_sec\":%.1f,\"rpcs_per_sec\":%.1f,"
        "\"submit_p50_us\":%.0f,\"submit_p99_us\":%.0f,"
        "\"lease_p50_us\":%.0f,\"lease_p99_us\":%.0f,"
        "\"checkpoint_p50_us\":%.0f,\"checkpoint_p99_us\":%.0f,"
        "\"complete_p50_us\":%.0f,\"complete_p99_us\":%.0f}\n",
        addresses.size(), workers, tasks, completed.load(), errors.load(),
        tasks / submit_seconds, tasks_per_sec, rpcs / drain_seconds,
        submit_latency.percentile(0.5), submit_latency.percentile(0.99),
        lease_latency.percentile(0.5), lease_latency.percentile(0.99),
        checkpoint_latency.percentile(0.5), checkpoint_latency.percentile(0.99),
        complete_latency.percentile(0.5), complete_latency.percentile(0.99));
    return completed.load() == tasks ? 0 : 1;
  }

  std::printf("workers=%d tasks=%d completed=%d errors=%d\n", workers, tasks, completed.load(), errors.load());
  std::printf("submit:      %8.1f tasks/s   p50 %6.0f us   p99 %6.0f us\n",
              tasks / submit_seconds, submit_latency.percentile(0.5), submit_latency.percentile(0.99));
  std::printf("drain:       %8.1f tasks/s   %8.1f RPC/s\n", tasks_per_sec, rpcs / drain_seconds);
  std::printf("lease:       p50 %6.0f us   p99 %6.0f us\n", lease_latency.percentile(0.5), lease_latency.percentile(0.99));
  std::printf("checkpoint:  p50 %6.0f us   p99 %6.0f us\n", checkpoint_latency.percentile(0.5), checkpoint_latency.percentile(0.99));
  std::printf("complete:    p50 %6.0f us   p99 %6.0f us\n", complete_latency.percentile(0.5), complete_latency.percentile(0.99));
  return completed.load() == tasks ? 0 : 1;
}
