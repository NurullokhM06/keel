// Worker. Leases a task, processes it chunk by chunk, and commits a fenced,
// idempotent checkpoint after every chunk.
//
//   keel_worker <coord_addr[,coord_addr...]> <worker_id>
//                    [--crash-after N] [--fail-after N] [--sleep-ms N] [--once]
//
// Delivery semantics: a chunk may be *executed* more than once (if a worker
// dies mid-chunk), but each chunk's contribution is *committed* exactly once:
// checkpoints are compare-and-set on the previous cursor and fenced by the
// lease token, so retries and zombie workers cannot double-count.

#include "task_print.h"

#include "keel.grpc.pb.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
using Stub = keel::KeelService::Stub;

bool isPrime(int64_t value) {
  if (value < 2) return false;
  if (value % 2 == 0) return value == 2;
  for (int64_t i = 3; i <= value / i; i += 2) {
    if (value % i == 0) return false;
  }
  return true;
}

int progressFor(int64_t next_value, int64_t start, int64_t end) {
  if (end < start) return 100;
  const int64_t total = end - start + 1;
  const int64_t finished = std::max<int64_t>(0, next_value - start);
  return static_cast<int>(std::clamp<int64_t>((finished * 100) / total, 0, 100));
}

std::vector<std::string> splitCommas(const std::string& text) {
  std::vector<std::string> parts;
  std::stringstream stream(text);
  std::string part;
  while (std::getline(stream, part, ',')) {
    if (!part.empty()) parts.push_back(part);
  }
  return parts;
}

bool retryable(const grpc::Status& status) {
  return status.error_code() == grpc::StatusCode::UNAVAILABLE
      || status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED;
}

class Worker {
public:
  Worker(const std::vector<std::string>& addresses,
         const std::string& worker_id,
         int crash_after,
         int fail_after,
         int sleep_ms,
         bool once)
      : addresses_(addresses),
        worker_id_(worker_id),
        crash_after_(crash_after),
        fail_after_(fail_after),
        sleep_ms_(sleep_ms),
        once_(once) {
    for (const std::string& address : addresses_) {
      stubs_.push_back(keel::KeelService::NewStub(
          grpc::CreateChannel(address, grpc::InsecureChannelCredentials())));
    }
  }

  void run() {
    std::cout << worker_id_ << " waiting for tasks (" << addresses_.size() << " coordinator(s))" << std::endl;
    int idle_polls = 0;
    while (true) {
      keel::Task task;
      if (!leaseTask(&task)) {
        if (once_ && ++idle_polls >= 3) return;
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        continue;
      }
      idle_polls = 0;
      printTask(task);
      runPrimeCount(task);
      if (once_) return;
    }
  }

private:
  // Issues an RPC, failing over across coordinators with exponential backoff
  // on UNAVAILABLE / DEADLINE_EXCEEDED until `budget` runs out.
  template <typename Fn>
  grpc::Status call(Fn&& fn, std::chrono::milliseconds budget = std::chrono::milliseconds(15000)) {
    const auto give_up = Clock::now() + budget;
    auto backoff = std::chrono::milliseconds(50);
    while (true) {
      grpc::ClientContext context;
      context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
      grpc::Status status = fn(*stubs_[current_], &context);
      if (status.ok() || !retryable(status) || Clock::now() >= give_up) return status;

      const size_t failed = current_;
      current_ = (current_ + 1) % stubs_.size();
      if (stubs_.size() > 1) {
        std::cout << worker_id_ << " coordinator " << addresses_[failed] << " unavailable ("
                  << status.error_message() << "), failing over to " << addresses_[current_] << std::endl;
      }
      std::this_thread::sleep_for(backoff);
      backoff = std::min(backoff * 2, std::chrono::milliseconds(1000));
    }
  }

  bool leaseTask(keel::Task* task) {
    keel::LeaseTaskRequest request;
    keel::LeaseTaskReply reply;
    request.set_worker_id(worker_id_);
    grpc::Status status = call([&](Stub& stub, grpc::ClientContext* context) {
      return stub.LeaseTask(context, request, &reply);
    }, std::chrono::milliseconds(2000));
    if (!status.ok() || !reply.found()) return false;
    *task = reply.task();
    return true;
  }

  // Returns the server's outcome code, or "UNREACHABLE".
  std::string writeCode(const grpc::Status& status, const keel::BasicReply& reply) {
    if (!status.ok()) return "UNREACHABLE";
    return reply.code().empty() ? (reply.ok() ? "OK" : "STALE_LEASE") : reply.code();
  }

  bool heartbeat(const keel::Task& task) {
    keel::HeartbeatRequest request;
    keel::BasicReply reply;
    request.set_task_id(task.id());
    request.set_worker_id(worker_id_);
    request.set_lease_token(task.lease_token());
    grpc::Status status = call([&](Stub& stub, grpc::ClientContext* context) {
      return stub.Heartbeat(context, request, &reply);
    });
    return status.ok() && reply.ok();
  }

  std::string checkpoint(const keel::Task& task, int64_t expected, int64_t cursor, int64_t result) {
    keel::CheckpointRequest request;
    keel::BasicReply reply;
    request.set_task_id(task.id());
    request.set_worker_id(worker_id_);
    request.set_lease_token(task.lease_token());
    request.set_expected_checkpoint(expected);
    request.set_checkpoint(cursor);
    request.set_partial_result(result);
    request.set_progress_percent(progressFor(cursor, task.range_start(), task.range_end()));
    grpc::Status status = call([&](Stub& stub, grpc::ClientContext* context) {
      return stub.Checkpoint(context, request, &reply);
    });
    return writeCode(status, reply);
  }

  std::string complete(const keel::Task& task, bool success, int64_t result, const std::string& error) {
    keel::CompleteTaskRequest request;
    keel::BasicReply reply;
    request.set_task_id(task.id());
    request.set_worker_id(worker_id_);
    request.set_lease_token(task.lease_token());
    request.set_success(success);
    request.set_result(result);
    request.set_error(error);
    grpc::Status status = call([&](Stub& stub, grpc::ClientContext* context) {
      return stub.CompleteTask(context, request, &reply);
    });
    return writeCode(status, reply);
  }

  bool maybePreempt(const keel::Task& task) {
    keel::MaybePreemptRequest request;
    keel::MaybePreemptReply reply;
    request.set_task_id(task.id());
    request.set_worker_id(worker_id_);
    request.set_lease_token(task.lease_token());
    grpc::Status status = call([&](Stub& stub, grpc::ClientContext* context) {
      return stub.MaybePreempt(context, request, &reply);
    });
    if (status.ok() && reply.preempted()) {
      std::cout << worker_id_ << " yielded " << task.id() << " for queued priority "
                << reply.queued_priority() << std::endl;
      return true;
    }
    return false;
  }

  void runPrimeCount(const keel::Task& task) {
    if (task.kind() != keel::PRIME_COUNT) {
      complete(task, false, task.result(), "worker only supports PRIME_COUNT");
      return;
    }

    int64_t cursor = std::max(task.checkpoint(), task.range_start());
    int64_t result = task.result();
    const int chunk_size = task.chunk_size() <= 0 ? 10000 : task.chunk_size();
    int checkpoints = 0;

    if (!heartbeat(task)) {
      std::cout << worker_id_ << " lost lease on " << task.id() << " before work started" << std::endl;
      return;
    }

    while (cursor <= task.range_end()) {
      const int64_t chunk_end = std::min<int64_t>(task.range_end(), cursor + chunk_size - 1);
      for (int64_t value = cursor; value <= chunk_end; value++) {
        if (isPrime(value)) result += 1;
      }

      const std::string code = checkpoint(task, cursor, chunk_end + 1, result);
      if (code != "OK" && code != "DUPLICATE") {
        // STALE_LEASE: our lease expired and someone else owns the task now.
        // Abandon without writing anything; the new owner resumes from Redis.
        std::cout << worker_id_ << " abandoning " << task.id() << ": checkpoint " << code << std::endl;
        return;
      }
      cursor = chunk_end + 1;
      checkpoints += 1;

      std::cout << worker_id_ << " checkpointed " << task.id() << " at " << cursor << " ("
                << progressFor(cursor, task.range_start(), task.range_end()) << "%, result=" << result
                << (code == "DUPLICATE" ? ", duplicate ack" : "") << ")" << std::endl;

      if (fail_after_ > 0 && checkpoints >= fail_after_) {
        std::cout << worker_id_ << " simulating a normal task failure" << std::endl;
        complete(task, false, result, "simulated worker error");
        return;
      }

      if (crash_after_ > 0 && checkpoints >= crash_after_) {
        std::cout << worker_id_ << " simulating crash after checkpoint " << checkpoints << std::endl;
        std::_Exit(2);
      }

      if (cursor <= task.range_end() && maybePreempt(task)) return;

      if (sleep_ms_ > 0) std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms_));
    }

    const std::string code = complete(task, true, result, "");
    if (code == "OK" || code == "DUPLICATE") {
      std::cout << worker_id_ << " completed " << task.id() << " with result " << result << std::endl;
    } else {
      std::cout << worker_id_ << " could not complete " << task.id() << ": " << code << std::endl;
    }
  }

  std::vector<std::string> addresses_;
  std::vector<std::unique_ptr<Stub>> stubs_;
  size_t current_ = 0;
  std::string worker_id_;
  int crash_after_ = 0;
  int fail_after_ = 0;
  int sleep_ms_ = 100;
  bool once_ = false;
};

void usage() {
  std::cout << "Usage:\n"
               "  keel_worker <coord_addr[,coord_addr...]> <worker_id> [--crash-after N] [--fail-after N]"
               " [--sleep-ms N] [--once]\n";
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 3) {
    usage();
    return 1;
  }

  const std::vector<std::string> addresses = splitCommas(argv[1]);
  const std::string worker_id = argv[2];
  int crash_after = 0;
  int fail_after = 0;
  int sleep_ms = 100;
  bool once = false;

  for (int i = 3; i < argc; i++) {
    std::string arg = argv[i];
    if (arg == "--crash-after" && i + 1 < argc) crash_after = std::stoi(argv[++i]);
    else if (arg == "--fail-after" && i + 1 < argc) fail_after = std::stoi(argv[++i]);
    else if (arg == "--sleep-ms" && i + 1 < argc) sleep_ms = std::stoi(argv[++i]);
    else if (arg == "--once") once = true;
    else {
      usage();
      return 1;
    }
  }

  if (addresses.empty()) {
    usage();
    return 1;
  }

  Worker worker(addresses, worker_id, crash_after, fail_after, sleep_ms, once);
  worker.run();
  return 0;
}
