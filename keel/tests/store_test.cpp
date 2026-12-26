// Integration tests for the Lua state machine against a real Redis.
// Uses KEEL_TEST_REDIS_PORT (default 6399); skipped if Redis is absent.

#include "redis_store.h"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>

namespace {

int failures = 0;

#define CHECK(cond)                                                          \
  do {                                                                       \
    if (!(cond)) {                                                           \
      std::cerr << __FILE__ << ":" << __LINE__ << ": CHECK failed: " #cond "\n"; \
      failures++;                                                            \
    }                                                                        \
  } while (0)

TaskRecord makeTask(int priority, int64_t start = 1, int64_t end = 100, int chunk = 50) {
  TaskRecord task;
  task.name = "t";
  task.range_start = start;
  task.range_end = end;
  task.chunk_size = chunk;
  task.priority = priority;
  task.max_attempts = 5;
  return task;
}

void sleepMs(int ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }

void testIdempotentCheckpoints(RedisStore& store) {
  std::string id;
  CHECK(store.submitTask(makeTask(1), &id, nullptr));
  LeaseResult lease;
  CHECK(store.leaseTask("w1", &lease) && lease.found);
  const int64_t token = lease.task.lease_token;

  CHECK(store.checkpoint(id, "w1", token, 1, 51, 15, 50) == WriteOutcome::Ok);
  // The same RPC retried after a lost reply must not apply twice.
  CHECK(store.checkpoint(id, "w1", token, 1, 51, 15, 50) == WriteOutcome::Duplicate);
  // A writer with a stale view of the cursor is refused.
  CHECK(store.checkpoint(id, "w1", token, 1, 101, 99, 100) == WriteOutcome::Conflict);

  // Completing before the final chunk is committed is refused.
  CHECK(store.completeTask(id, "w1", token, true, 15, "") == WriteOutcome::Conflict);
  CHECK(store.checkpoint(id, "w1", token, 51, 101, 25, 100) == WriteOutcome::Ok);
  CHECK(store.completeTask(id, "w1", token, true, 25, "") == WriteOutcome::Ok);
  CHECK(store.completeTask(id, "w1", token, true, 25, "") == WriteOutcome::Duplicate);

  TaskRecord task;
  CHECK(store.getTask(id, &task));
  CHECK(task.status == "DONE");
  CHECK(task.result == 25);
}

void testFencingRejectsZombieWithSameWorkerId(RedisStore& store) {
  std::string id;
  CHECK(store.submitTask(makeTask(1), &id, nullptr));
  LeaseResult first;
  CHECK(store.leaseTask("w1", &first) && first.found);
  CHECK(store.checkpoint(id, "w1", first.task.lease_token, 1, 51, 15, 50) == WriteOutcome::Ok);

  sleepMs(400);  // lease (300 ms) expires
  ReapResult reaped = store.reapExpiredLeases();
  CHECK(reaped.requeued == 1);

  // The same worker id leases again: a restarted process, say.
  LeaseResult second;
  CHECK(store.leaseTask("w1", &second) && second.found);
  CHECK(second.task.id == id);
  CHECK(second.task.lease_token > first.task.lease_token);
  CHECK(second.task.checkpoint == 51);  // progress survived
  CHECK(second.task.result == 15);

  // The old incarnation wakes up. Same worker id, old token: rejected.
  CHECK(store.checkpoint(id, "w1", first.task.lease_token, 51, 101, 999, 100) == WriteOutcome::StaleLease);
  CHECK(store.heartbeat(id, "w1", first.task.lease_token) == WriteOutcome::StaleLease);
  CHECK(store.completeTask(id, "w1", first.task.lease_token, true, 999, "") == WriteOutcome::StaleLease);

  CHECK(store.checkpoint(id, "w1", second.task.lease_token, 51, 101, 25, 100) == WriteOutcome::Ok);
  CHECK(store.completeTask(id, "w1", second.task.lease_token, true, 25, "") == WriteOutcome::Ok);
  TaskRecord task;
  CHECK(store.getTask(id, &task) && task.result == 25);
}

void testPreemptionKeepsCheckpoint(RedisStore& store) {
  std::string low;
  CHECK(store.submitTask(makeTask(1), &low, nullptr));
  LeaseResult lease;
  CHECK(store.leaseTask("w1", &lease) && lease.found);
  CHECK(store.checkpoint(low, "w1", lease.task.lease_token, 1, 51, 15, 50) == WriteOutcome::Ok);
  CHECK(store.preemptIfHigherPriority(low, "w1", lease.task.lease_token) == 0);

  std::string high;
  CHECK(store.submitTask(makeTask(9), &high, nullptr));
  CHECK(store.preemptIfHigherPriority(low, "w1", lease.task.lease_token) == 9);

  LeaseResult next;
  CHECK(store.leaseTask("w1", &next) && next.task.id == high);
  TaskRecord task;
  CHECK(store.getTask(low, &task));
  CHECK(task.status == "QUEUED" && task.checkpoint == 51 && task.preemptions == 1 && task.attempts == 0);
}

void testRetryThenFail(RedisStore& store) {
  TaskRecord spec = makeTask(1);
  spec.max_attempts = 2;
  std::string id;
  CHECK(store.submitTask(spec, &id, nullptr));
  for (int attempt = 1; attempt <= 2; attempt++) {
    LeaseResult lease;
    CHECK(store.leaseTask("w1", &lease) && lease.found);
    CHECK(store.completeTask(id, "w1", lease.task.lease_token, false, 0, "boom") == WriteOutcome::Ok);
  }
  TaskRecord task;
  CHECK(store.getTask(id, &task) && task.status == "FAILED" && task.attempts == 2);
}

void testLeadership(RedisStore& store) {
  CHECK(store.tryLeadership("a", 300));
  CHECK(store.tryLeadership("a", 300));  // renew
  CHECK(!store.tryLeadership("b", 300));
  sleepMs(400);
  CHECK(store.tryLeadership("b", 300));
  CHECK(!store.tryLeadership("a", 300));
}

}  // namespace

int main() {
  const char* env = std::getenv("KEEL_TEST_REDIS_PORT");
  const int port = env != nullptr ? std::atoi(env) : 6399;

  RedisStore store("127.0.0.1", port, 300);
  std::string error;
  if (!store.connect(&error)) {
    std::cout << "SKIP: no Redis on port " << port << "\n";
    return 77;
  }

  using Test = void (*)(RedisStore&);
  const std::pair<const char*, Test> tests[] = {
      {"idempotent checkpoints", testIdempotentCheckpoints},
      {"fencing rejects zombie with same worker id", testFencingRejectsZombieWithSameWorkerId},
      {"preemption keeps checkpoint", testPreemptionKeepsCheckpoint},
      {"retry then fail", testRetryThenFail},
      {"leadership", testLeadership},
  };

  for (const auto& [name, test] : tests) {
    store.clearAll(nullptr);
    const int before = failures;
    test(store);
    std::cout << (failures == before ? "PASS " : "FAIL ") << name << "\n";
  }

  store.clearAll(nullptr);
  return failures == 0 ? 0 : 1;
}
