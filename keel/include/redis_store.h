#pragma once

#include "task_record.h"

#include <hiredis/hiredis.h>

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

// Result of a fenced worker write.
enum class WriteOutcome {
  Ok,          // applied
  Duplicate,   // already applied by an earlier attempt of the same RPC
  StaleLease,  // caller's lease token is no longer current (zombie worker)
  Conflict,    // caller's view of the checkpoint is out of date
  Unavailable  // Redis could not be reached
};

const char* outcomeName(WriteOutcome outcome);

struct LeaseResult {
  bool found = false;
  TaskRecord task;
  int64_t queue_wait_ms = 0;
};

struct ReapResult {
  int requeued = 0;
  int failed = 0;
};

class RedisStore {
public:
  RedisStore(const std::string& host, int port, int64_t lease_ms);
  ~RedisStore();

  RedisStore(const RedisStore&) = delete;
  RedisStore& operator=(const RedisStore&) = delete;

  bool connect(std::string* error);
  bool healthy();

  bool submitTask(const TaskRecord& task, std::string* task_id, std::string* error);
  // Returns false only when Redis is unavailable; an empty queue is
  // reported through result->found.
  bool leaseTask(const std::string& worker_id, LeaseResult* result);
  WriteOutcome heartbeat(const std::string& task_id, const std::string& worker_id, int64_t token);
  WriteOutcome checkpoint(const std::string& task_id,
                          const std::string& worker_id,
                          int64_t token,
                          int64_t expected_checkpoint,
                          int64_t checkpoint,
                          int64_t partial_result,
                          int progress_percent);
  WriteOutcome completeTask(const std::string& task_id,
                            const std::string& worker_id,
                            int64_t token,
                            bool success,
                            int64_t result,
                            const std::string& error);
  // > 0: yielded to that priority. 0: keep running. -1: stale lease.
  // -2: Redis unavailable.
  int preemptIfHigherPriority(const std::string& task_id, const std::string& worker_id, int64_t token);

  bool getTask(const std::string& task_id, TaskRecord* task);
  std::vector<TaskRecord> listTasks();
  std::vector<WorkerRecord> listWorkers();
  std::vector<EventRecord> listEvents(int limit);
  ReapResult reapExpiredLeases(int max_batch = 256);
  bool tryLeadership(const std::string& coordinator_id, int64_t ttl_ms);
  int64_t pendingCount();
  int64_t runningCount();
  bool clearAll(std::string* error);

private:
  struct ReplyDeleter {
    void operator()(redisReply* reply) const {
      if (reply != nullptr) freeReplyObject(reply);
    }
  };
  using ReplyPtr = std::unique_ptr<redisReply, ReplyDeleter>;

  struct Script {
    std::string body;
    std::string sha;
  };

  bool ensureConnectedLocked();
  ReplyPtr runLocked(const std::vector<std::string>& argv);
  ReplyPtr evalLocked(Script& script, const std::vector<std::string>& args);
  bool readTaskLocked(const std::string& task_id, TaskRecord* task);
  WriteOutcome outcomeFromReply(redisReply* reply);

  std::string host_;
  int port_;
  int64_t lease_ms_;
  redisContext* context_ = nullptr;
  std::mutex mutex_;

  Script submit_;
  Script lease_;
  Script heartbeat_;
  Script checkpoint_;
  Script complete_;
  Script preempt_;
  Script reap_;
  Script leader_;
};
