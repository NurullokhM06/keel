#include "redis_store.h"

#include "lua_scripts.h"

#include <algorithm>
#include <iostream>
#include <map>
#include <sys/time.h>

namespace {

const char FIELD_SEP = '\x1f';

int64_t toInt64(const std::string& value, int64_t fallback = 0) {
  if (value.empty()) return fallback;
  try {
    return std::stoll(value);
  } catch (...) {
    return fallback;
  }
}

int toInt(const std::string& value, int fallback = 0) {
  return static_cast<int>(toInt64(value, fallback));
}

std::string str(const redisReply* reply) {
  if (reply == nullptr || reply->str == nullptr) return "";
  return std::string(reply->str, reply->len);
}

std::string getField(const std::map<std::string, std::string>& fields,
                     const std::string& name,
                     const std::string& fallback = "") {
  auto it = fields.find(name);
  return it == fields.end() ? fallback : it->second;
}

std::map<std::string, std::string> readHash(const redisReply* reply) {
  std::map<std::string, std::string> fields;
  if (reply == nullptr || reply->type != REDIS_REPLY_ARRAY) return fields;
  for (size_t i = 0; i + 1 < reply->elements; i += 2) {
    fields[str(reply->element[i])] = str(reply->element[i + 1]);
  }
  return fields;
}

std::vector<std::string> splitEvent(const std::string& text) {
  std::vector<std::string> parts;
  std::string current;
  for (char ch : text) {
    if (ch == FIELD_SEP) {
      parts.push_back(current);
      current.clear();
    } else {
      current += ch;
    }
  }
  parts.push_back(current);
  return parts;
}

bool isError(const redisReply* reply) {
  return reply == nullptr || reply->type == REDIS_REPLY_ERROR;
}

}  // namespace

const char* outcomeName(WriteOutcome outcome) {
  switch (outcome) {
    case WriteOutcome::Ok: return "OK";
    case WriteOutcome::Duplicate: return "DUPLICATE";
    case WriteOutcome::StaleLease: return "STALE_LEASE";
    case WriteOutcome::Conflict: return "CONFLICT";
    case WriteOutcome::Unavailable: return "UNAVAILABLE";
  }
  return "UNKNOWN";
}

RedisStore::RedisStore(const std::string& host, int port, int64_t lease_ms)
    : host_(host), port_(port), lease_ms_(lease_ms) {
  const std::string prelude = lua::kPrelude;
  submit_.body = prelude + lua::kSubmit;
  lease_.body = prelude + lua::kLease;
  heartbeat_.body = prelude + lua::kHeartbeat;
  checkpoint_.body = prelude + lua::kCheckpoint;
  complete_.body = prelude + lua::kComplete;
  preempt_.body = prelude + lua::kPreempt;
  reap_.body = prelude + lua::kReap;
  leader_.body = prelude + lua::kLeader;
}

RedisStore::~RedisStore() {
  if (context_ != nullptr) redisFree(context_);
}

bool RedisStore::connect(std::string* error) {
  std::lock_guard<std::mutex> guard(mutex_);
  if (!ensureConnectedLocked()) {
    if (error != nullptr) *error = "could not reach Redis at " + host_ + ":" + std::to_string(port_);
    return false;
  }
  return true;
}

bool RedisStore::healthy() {
  std::lock_guard<std::mutex> guard(mutex_);
  ReplyPtr reply = runLocked({"PING"});
  return !isError(reply.get());
}

// (Re)connects lazily. After a Redis restart the next call transparently
// reconnects instead of leaving the coordinator wedged on a dead socket.
bool RedisStore::ensureConnectedLocked() {
  if (context_ != nullptr && context_->err == 0) return true;
  if (context_ != nullptr) {
    redisFree(context_);
    context_ = nullptr;
  }

  timeval connect_timeout{1, 0};
  context_ = redisConnectWithTimeout(host_.c_str(), port_, connect_timeout);
  if (context_ == nullptr || context_->err) {
    if (context_ != nullptr) {
      redisFree(context_);
      context_ = nullptr;
    }
    return false;
  }

  timeval command_timeout{2, 0};
  redisSetTimeout(context_, command_timeout);
  return true;
}

RedisStore::ReplyPtr RedisStore::runLocked(const std::vector<std::string>& argv) {
  std::vector<const char*> parts;
  std::vector<size_t> lengths;
  parts.reserve(argv.size());
  lengths.reserve(argv.size());
  for (const std::string& arg : argv) {
    parts.push_back(arg.data());
    lengths.push_back(arg.size());
  }

  // One retry on a broken connection. Every script is either idempotent or
  // safe to re-run (a lost lease reply just expires and is reaped).
  for (int attempt = 0; attempt < 2; attempt++) {
    if (!ensureConnectedLocked()) return nullptr;
    ReplyPtr reply(static_cast<redisReply*>(
        redisCommandArgv(context_, static_cast<int>(argv.size()), parts.data(), lengths.data())));
    if (reply != nullptr) return reply;
    redisFree(context_);
    context_ = nullptr;
  }
  return nullptr;
}

RedisStore::ReplyPtr RedisStore::evalLocked(Script& script, const std::vector<std::string>& args) {
  if (!script.sha.empty()) {
    std::vector<std::string> argv{"EVALSHA", script.sha, "0"};
    argv.insert(argv.end(), args.begin(), args.end());
    ReplyPtr reply = runLocked(argv);
    if (reply == nullptr) return nullptr;
    // NOSCRIPT means Redis restarted and lost its script cache: reload below.
    if (!(reply->type == REDIS_REPLY_ERROR && str(reply.get()).rfind("NOSCRIPT", 0) == 0)) {
      return reply;
    }
  }

  ReplyPtr loaded = runLocked({"SCRIPT", "LOAD", script.body});
  if (loaded == nullptr || loaded->type != REDIS_REPLY_STRING) {
    if (loaded != nullptr) std::cerr << "SCRIPT LOAD failed: " << str(loaded.get()) << "\n";
    return nullptr;
  }
  script.sha = str(loaded.get());

  std::vector<std::string> argv{"EVALSHA", script.sha, "0"};
  argv.insert(argv.end(), args.begin(), args.end());
  ReplyPtr reply = runLocked(argv);
  if (reply != nullptr && reply->type == REDIS_REPLY_ERROR) {
    std::cerr << "script error: " << str(reply.get()) << "\n";
  }
  return reply;
}

WriteOutcome RedisStore::outcomeFromReply(redisReply* reply) {
  if (isError(reply)) return WriteOutcome::Unavailable;
  const std::string code = str(reply);
  if (code == "OK") return WriteOutcome::Ok;
  if (code == "DUPLICATE") return WriteOutcome::Duplicate;
  if (code == "STALE_LEASE") return WriteOutcome::StaleLease;
  return WriteOutcome::Conflict;
}

bool RedisStore::submitTask(const TaskRecord& task, std::string* task_id, std::string* error) {
  std::lock_guard<std::mutex> guard(mutex_);
  ReplyPtr reply = evalLocked(submit_, {
      task.name,
      std::to_string(task.kind),
      std::to_string(task.range_start),
      std::to_string(task.range_end),
      std::to_string(task.chunk_size),
      std::to_string(task.priority),
      std::to_string(task.max_attempts),
  });
  if (isError(reply.get()) || reply->type != REDIS_REPLY_STRING) {
    if (error != nullptr) *error = "Redis unavailable";
    return false;
  }
  if (task_id != nullptr) *task_id = str(reply.get());
  return true;
}

bool RedisStore::leaseTask(const std::string& worker_id, LeaseResult* result) {
  std::lock_guard<std::mutex> guard(mutex_);
  ReplyPtr reply = evalLocked(lease_, {worker_id, std::to_string(lease_ms_)});
  if (isError(reply.get())) return false;

  result->found = false;
  if (reply->type != REDIS_REPLY_ARRAY || reply->elements != 3) return true;

  const std::string id = str(reply->element[0]);
  if (!readTaskLocked(id, &result->task)) return false;
  result->task.lease_token = toInt64(str(reply->element[1]));
  result->queue_wait_ms = toInt64(str(reply->element[2]));
  result->found = true;
  return true;
}

WriteOutcome RedisStore::heartbeat(const std::string& task_id, const std::string& worker_id, int64_t token) {
  std::lock_guard<std::mutex> guard(mutex_);
  ReplyPtr reply = evalLocked(heartbeat_, {task_id, worker_id, std::to_string(token), std::to_string(lease_ms_)});
  if (isError(reply.get())) return WriteOutcome::Unavailable;
  return reply->integer == 1 ? WriteOutcome::Ok : WriteOutcome::StaleLease;
}

WriteOutcome RedisStore::checkpoint(const std::string& task_id,
                                    const std::string& worker_id,
                                    int64_t token,
                                    int64_t expected_checkpoint,
                                    int64_t checkpoint,
                                    int64_t partial_result,
                                    int progress_percent) {
  progress_percent = std::clamp(progress_percent, 0, 100);
  std::lock_guard<std::mutex> guard(mutex_);
  ReplyPtr reply = evalLocked(checkpoint_, {
      task_id,
      worker_id,
      std::to_string(token),
      std::to_string(expected_checkpoint),
      std::to_string(checkpoint),
      std::to_string(partial_result),
      std::to_string(progress_percent),
      std::to_string(lease_ms_),
  });
  return outcomeFromReply(reply.get());
}

WriteOutcome RedisStore::completeTask(const std::string& task_id,
                                      const std::string& worker_id,
                                      int64_t token,
                                      bool success,
                                      int64_t result,
                                      const std::string& error) {
  std::lock_guard<std::mutex> guard(mutex_);
  ReplyPtr reply = evalLocked(complete_, {
      task_id,
      worker_id,
      std::to_string(token),
      success ? "1" : "0",
      std::to_string(result),
      error,
  });
  return outcomeFromReply(reply.get());
}

int RedisStore::preemptIfHigherPriority(const std::string& task_id, const std::string& worker_id, int64_t token) {
  std::lock_guard<std::mutex> guard(mutex_);
  ReplyPtr reply = evalLocked(preempt_, {task_id, worker_id, std::to_string(token)});
  if (isError(reply.get()) || reply->type != REDIS_REPLY_INTEGER) return -2;
  return static_cast<int>(reply->integer);
}

bool RedisStore::getTask(const std::string& task_id, TaskRecord* task) {
  std::lock_guard<std::mutex> guard(mutex_);
  return readTaskLocked(task_id, task);
}

std::vector<TaskRecord> RedisStore::listTasks() {
  std::lock_guard<std::mutex> guard(mutex_);
  std::vector<TaskRecord> tasks;
  ReplyPtr reply = runLocked({"SMEMBERS", "keel:tasks"});
  if (isError(reply.get()) || reply->type != REDIS_REPLY_ARRAY) return tasks;

  for (size_t i = 0; i < reply->elements; i++) {
    TaskRecord record;
    if (readTaskLocked(str(reply->element[i]), &record)) tasks.push_back(record);
  }

  std::sort(tasks.begin(), tasks.end(), [](const TaskRecord& left, const TaskRecord& right) {
    if (left.id.size() != right.id.size()) return left.id.size() < right.id.size();
    return left.id < right.id;
  });
  return tasks;
}

std::vector<WorkerRecord> RedisStore::listWorkers() {
  std::lock_guard<std::mutex> guard(mutex_);
  std::vector<WorkerRecord> workers;
  ReplyPtr reply = runLocked({"SMEMBERS", "keel:workers"});
  if (isError(reply.get()) || reply->type != REDIS_REPLY_ARRAY) return workers;

  for (size_t i = 0; i < reply->elements; i++) {
    const std::string worker_id = str(reply->element[i]);
    ReplyPtr worker_reply = runLocked({"HGETALL", "keel:worker:" + worker_id});
    std::map<std::string, std::string> fields = readHash(worker_reply.get());
    if (fields.empty()) continue;

    WorkerRecord worker;
    worker.worker_id = getField(fields, "worker_id", worker_id);
    worker.current_task_id = getField(fields, "current_task_id");
    worker.last_seen_at = toInt64(getField(fields, "last_seen_at"));
    workers.push_back(worker);
  }

  std::sort(workers.begin(), workers.end(), [](const WorkerRecord& left, const WorkerRecord& right) {
    return left.worker_id < right.worker_id;
  });
  return workers;
}

std::vector<EventRecord> RedisStore::listEvents(int limit) {
  limit = std::clamp(limit <= 0 ? 25 : limit, 1, 200);
  std::lock_guard<std::mutex> guard(mutex_);
  std::vector<EventRecord> events;
  ReplyPtr reply = runLocked({"LRANGE", "keel:events", "0", std::to_string(limit - 1)});
  if (isError(reply.get()) || reply->type != REDIS_REPLY_ARRAY) return events;

  for (size_t i = 0; i < reply->elements; i++) {
    std::vector<std::string> parts = splitEvent(str(reply->element[i]));
    if (parts.size() < 6) continue;

    EventRecord event;
    event.id = toInt64(parts[0]);
    event.timestamp = toInt64(parts[1]);
    event.type = parts[2];
    event.task_id = parts[3];
    event.worker_id = parts[4];
    event.message = parts[5];
    events.push_back(event);
  }
  return events;
}

ReapResult RedisStore::reapExpiredLeases(int max_batch) {
  std::lock_guard<std::mutex> guard(mutex_);
  ReapResult result;
  ReplyPtr reply = evalLocked(reap_, {std::to_string(max_batch)});
  if (isError(reply.get()) || reply->type != REDIS_REPLY_ARRAY || reply->elements != 2) return result;
  result.requeued = static_cast<int>(reply->element[0]->integer);
  result.failed = static_cast<int>(reply->element[1]->integer);
  return result;
}

bool RedisStore::tryLeadership(const std::string& coordinator_id, int64_t ttl_ms) {
  std::lock_guard<std::mutex> guard(mutex_);
  ReplyPtr reply = evalLocked(leader_, {coordinator_id, std::to_string(ttl_ms)});
  return !isError(reply.get()) && reply->type == REDIS_REPLY_INTEGER && reply->integer == 1;
}

int64_t RedisStore::pendingCount() {
  std::lock_guard<std::mutex> guard(mutex_);
  ReplyPtr reply = runLocked({"ZCARD", "keel:pending"});
  return isError(reply.get()) ? -1 : reply->integer;
}

int64_t RedisStore::runningCount() {
  std::lock_guard<std::mutex> guard(mutex_);
  ReplyPtr reply = runLocked({"ZCARD", "keel:running"});
  return isError(reply.get()) ? -1 : reply->integer;
}

bool RedisStore::clearAll(std::string* error) {
  std::lock_guard<std::mutex> guard(mutex_);
  std::string cursor = "0";
  do {
    ReplyPtr reply = runLocked({"SCAN", cursor, "MATCH", "keel:*", "COUNT", "500"});
    if (isError(reply.get()) || reply->type != REDIS_REPLY_ARRAY || reply->elements != 2) {
      if (error != nullptr) *error = "Redis unavailable";
      return false;
    }
    cursor = str(reply->element[0]);
    redisReply* keys = reply->element[1];
    for (size_t i = 0; i < keys->elements; i++) {
      const std::string key = str(keys->element[i]);
      if (key == "keel:leader") continue;  // don't trigger a needless re-election
      runLocked({"DEL", key});
    }
  } while (cursor != "0");
  return true;
}

bool RedisStore::readTaskLocked(const std::string& task_id, TaskRecord* task) {
  ReplyPtr reply = runLocked({"HGETALL", "keel:task:" + task_id});
  if (isError(reply.get()) || reply->type != REDIS_REPLY_ARRAY || reply->elements == 0) return false;

  std::map<std::string, std::string> fields = readHash(reply.get());
  TaskRecord record;
  record.id = getField(fields, "id");
  record.name = getField(fields, "name");
  record.kind = toInt(getField(fields, "kind"), 1);
  record.range_start = toInt64(getField(fields, "range_start"));
  record.range_end = toInt64(getField(fields, "range_end"));
  record.chunk_size = toInt(getField(fields, "chunk_size"), 10000);
  record.priority = toInt(getField(fields, "priority"), 1);
  record.max_attempts = toInt(getField(fields, "max_attempts"), 3);
  record.attempts = toInt(getField(fields, "attempts"));
  record.preemptions = toInt(getField(fields, "preemptions"));
  record.status = getField(fields, "status", "QUEUED");
  record.worker_id = getField(fields, "worker_id");
  record.checkpoint = toInt64(getField(fields, "checkpoint"), record.range_start);
  record.result = toInt64(getField(fields, "result"));
  record.progress_percent = toInt(getField(fields, "progress_percent"));
  record.error = getField(fields, "error");
  record.created_at = toInt64(getField(fields, "created_at"));
  record.updated_at = toInt64(getField(fields, "updated_at"));
  record.lease_expires_at = toInt64(getField(fields, "lease_expires_at"));
  record.lease_token = toInt64(getField(fields, "lease_token"));

  if (task != nullptr) *task = record;
  return !record.id.empty();
}
