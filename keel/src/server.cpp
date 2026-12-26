// Coordinator. Coordinators are stateless: every state transition is an
// atomic Lua script in Redis, so any number of them can serve workers at the
// same time. One of them holds a short Redis leadership lease and runs the
// expired-lease reaper; if it dies, another takes over within the lease TTL.
//
//   keel_server <listen_addr> <redis_host> <redis_port> [lease_seconds]
//                    [--id NAME] [--metrics-port N] [--lease-ms N]

#include "metrics.h"
#include "redis_store.h"
#include "task_print.h"

#include "keel.grpc.pb.h"

#include <grpcpp/grpcpp.h>

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

std::atomic<bool> keep_running(true);
std::atomic<bool> is_leader(false);

void handleSignal(int) { keep_running = false; }

const grpc::Status kRedisDown(grpc::StatusCode::UNAVAILABLE, "redis unavailable");

struct ServerMetrics {
  explicit ServerMetrics(metrics::Registry* r) : registry(r) {}

  metrics::Registry* registry;

  metrics::Histogram& rpc(const std::string& method) {
    return registry->histogram("keel_rpc_duration_seconds", "Coordinator RPC latency.",
                               "method=\"" + method + "\"");
  }
  metrics::Counter& outcome(const std::string& op, const std::string& result) {
    return registry->counter("keel_write_outcomes_total",
                             "Fenced worker writes by outcome (OK, DUPLICATE, STALE_LEASE, CONFLICT).",
                             "op=\"" + op + "\",outcome=\"" + result + "\"");
  }
  metrics::Counter& tasks(const std::string& event) {
    return registry->counter("keel_task_events_total", "Task lifecycle transitions.",
                             "event=\"" + event + "\"");
  }
};

class RpcTimer {
public:
  explicit RpcTimer(metrics::Histogram& histogram) : histogram_(histogram), start_(Clock::now()) {}
  ~RpcTimer() { histogram_.observe(std::chrono::duration<double>(Clock::now() - start_).count()); }

private:
  metrics::Histogram& histogram_;
  Clock::time_point start_;
};

class KeelServiceImpl final : public keel::KeelService::Service {
public:
  KeelServiceImpl(RedisStore* store, ServerMetrics* m, std::string id)
      : store_(store), metrics_(m), id_(std::move(id)),
        queue_wait_(m->registry->histogram("keel_queue_wait_seconds",
                                           "Time a task waited in the queue before being leased.")) {}

  grpc::Status SubmitTask(grpc::ServerContext*,
                          const keel::SubmitTaskRequest* request,
                          keel::SubmitTaskReply* reply) override {
    RpcTimer timer(metrics_->rpc("SubmitTask"));
    if (request->range_end() < request->range_start()) {
      reply->set_ok(false);
      reply->set_message("range_end must be greater than or equal to range_start");
      return grpc::Status::OK;
    }

    TaskRecord task;
    task.name = request->name().empty() ? "prime-count" : request->name();
    task.kind = request->kind() == keel::TASK_KIND_UNSPECIFIED ? keel::PRIME_COUNT : request->kind();
    task.range_start = request->range_start();
    task.range_end = request->range_end();
    task.chunk_size = request->chunk_size() <= 0 ? 10000 : request->chunk_size();
    task.priority = request->priority() <= 0 ? 1 : request->priority();
    task.max_attempts = request->max_attempts() <= 0 ? 3 : request->max_attempts();

    std::string task_id;
    std::string error;
    if (!store_->submitTask(task, &task_id, &error)) return kRedisDown;

    metrics_->tasks("submitted").inc();
    reply->set_ok(true);
    reply->set_task_id(task_id);
    reply->set_message("queued");
    return grpc::Status::OK;
  }

  grpc::Status LeaseTask(grpc::ServerContext*,
                         const keel::LeaseTaskRequest* request,
                         keel::LeaseTaskReply* reply) override {
    RpcTimer timer(metrics_->rpc("LeaseTask"));
    LeaseResult lease;
    if (!store_->leaseTask(request->worker_id(), &lease)) return kRedisDown;

    if (!lease.found) {
      reply->set_found(false);
      reply->set_message("no queued tasks");
      return grpc::Status::OK;
    }

    metrics_->tasks("leased").inc();
    queue_wait_.observe(static_cast<double>(lease.queue_wait_ms) / 1000.0);
    reply->set_found(true);
    reply->set_message("leased");
    fillProtoTask(lease.task, reply->mutable_task());
    return grpc::Status::OK;
  }

  grpc::Status Heartbeat(grpc::ServerContext*,
                         const keel::HeartbeatRequest* request,
                         keel::BasicReply* reply) override {
    RpcTimer timer(metrics_->rpc("Heartbeat"));
    WriteOutcome outcome = store_->heartbeat(request->task_id(), request->worker_id(), request->lease_token());
    return finish("heartbeat", outcome, reply);
  }

  grpc::Status Checkpoint(grpc::ServerContext*,
                          const keel::CheckpointRequest* request,
                          keel::BasicReply* reply) override {
    RpcTimer timer(metrics_->rpc("Checkpoint"));
    WriteOutcome outcome = store_->checkpoint(request->task_id(),
                                              request->worker_id(),
                                              request->lease_token(),
                                              request->expected_checkpoint(),
                                              request->checkpoint(),
                                              request->partial_result(),
                                              request->progress_percent());
    return finish("checkpoint", outcome, reply);
  }

  grpc::Status CompleteTask(grpc::ServerContext*,
                            const keel::CompleteTaskRequest* request,
                            keel::BasicReply* reply) override {
    RpcTimer timer(metrics_->rpc("CompleteTask"));
    WriteOutcome outcome = store_->completeTask(request->task_id(),
                                                request->worker_id(),
                                                request->lease_token(),
                                                request->success(),
                                                request->result(),
                                                request->error());
    if (outcome == WriteOutcome::Ok) metrics_->tasks(request->success() ? "completed" : "failed_attempt").inc();
    return finish("complete", outcome, reply);
  }

  grpc::Status MaybePreempt(grpc::ServerContext*,
                            const keel::MaybePreemptRequest* request,
                            keel::MaybePreemptReply* reply) override {
    RpcTimer timer(metrics_->rpc("MaybePreempt"));
    int result = store_->preemptIfHigherPriority(request->task_id(), request->worker_id(), request->lease_token());
    if (result == -2) return kRedisDown;
    if (result > 0) metrics_->tasks("preempted").inc();
    reply->set_preempted(result > 0);
    reply->set_queued_priority(std::max(0, result));
    reply->set_message(result > 0 ? "yielded for higher-priority work"
                       : result == -1 ? "lease is no longer current"
                                      : "continue current task");
    return grpc::Status::OK;
  }

  grpc::Status GetTask(grpc::ServerContext*,
                       const keel::GetTaskRequest* request,
                       keel::GetTaskReply* reply) override {
    TaskRecord task;
    if (!store_->getTask(request->task_id(), &task)) {
      reply->set_found(false);
      reply->set_message("task not found");
      return grpc::Status::OK;
    }
    reply->set_found(true);
    reply->set_message("found");
    fillProtoTask(task, reply->mutable_task());
    return grpc::Status::OK;
  }

  grpc::Status ListTasks(grpc::ServerContext*,
                         const keel::ListTasksRequest*,
                         keel::ListTasksReply* reply) override {
    for (const TaskRecord& task : store_->listTasks()) fillProtoTask(task, reply->add_tasks());
    return grpc::Status::OK;
  }

  grpc::Status ListWorkers(grpc::ServerContext*,
                           const keel::ListWorkersRequest*,
                           keel::ListWorkersReply* reply) override {
    for (const WorkerRecord& worker : store_->listWorkers()) fillProtoWorker(worker, reply->add_workers());
    return grpc::Status::OK;
  }

  grpc::Status ListEvents(grpc::ServerContext*,
                          const keel::ListEventsRequest* request,
                          keel::ListEventsReply* reply) override {
    for (const EventRecord& event : store_->listEvents(request->limit())) fillProtoEvent(event, reply->add_events());
    return grpc::Status::OK;
  }

  grpc::Status Stats(grpc::ServerContext*,
                     const keel::StatsRequest*,
                     keel::StatsReply* reply) override {
    if (!store_->healthy()) return kRedisDown;
    std::vector<TaskRecord> tasks = store_->listTasks();
    std::vector<WorkerRecord> workers = store_->listWorkers();

    int progress_sum = 0;
    for (const TaskRecord& task : tasks) {
      progress_sum += task.progress_percent;
      if (task.status == "QUEUED") reply->set_queued_tasks(reply->queued_tasks() + 1);
      else if (task.status == "RUNNING") reply->set_running_tasks(reply->running_tasks() + 1);
      else if (task.status == "DONE") reply->set_done_tasks(reply->done_tasks() + 1);
      else if (task.status == "FAILED") reply->set_failed_tasks(reply->failed_tasks() + 1);
    }

    const int64_t now = std::chrono::duration_cast<std::chrono::seconds>(
                            std::chrono::system_clock::now().time_since_epoch()).count();
    int active_workers = 0;
    for (const WorkerRecord& worker : workers) {
      if (now - worker.last_seen_at <= 20) active_workers += 1;
    }

    reply->set_total_tasks(static_cast<int>(tasks.size()));
    reply->set_active_workers(active_workers);
    reply->set_average_progress(tasks.empty() ? 0 : progress_sum / static_cast<int>(tasks.size()));
    reply->set_coordinator_id(id_);
    reply->set_is_leader(is_leader.load());
    return grpc::Status::OK;
  }

  grpc::Status RequeueStale(grpc::ServerContext*,
                            const keel::RequeueStaleRequest*,
                            keel::RequeueStaleReply* reply) override {
    reply->set_requeued(store_->reapExpiredLeases().requeued);
    return grpc::Status::OK;
  }

  grpc::Status ClearTasks(grpc::ServerContext*,
                          const keel::ClearTasksRequest*,
                          keel::BasicReply* reply) override {
    std::string error;
    bool ok = store_->clearAll(&error);
    reply->set_ok(ok);
    reply->set_message(ok ? "cleared" : error);
    return grpc::Status::OK;
  }

private:
  grpc::Status finish(const std::string& op, WriteOutcome outcome, keel::BasicReply* reply) {
    if (outcome == WriteOutcome::Unavailable) return kRedisDown;
    metrics_->outcome(op, outcomeName(outcome)).inc();
    const bool ok = outcome == WriteOutcome::Ok || outcome == WriteOutcome::Duplicate;
    reply->set_ok(ok);
    reply->set_code(outcomeName(outcome));
    reply->set_message(ok ? "accepted" : std::string("rejected: ") + outcomeName(outcome));
    return grpc::Status::OK;
  }

  RedisStore* store_;
  ServerMetrics* metrics_;
  std::string id_;
  metrics::Histogram& queue_wait_;
};

// Holds the leadership lease and, while leader, reaps expired worker leases.
void runReaper(RedisStore* store, ServerMetrics* m, const std::string& id, int64_t leader_ttl_ms) {
  auto& requeued = m->tasks("requeued");
  auto& expired_failed = m->tasks("lease_expired_failed");
  while (keep_running) {
    const bool leader = store->tryLeadership(id, leader_ttl_ms);
    if (leader != is_leader.exchange(leader)) {
      std::cout << id << (leader ? " became reaper leader" : " lost reaper leadership") << std::endl;
    }
    if (leader) {
      ReapResult result = store->reapExpiredLeases();
      requeued.inc(static_cast<uint64_t>(result.requeued));
      expired_failed.inc(static_cast<uint64_t>(result.failed));
      if (result.requeued > 0) std::cout << "reaper requeued " << result.requeued << " task(s)" << std::endl;
    }
    // Renew well inside the TTL.
    std::this_thread::sleep_for(std::chrono::milliseconds(leader_ttl_ms / 4));
  }
}

std::string defaultId() {
  char host[128] = {0};
  ::gethostname(host, sizeof(host) - 1);
  std::random_device rd;
  return std::string(host) + "-" + std::to_string(rd() % 100000);
}

}  // namespace

int main(int argc, char** argv) {
  std::vector<std::string> positional;
  std::string id = defaultId();
  int metrics_port = 9100;
  int64_t lease_ms = -1;
  int64_t leader_ttl_ms = 3000;

  for (int i = 1; i < argc; i++) {
    std::string arg = argv[i];
    if (arg == "--id" && i + 1 < argc) id = argv[++i];
    else if (arg == "--metrics-port" && i + 1 < argc) metrics_port = std::stoi(argv[++i]);
    else if (arg == "--lease-ms" && i + 1 < argc) lease_ms = std::stoll(argv[++i]);
    else if (arg == "--leader-ttl-ms" && i + 1 < argc) leader_ttl_ms = std::stoll(argv[++i]);
    else positional.push_back(arg);
  }

  const std::string address = positional.size() > 0 ? positional[0] : "0.0.0.0:50051";
  const std::string redis_host = positional.size() > 1 ? positional[1] : "127.0.0.1";
  const int redis_port = positional.size() > 2 ? std::stoi(positional[2]) : 6379;
  if (lease_ms < 0) lease_ms = (positional.size() > 3 ? std::stoll(positional[3]) : 5) * 1000;

  std::signal(SIGINT, handleSignal);
  std::signal(SIGTERM, handleSignal);

  RedisStore store(redis_host, redis_port, lease_ms);
  std::string error;
  // Keep trying: a coordinator that starts before Redis should wait, not exit.
  while (keep_running && !store.connect(&error)) {
    std::cerr << "waiting for Redis: " << error << std::endl;
    std::this_thread::sleep_for(std::chrono::seconds(1));
  }

  metrics::Registry registry;
  ServerMetrics server_metrics(&registry);
  registry.gauge("keel_queue_depth", "Tasks waiting in the pending queue.",
                 [&store]() { return static_cast<double>(store.pendingCount()); });
  registry.gauge("keel_running_tasks", "Tasks currently leased to a worker.",
                 [&store]() { return static_cast<double>(store.runningCount()); });
  registry.gauge("keel_is_leader", "1 if this coordinator runs the lease reaper.",
                 []() { return is_leader.load() ? 1.0 : 0.0; });

  metrics::HttpServer http(&registry, metrics_port, [&store]() { return store.healthy(); });
  if (metrics_port > 0 && !http.start(&error)) {
    std::cerr << "metrics endpoint disabled: " << error << std::endl;
  }

  KeelServiceImpl service(&store, &server_metrics, id);
  grpc::ServerBuilder builder;
  builder.AddListeningPort(address, grpc::InsecureServerCredentials());
  builder.RegisterService(&service);
  std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
  if (server == nullptr) {
    std::cerr << "Could not start coordinator on " << address << std::endl;
    return 1;
  }

  std::thread reaper(runReaper, &store, &server_metrics, id, leader_ttl_ms);

  std::cout << "coordinator " << id << " listening on " << address
            << " (redis " << redis_host << ":" << redis_port
            << ", lease " << lease_ms << " ms, metrics :" << metrics_port << ")" << std::endl;

  while (keep_running) std::this_thread::sleep_for(std::chrono::milliseconds(200));

  server->Shutdown();
  reaper.join();
  http.stop();
  return 0;
}
