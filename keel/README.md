# Keel

[![CI](https://github.com/anishsbala/keel/actions/workflows/ci.yml/badge.svg)](https://github.com/anishsbala/keel/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Keel is a fault-tolerant distributed task scheduler in C++17. Stateless gRPC coordinators lease work from Redis to worker processes. Workers checkpoint after every chunk, and every checkpoint is **fenced** and **idempotent**, so a task survives worker crashes, coordinator crashes, zombie workers and Redis restarts without losing or double-counting any work.

> Based on [Backplane](https://github.com/anishsbala/backplane) by Anish Balasubramanian (MIT License).

**Headline results** (details below):

- **Chaos test:** 400 tasks (8,000 checkpointed chunks) ran through **219 injected faults**: 101 worker `SIGKILL`s, 25 zombie pauses, 40 coordinator kills (19 of them the current leader) and 34 Redis kills. **400/400 finished with results identical to an independent sieve. 0 lost, 0 double-counted, 58 stale writes fenced off.** The original build stalled for good after the first Redis restart.
- **Throughput:** atomic Lua transitions cut each state change to one Redis round trip. With 4 workers that gave **1.9x the task throughput** (658 → 1,275 tasks/s) and **35–40% lower p99 RPC latency**.

## How it works

```mermaid
flowchart LR
    CLI[CLI / dashboard] -->|gRPC| CA
    W1[Worker] -->|lease · checkpoint · complete| CA[Coordinator A<br/>reaper leader]
    W2[Worker] -->|fails over| CB[Coordinator B]
    W1 -.->|fails over| CB
    CA -->|atomic Lua scripts| R[(Redis<br/>AOF fsync always)]
    CB -->|atomic Lua scripts| R
    P[Prometheus] -->|/metrics| CA
    P -->|/metrics| CB
    G[Grafana] --> P
```

- **Coordinators are stateless.** Every task state transition (submit, lease, heartbeat, checkpoint, complete, preempt, reap) is one Lua script that Redis runs atomically. Any coordinator can serve any request, and a coordinator dying mid-request can't leave a task half-moved. (The original code used 4–6 separate Redis calls per transition. A crash between "remove from pending" and "add to running" would silently lose the task.)
- **One leader runs the reaper.** Coordinators compete for a 3-second Redis leadership lease. The leader requeues tasks whose worker leases expired. If it dies, another coordinator takes over within the TTL. The reaper script is idempotent, so a brief overlap of two leaders is harmless.
- **Workers fail over.** A worker is given a list of coordinators. On `UNAVAILABLE` or a deadline, it moves to the next one with exponential backoff.
- **Redis time, not coordinator time.** Lease deadlines use Redis `TIME`, so clock skew between coordinators doesn't matter.

## Correctness guarantees

| Mechanism | What it prevents |
|---|---|
| **Fencing tokens**: each lease gets a monotonically increasing token, and every worker write must present it | A paused or partitioned "zombie" worker waking up after its lease expired and overwriting the new owner's progress. This holds **even when the restarted worker reuses the same worker id**, which the original id-based ownership check could not tell apart. |
| **Compare-and-set checkpoints**: a checkpoint names the cursor it started from | Double-applying a chunk. A retried RPC whose first attempt already landed is acknowledged as `DUPLICATE` and not re-applied. A writer with a stale view gets `CONFLICT`. |
| **Idempotent completion** | A retried `CompleteTask` after a lost reply is a no-op. Completing before the final chunk is committed is refused. |
| **Atomic transitions** (Lua) | Tasks lost or duplicated by a coordinator crash between Redis calls |
| **AOF with `appendfsync always`** | Losing committed checkpoints when Redis restarts |
| **Auto-reconnect + script reload** | A coordinator wedged on a dead socket after a Redis restart (the original never recovered) |

**Delivery semantics:** a chunk may be *executed* more than once (when a worker dies mid-chunk, that chunk is recomputed), but its contribution is *committed* exactly once. For a deterministic task this is effectively-once output. The chaos test checks exactly this.

## Chaos testing

```bash
python3 scripts/chaos_test.py --build-dir build            # 60 tasks, about 20 s
python3 scripts/chaos_test.py --build-dir build --tasks 400 --seed 2026
```

The harness runs Redis, two coordinators and six workers as real local processes. While tasks run, it keeps doing the following at random:

- `SIGKILL`s workers and restarts them, half the time **under the same worker id**
- `SIGSTOP`s a worker for twice the lease length, then `SIGCONT`s it (a zombie with an expired token)
- `SIGKILL`s coordinators, including the reaper leader
- `SIGKILL`s Redis and restarts it from its append-only file

It passes only if every task ends `DONE` with a result equal to a prime count computed independently with a sieve. A lost task, a lost checkpoint or a double-counted chunk all fail the run.

| Run | Tasks / chunks | Faults injected | Stale writes fenced | Lost | Wrong results |
|---|---|---|---|---|---|
| Keel, `--tasks 400 --seed 2026` | 400 / 8,000 | 219 (101 worker, 25 zombie, 40 coordinator, 34 Redis) | 58 | **0** | **0** |
| Original Backplane, same harness (`--legacy`) | 60 / 1,200 | — | — | stalled after first Redis restart: **0/60 finished** | — |

Every CI run executes a 60-task chaos run with a fresh random seed.

## Benchmarks

`keel_bench` submits N small tasks (4 chunks each), drains them with K in-process worker threads, and records per-RPC latency.

```bash
make bench        # or ./scripts/run_benchmark.sh
```

Measured on a 2-vCPU cloud VM with Redis, the coordinator and the load generator all on the same box, so treat these as relative numbers. Before = original code, after = Keel. Both were run with the same benchmark binary.

| Workers | Tasks/s before → after | Lease p99 before → after | Checkpoint p99 before → after |
|---|---|---|---|
| 1 | 363 → **840** (2.3x) | 0.65 → **0.34 ms** | 0.55 → **0.26 ms** |
| 4 | 658 → **1,275** (1.9x) | 1.95 → **1.26 ms** | 1.79 → **1.09 ms** |
| 8 | 623 → **1,285** (2.1x) | 4.9 → **2.9 ms** | 4.6 → **2.7 ms** |

That's about 7,700 RPC/s sustained. The new code does strictly more work per call (fencing, CAS), yet is faster, because each transition is now one Redis round trip instead of 4–6. On this machine throughput stops scaling past 4 workers because the box is CPU-bound (2 cores shared by Redis, the coordinator and the load generator), not because of the scheduler.

## Observability

Each coordinator serves Prometheus metrics on `:9100/metrics` and a health check on `/healthz`:

| Metric | Type |
|---|---|
| `keel_rpc_duration_seconds{method}` | histogram |
| `keel_queue_wait_seconds` (submit → lease) | histogram |
| `keel_task_events_total{event}` (submitted, leased, completed, requeued, preempted, …) | counter |
| `keel_write_outcomes_total{op,outcome}` (OK, DUPLICATE, STALE_LEASE, CONFLICT) | counter |
| `keel_queue_depth`, `keel_running_tasks`, `keel_is_leader` | gauge |

```bash
make observability          # Redis, 2 coordinators, dashboard, Prometheus, Grafana
docker compose --profile workers up worker-a worker-b
```

Grafana opens at <http://localhost:3000> with a provisioned **Keel** dashboard: queue depth, throughput, p99 latency per RPC, fenced writes, queue wait and which coordinator is leader. Prometheus is at <http://localhost:9090>.

## Quick start

```bash
docker compose up --build -d redis coordinator coordinator-b dashboard
open http://localhost:8080                                   # web dashboard
docker compose run --rm coordinator ./build/keel_client coordinator:50051 seed
docker compose --profile workers up worker-a worker-b
```

Build natively (Ubuntu 24.04):

```bash
sudo apt-get install -y cmake libgrpc++-dev libhiredis-dev libprotobuf-dev \
  protobuf-compiler protobuf-compiler-grpc redis-server
make test       # unit tests + Redis integration tests (needs redis on :6399)
make chaos
```

## CLI

```bash
keel_client <addr> submit <name> <start> <end> <priority> <chunk_size> [max_attempts]
keel_client <addr> status <task_id> | list | workers | stats | events [n] | clear
keel_worker <addr[,addr...]> <worker_id> [--sleep-ms N] [--crash-after N] [--fail-after N] [--once]
keel_server <listen> <redis_host> <redis_port> [lease_s] [--id NAME] [--metrics-port N] [--lease-ms N]
```

With Docker, prefix commands with `docker compose run --rm coordinator ./build/`.

## Demos

| Script | Shows |
|---|---|
| `scripts/run_crash_demo.sh` | A worker crashes after 3 checkpoints; the reaper requeues the task and a new worker resumes from the checkpoint |
| `scripts/run_recovery_benchmark.sh` | Crash after 38 of 40 chunks; verifies 95% of progress is in Redis and that the task completes with 0 recomputed chunks |
| `scripts/run_retry_demo.sh` | A normal task error is retried until `max_attempts` |
| `scripts/run_preemption_demo.sh` | A low-priority task yields at a checkpoint for urgent work and keeps its progress |

Recovery precision is one chunk: on a crash, at most the in-flight chunk is recomputed. Smaller chunks mean less rework at the cost of more checkpoint writes.

## Project layout

```text
proto/keel.proto            gRPC API (lease tokens, CAS checkpoints, outcome codes)
include/lua_scripts.h       Every task state transition, as atomic Redis Lua scripts
src/redis_store.cpp         Script loading, EVALSHA/NOSCRIPT handling, auto-reconnect
src/server.cpp              Coordinator: gRPC service, leader election, reaper, metrics
src/worker.cpp              Worker: chunked execution, fenced checkpoints, failover
src/metrics.cpp             Prometheus text-format metrics + /metrics HTTP endpoint
src/bench.cpp               Load generator
tests/store_test.cpp        Redis integration tests (fencing, idempotency, preemption, leadership)
scripts/chaos_test.py       Fault-injection harness with ground-truth verification
observability/              Prometheus config, provisioned Grafana dashboard
dashboard/                  Web dashboard (Node + gRPC)
```

## Redis data model

```text
keel:task:<id>       hash: task state, checkpoint, partial result, lease_token
keel:pending         zset: queued task ids, score = priority * 1e9 - sequence
keel:running         zset: leased task ids, score = lease deadline (ms, Redis clock)
keel:leader          string with PX TTL: coordinator id holding reaper leadership
keel:lease_seq       counter: source of fencing tokens
keel:tasks / keel:workers / keel:worker:<id> / keel:events
```

## Design trade-offs and limitations

- **Redis is the single source of truth**, and with one node it's the one remaining single point of failure. Coordinators and workers survive a Redis restart, but not the loss of its disk. Redis Sentinel, or a Raft-replicated store, would be the next step.
- **Lease length vs. failover speed:** a dead worker's task waits up to one lease (5 s by default) before it's requeued. Shorter leases recover faster but need more heartbeats and risk spurious expiry under GC or network pauses. Fencing makes spurious expiry safe, just wasteful.
- **One Redis connection per coordinator**, serialized by a mutex. That's simple and plenty for this workload. A connection pool, or pipelining across RPCs, would raise the ceiling.
- Workers run one built-in task type (`PRIME_COUNT`), which is deterministic, so results can be checked against ground truth. A plugin interface is future work.
- No auth or TLS between services. It's out of scope for a lab system.
