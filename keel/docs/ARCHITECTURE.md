# Architecture

Keel has five pieces:

1. **Coordinators**: stateless C++ gRPC servers. Any number can run against the same Redis.
2. **Workers**: C++ processes that lease tasks, process them in chunks, and checkpoint after every chunk.
3. **Redis**: the single source of truth for tasks, queues, leases, leadership and events. It runs with AOF and `appendfsync always`.
4. **Dashboard**: a small web UI that talks to a coordinator over gRPC.
5. **Prometheus + Grafana** (optional profile): scrape each coordinator's `/metrics`.

## Atomic state transitions

Every transition is one Lua script in `include/lua_scripts.h`, executed with `EVALSHA`. Redis runs a script atomically, so:

- A coordinator crash can't interleave with a transition. Previously, `LeaseTask` did `ZREM pending` → `HGETALL` → `HSET` → `ZADD running` as separate calls. A crash between the first and last call left the task in neither queue, so no worker would ever see it again.
- Coordinators need no lock between them, which is what makes them stateless and interchangeable.
- Timestamps come from Redis `TIME`, so lease deadlines don't depend on coordinator clocks.

If Redis restarts and loses its script cache, the next `EVALSHA` returns `NOSCRIPT`. The store then reloads the script and retries. A broken connection is re-established on the next call.

## Task lifecycle

```mermaid
stateDiagram-v2
  [*] --> QUEUED: Submit
  QUEUED --> RUNNING: Lease (new token)
  RUNNING --> RUNNING: Checkpoint / Heartbeat (token must match)
  RUNNING --> QUEUED: lease expired (reaper) · retryable failure · preempted
  RUNNING --> DONE: Complete (final chunk committed)
  RUNNING --> FAILED: no attempts left
```

## Leases and fencing tokens

`Lease` increments `keel:lease_seq` and stores the result as the task's `lease_token`. The token goes back to the worker, and **every later write (heartbeat, checkpoint, complete, preempt) must present it**. The ownership check is:

```lua
status == 'RUNNING' and worker_id == ARGV.worker and lease_token == ARGV.token
```

Consider a worker paused by a GC stall, a network partition or `SIGSTOP`. Its lease expires and the reaper requeues the task. Another worker leases it and gets a larger token. When the paused worker wakes up and tries to checkpoint, the script rejects it with `STALE_LEASE`, and the worker abandons the task without writing. Comparing worker ids alone isn't enough: a restarted process under the same id would pass that check. The chaos test restarts workers under their old ids on purpose.

## Idempotent checkpoints

A checkpoint request carries `expected_checkpoint` (the cursor the chunk started from) and `checkpoint` (the cursor after it):

| Stored cursor | Result |
|---|---|
| == `checkpoint` | `DUPLICATE`: a retry of a write that already landed. The worker gets an acknowledgement and nothing is applied twice. |
| == `expected_checkpoint` | `OK`: cursor, partial result and progress are written, and the lease is extended |
| anything else | `CONFLICT` |

Workers retry RPCs across coordinators on `UNAVAILABLE` or `DEADLINE_EXCEEDED`. This makes those retries safe. `CompleteTask` records the token it completed with, so a retried completion is also a `DUPLICATE`. Completion is refused while the stored cursor hasn't passed `range_end`.

Result: a chunk can be executed more than once but is committed exactly once.

## Reaper leadership

Each coordinator runs a loop every `ttl/4`:

```text
if tryLeadership(id, ttl):      # SET keel:leader id PX ttl if unset, or PEXPIRE if it's ours
    reapExpiredLeases()         # ZRANGEBYSCORE keel:running -inf now → requeue or fail
```

If the leader dies, its key expires and another coordinator acquires it within one TTL (3 s). Reaping is itself an atomic, idempotent script, so if two coordinators briefly both believe they're leader, nothing breaks. Leadership exists to avoid duplicate work, not to guarantee correctness.

## Priority scheduling and preemption

`keel:pending` is a sorted set scored `priority * 1e9 - sequence`. `ZREVRANGE 0 0` returns the highest priority first and is FIFO within a priority.

After each checkpoint (except the last), the worker calls `MaybePreempt`. If a strictly higher-priority task is waiting, the running task goes back to the queue with its checkpoint and partial result intact. Its attempt counter is refunded and its preemption count is incremented. The worker then leases the urgent task.

## Failure matrix

| Failure | Detection | Recovery | Work lost |
|---|---|---|---|
| Worker crash | lease deadline passes | reaper requeues; next worker resumes from checkpoint | at most the in-flight chunk |
| Worker paused past its lease (zombie) | same | same; zombie's writes rejected by token | none committed twice |
| RPC reply lost | client deadline | retry, possibly on another coordinator; `DUPLICATE` ack | none |
| Coordinator crash | worker RPC fails | worker fails over to the next coordinator | none |
| Reaper leader crash | leadership key expires | another coordinator becomes leader | none |
| Redis restart | RPCs return `UNAVAILABLE` | coordinators reconnect and reload scripts; workers retry | none (AOF fsync always) |
| Redis disk loss | — | not handled; needs replication | everything |
