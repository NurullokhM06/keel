#!/usr/bin/env python3
"""Chaos test: run the whole system as local processes and keep breaking it.

While tasks run, the harness repeatedly
  * SIGKILLs random workers (and restarts them, sometimes under the same id),
  * SIGSTOPs a worker past its lease, then SIGCONTs it (a "zombie" that wakes
    up and tries to write with an expired lease token),
  * SIGKILLs coordinators, including the current reaper leader,
  * SIGKILLs Redis itself and restarts it from its append-only file.

It passes only if every task finishes DONE and every result equals the
ground truth computed independently with a sieve -- so a lost task, a lost
checkpoint, or a double-counted chunk all fail the run.

    python3 scripts/chaos_test.py --build-dir build
"""

import argparse
import os
import random
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def prime_prefix_counts(limit):
    sieve = bytearray([1]) * (limit + 1)
    sieve[0:2] = b"\x00\x00"
    for i in range(2, int(limit ** 0.5) + 1):
        if sieve[i]:
            sieve[i * i :: i] = bytearray(len(range(i * i, limit + 1, i)))
    return sieve


class Proc:
    def __init__(self, name, argv, log_dir):
        self.name = name
        self.argv = argv
        self.log_path = os.path.join(log_dir, name + ".log")
        self.popen = None

    def start(self):
        log = open(self.log_path, "a")
        self.popen = subprocess.Popen(self.argv, stdout=log, stderr=subprocess.STDOUT)

    def alive(self):
        return self.popen is not None and self.popen.poll() is None

    def kill(self):
        if self.alive():
            self.popen.send_signal(signal.SIGKILL)
            self.popen.wait()

    def stop(self):
        if self.alive():
            self.popen.terminate()
            try:
                self.popen.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.kill()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-dir", default="build")
    parser.add_argument("--redis-server", default=shutil.which("redis-server") or "redis-server")
    parser.add_argument("--tasks", type=int, default=60)
    parser.add_argument("--span", type=int, default=200_000, help="numbers per task")
    parser.add_argument("--chunk", type=int, default=10_000)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--coordinators", type=int, default=2)
    parser.add_argument("--lease-ms", type=int, default=1500)
    parser.add_argument("--work-ms", type=int, default=60, help="simulated work per chunk")
    parser.add_argument("--interval", type=float, default=0.35, help="seconds between faults")
    parser.add_argument("--timeout", type=float, default=600)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--no-redis-faults", action="store_true", help="never kill Redis")
    parser.add_argument("--legacy", action="store_true",
                        help="drive a pre-fencing build (one coordinator, positional args) for comparison")
    args = parser.parse_args()

    seed = args.seed if args.seed is not None else random.randrange(1 << 30)
    rng = random.Random(seed)
    build = os.path.abspath(args.build_dir)
    work = tempfile.mkdtemp(prefix="chaos-")
    print(f"seed={seed} logs={work}", flush=True)

    redis_port = free_port()
    redis = Proc("redis", [args.redis_server, "--port", str(redis_port), "--dir", work,
                           "--appendonly", "yes", "--appendfsync", "always", "--save", ""], work)
    redis.start()
    time.sleep(0.5)

    if args.legacy:
        args.coordinators = 1
    coordinators = []
    for i in range(args.coordinators):
        port = free_port()
        c = Proc(f"coordinator-{i}", [f"{build}/keel_server", f"127.0.0.1:{port}", "127.0.0.1",
                                      str(redis_port), "--id", f"coord-{i}", "--metrics-port", "0",
                                      "--lease-ms", str(args.lease_ms), "--leader-ttl-ms", "1500"], work)
        if args.legacy:
            c.argv = c.argv[:4] + [str(max(1, args.lease_ms // 1000))]
        c.address = f"127.0.0.1:{port}"
        c.start()
        coordinators.append(c)
    coord_list = ",".join(c.address for c in coordinators)
    time.sleep(1.0)

    def client(*cmd):
        for c in rng.sample(coordinators, len(coordinators)):
            r = subprocess.run([f"{build}/keel_client", c.address, *cmd],
                               capture_output=True, text=True, timeout=10)
            if r.returncode == 0:
                return r.stdout
        return None

    # Ground truth.
    limit = args.tasks * args.span
    sieve = prime_prefix_counts(limit)
    expected = {}
    for i in range(args.tasks):
        start, end = 1 + i * args.span, (i + 1) * args.span
        out = None
        while out is None:
            out = client("submit", f"chaos-{i}", str(start), str(end), str(rng.randint(1, 9)),
                         str(args.chunk), "1000")
        task_id = re.search(r"task_id: (\S+)", out).group(1)
        expected[task_id] = sum(sieve[start:end + 1])
    print(f"submitted {args.tasks} tasks ({args.span // args.chunk} chunks each)", flush=True)

    worker_seq = [0]

    def new_worker(slot, reuse_id=None):
        worker_seq[0] += 1
        wid = reuse_id or f"w{slot}-{worker_seq[0]}"
        w = Proc(f"worker-{worker_seq[0]}", [f"{build}/keel_worker", coord_list, wid,
                                             "--sleep-ms", str(args.work_ms)], work)
        w.worker_id = wid
        w.start()
        return w

    workers = [new_worker(i) for i in range(args.workers)]
    counts = {"worker_kill": 0, "zombie": 0, "coordinator_kill": 0, "leader_kill": 0, "redis_kill": 0}
    paused = []  # (worker, resume_at)

    def all_done():
        out = client("list")
        if out is None:
            return False, {}
        rows = {}
        for line in out.splitlines():
            m = re.match(r"(task-\d+) \| (\w+) .*result=(\d+)", line)
            if m:
                rows[m.group(1)] = (m.group(2), int(m.group(3)))
        done = len(rows) == len(expected) and all(s in ("DONE", "FAILED") for s, _ in rows.values())
        return done, rows

    started = time.time()
    last_check = 0
    rows = {}
    while True:
        now = time.time()
        if now - started > args.timeout:
            print("TIMEOUT waiting for tasks to finish", flush=True)
            break

        for w, resume_at in list(paused):
            if now >= resume_at:
                w.popen.send_signal(signal.SIGCONT)
                paused.remove((w, resume_at))

        roll = rng.random()
        if roll < 0.55:
            slot = rng.randrange(len(workers))
            if workers[slot].alive() and all(w is not workers[slot] for w, _ in paused):
                old = workers[slot]
                old.kill()
                counts["worker_kill"] += 1
                time.sleep(rng.uniform(0.05, 0.4))
                # Half the time restart under the *same* id: fencing must use the
                # lease token, not the worker id, to tell the two apart.
                workers[slot] = new_worker(slot, old.worker_id if rng.random() < 0.5 else None)
        elif roll < 0.70:
            slot = rng.randrange(len(workers))
            w = workers[slot]
            if w.alive() and all(p is not w for p, _ in paused):
                w.popen.send_signal(signal.SIGSTOP)
                paused.append((w, now + args.lease_ms / 1000 * 2))
                counts["zombie"] += 1
        elif roll < 0.88:
            c = rng.choice(coordinators)
            leader = subprocess.run([f"{build}/keel_client", c.address, "stats"],
                                    capture_output=True, text=True, timeout=5).stdout
            c.kill()
            counts["coordinator_kill"] += 1
            if "leader:  yes" in leader:
                counts["leader_kill"] += 1
            time.sleep(rng.uniform(0.2, 1.5))
            c.start()
        elif not args.no_redis_faults:
            redis.kill()
            counts["redis_kill"] += 1
            time.sleep(rng.uniform(0.1, 1.0))
            redis.start()

        time.sleep(args.interval)

        if now - last_check > 2:
            last_check = now
            done, rows = all_done()
            finished = sum(1 for s, _ in rows.values() if s == "DONE")
            print(f"t={now - started:5.1f}s done={finished}/{len(expected)} faults={counts}", flush=True)
            if done:
                break

    # Faults stop here. Heal everything and give the system a grace period to
    # finish, so the verdict reflects lost/corrupted work, not a final outage.
    for w, _ in paused:
        w.popen.send_signal(signal.SIGCONT)
    if not redis.alive():
        redis.start()
    for c in coordinators:
        if not c.alive():
            c.start()
    for slot, w in enumerate(workers):
        if not w.alive():
            workers[slot] = new_worker(slot)
    grace_end = time.time() + 30
    while time.time() < grace_end:
        done, latest = all_done()
        if latest:
            rows = latest
        if done:
            break
        time.sleep(1)

    for p in workers + coordinators:
        p.stop()
    redis.stop()

    elapsed = time.time() - started
    logs = ""
    for name in os.listdir(work):
        if name.startswith("worker"):
            with open(os.path.join(work, name)) as f:
                logs += f.read()
    stale_rejections = logs.count("checkpoint STALE_LEASE")
    duplicate_acks = logs.count("duplicate ack")
    coordinator_failovers = logs.count("failing over to")

    wrong = []
    missing = []
    for task_id, want in expected.items():
        status, got = rows.get(task_id, ("MISSING", -1))
        if status != "DONE":
            missing.append((task_id, status))
        elif got != want:
            wrong.append((task_id, got, want))

    print()
    print(f"elapsed:                {elapsed:.1f}s")
    print(f"faults injected:        {sum(counts.values())} {counts}")
    print(f"stale writes rejected:  {stale_rejections} (zombie/expired-lease checkpoints fenced off)")
    print(f"duplicate acks:         {duplicate_acks}")
    print(f"worker failovers:       {coordinator_failovers}")
    print(f"tasks DONE:             {len(expected) - len(missing)}/{len(expected)}")
    print(f"wrong results:          {len(wrong)}")
    for item in (missing + wrong)[:10]:
        print("   ", item)

    ok = not missing and not wrong
    print("CHAOS TEST PASSED" if ok else "CHAOS TEST FAILED")
    if ok:
        shutil.rmtree(work, ignore_errors=True)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
