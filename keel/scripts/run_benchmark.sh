#!/usr/bin/env bash
# Runs keel_bench against a local coordinator and a throwaway Redis.
set -euo pipefail

build=${BUILD_DIR:-build}
redis_port=${REDIS_PORT:-6398}
grpc_port=${GRPC_PORT:-50098}

redis-server --port "$redis_port" --save '' --appendonly no --daemonize yes >/dev/null
"$build/keel_server" "127.0.0.1:$grpc_port" 127.0.0.1 "$redis_port" --metrics-port 0 >/dev/null 2>&1 &
server_pid=$!
trap 'kill $server_pid 2>/dev/null; redis-cli -p "$redis_port" shutdown nosave >/dev/null 2>&1 || true' EXIT
sleep 1

for workers in 1 4 8; do
  echo "== $workers worker thread(s)"
  "$build/keel_bench" "127.0.0.1:$grpc_port" --workers "$workers" --tasks 3000
done
