#!/usr/bin/env bash
# The load test behind `make loadtest`: starts the stack, an API server and 4
# workers, runs `replay loadtest`, and kills one worker hard once half of the
# runs have completed, then starts it again. Runs on Linux and on Windows in
# Git Bash; needs bash 4, Docker, Go and curl.
#
#   RUNS=1000 STEPS=10     size of the test
#   ADDR=localhost:8081    where the API server listens (8080 is `make server`'s)
#   TRACING=off            on sends traces to Jaeger, as the workers do by default
#   KILL=worker-2          the worker to kill
set -euo pipefail
cd "$(dirname "$0")/.."

RUNS=${RUNS:-1000}
STEPS=${STEPS:-10}
ADDR=${ADDR:-localhost:8081}
TRACING=${TRACING:-off}
KILL=${KILL:-worker-2}
LOGS=$(mktemp -d)

export LLM=mock REPLAY_API="http://$ADDR"
if [ "$TRACING" = on ]; then
  unset OTEL_TRACES_EXPORTER
else
  export OTEL_TRACES_EXPORTER=none
fi

exe=bin/replay
case "$(uname -s)" in MINGW* | MSYS* | CYGWIN*) exe=bin/replay.exe ;; esac

docker compose up -d --wait
go build -o "$exe" ./cmd/replay
"$exe" migrate

# kill_hard ends a process at once, as a crash would.
kill_hard() {
  if [ -r "/proc/$1/winpid" ]; then # a Windows program started from Git Bash
    taskkill //F //PID "$(cat "/proc/$1/winpid")" > /dev/null
  else
    kill -9 "$1"
  fi
}

declare -A pid
start_worker() {
  "$exe" worker -id "$1" >> "$LOGS/$1.log" 2>&1 &
  pid[$1]=$!
}
cleanup() {
  for p in "${pid[@]}"; do kill_hard "$p" 2> /dev/null || true; done
}
trap cleanup EXIT

"$exe" server -addr "$ADDR" > "$LOGS/server.log" 2>&1 &
pid[server]=$!
for i in 1 2 3 4; do start_worker "worker-$i"; done
for _ in $(seq 50); do # until the API answers
  curl -sf "$REPLAY_API/runs" > /dev/null && break
  sleep 0.2
done

echo "load test: $RUNS runs of $STEPS steps, 4 workers, tracing $TRACING, logs in $LOGS"
"$exe" loadtest -runs "$RUNS" -steps "$STEPS" > "$LOGS/loadtest.log" 2>&1 &
test_pid=$!

shown=0 killed=no
while :; do
  running=yes
  kill -0 "$test_pid" 2> /dev/null || running=no
  lines=$(wc -l < "$LOGS/loadtest.log")
  if [ "$lines" -gt "$shown" ]; then
    tail -n +"$((shown + 1))" "$LOGS/loadtest.log" | head -n "$((lines - shown))"
    shown=$lines
  fi
  [ "$running" = no ] && break
  done_runs=$(grep -o '^progress: [0-9]*' "$LOGS/loadtest.log" | tail -1 | grep -o '[0-9]*$' || true)
  if [ "$killed" = no ] && [ "${done_runs:-0}" -ge $((RUNS / 2)) ]; then
    kill_hard "${pid[$KILL]}"
    echo "killed $KILL at $done_runs/$RUNS completed ($(date -u +%H:%M:%S.%3N) UTC); starting it again"
    killed=yes
    sleep 1
    start_worker "$KILL"
  fi
  sleep 0.2
done
wait "$test_pid"
