# Benchmarks

`make loadtest` runs 1,000 workflows of 10 steps on 4 workers and kills one
worker hard halfway through. The numbers below come from one such run on
2026-12-08. `replay loadtest` prints all of them at the end of the run, read
from the database.

## Machine

| | |
|---|---|
| CPU | Intel Core i7-1255U (12th gen laptop chip): 10 cores, 12 threads |
| RAM | 15.7 GB; Docker Desktop is given 7.6 GB and 12 CPUs |
| OS | Windows 11 Home 10.0.26300; Docker Desktop 29.10.1 (WSL 2) |
| Software | Go 1.27.4; PostgreSQL 16.16 in Docker; Redpanda and Jaeger from `docker-compose.yml` |

Everything runs on this one laptop: PostgreSQL, Redpanda and Jaeger in Docker,
and the API server, the 4 workers and the load generator as Windows processes.

## Settings

| | |
|---|---|
| Workload | 1,000 runs of the `loadtest` workflow: 10 steps, each 3 ms of fake work (a sleep) after one insert into `loadtest_attempts`; no LLM, no signals |
| Workers | 4 (`worker-1` to `worker-4`), each running one run at a time |
| Lease | 10 s, extended by heartbeats; expired leases are reaped every 3.3 s (a third of the lease) |
| Poll interval | 200 ms when a worker finds no task |
| Start | runs are started through the HTTP API, 16 requests at a time, all in about 1 s |
| LLM | `LLM=mock` (not used by this workflow) |
| Tracing | off (`OTEL_TRACES_EXPORTER=none`): see below |
| Kafka | on: each worker's relay publishes the outbox to Redpanda |
| Crash | `worker-2` killed with `taskkill /F` once 502 of 1,000 runs had completed, then started again a second later |

## Results

| | |
|---|---|
| Wall time, first run created to last step saved | 47.4 s |
| Throughput | **21.1 runs/s, 211 steps/s** |
| Step latency, p50 / p99 | 15.5 ms / 32.0 ms |
| Run duration, first history event to last, p50 / p99 | 162 ms / 318 ms |
| Time queued, run created to its first history event, p50 / p99 | 23.1 s / 45.9 s |
| Recovery after the kill | 11.3 s |

Step latency is the time from the history event before a step to the step's
result, so it includes the step's 3 ms of work, its attempt insert, and the
transaction that saves the result under the lease's fencing token. Run
duration is how long a run took once a worker had it. All 1,000 runs are
started at once and 4 workers take them one at a time, so most of a run's
life is spent in the queue; that is the third row, not a cost of the engine.

Recovery is the time from the last event the killed worker saved to the next
lease on that run. It is set by the lease: the run is free once its 10 s
lease expires, and a worker's reaper finds it within 3.3 s after that.

## Verification

Counted from the `history_events` table after the run:

| Check | Result |
|---|---|
| Runs completed | 1,000 of 1,000 |
| Lost runs (must be 0) | **0** |
| Runs without exactly 10 step results (must be 0) | **0** |
| Duplicate step results, one step saved twice (must be 0) | **0** |
| Steps run again in the crash window (allowed, counted) | 0 |

Steps run at least once, not exactly once: if a worker dies after a step's
work but before its result is saved, the next worker runs the step again.
Each load-test step records its idempotency key in `loadtest_attempts` before
it works, so these re-executions can be counted apart from duplicate results.
Whether one happens depends on where the kill lands: in this run the worker
died between steps (0); in an earlier run of the same test it died inside a
step, and 1 step ran again, in the run that lost its lease. Neither run saved
any step result twice.

## Why tracing was off

The numbers are meant to measure the engine: the history writes, leases and
queue. With tracing on, every step also creates a span that is batched and
sent to Jaeger, which runs on the same laptop and takes CPU from PostgreSQL
and the workers. Tracing is on by default for workers; `TRACING=on make
loadtest` runs the same test with it.

With tracing on, the same test ran at 18.4 runs/s instead of 21.1, 13% slower,
with step p99 65.8 ms instead of 32.0 ms (one run each, so expect some noise).

## Under CPU contention

During an earlier load test with the test suite running, 3 leases expired
(recovered in 15–17 s) and 0 steps were duplicated. That load test was 200
procurement runs on 3 workers, sharing the laptop with the test suite's own
PostgreSQL containers; most likely the workers' heartbeats fell behind and
their leases ran out. Other workers took the runs over and finished them from
history.

## Reproducing

```sh
make loadtest                      # 1,000 runs of 10 steps, 4 workers, one killed
RUNS=200 STEPS=20 make loadtest    # another size
TRACING=on make loadtest           # with traces sent to Jaeger
```

It needs Docker, Go, curl and bash 4: on Windows, run it from Git Bash. The
API server listens on localhost:8081, so it does not clash with `make server`.
The numbers will differ on other machines; the verification counts should not.
