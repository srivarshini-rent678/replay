# re|play

[![test](https://github.com/srivarshini-rent678/replay/actions/workflows/test.yml/badge.svg)](https://github.com/srivarshini-rent678/replay/actions/workflows/test.yml)

**A small durable execution engine in Go: workflows of saved steps on
PostgreSQL that pick up where they left off when a worker dies.**

**Demo video:** not recorded yet; the link will go here.

A workflow is a Go function that does its work in steps. Each step's result is
saved to PostgreSQL. If a worker crashes, another worker replays the run's
history: finished steps return their saved result instead of running again,
and the run continues from the first unfinished step. A run can also sleep or
wait for a signal, such as a manager's approval, without holding a worker.

**Headline result** ([BENCHMARKS.md](BENCHMARKS.md)): 1,000 workflows of 10
steps ran on 4 workers on one laptop, with one worker killed hard halfway
through.

- Throughput: 21.1 runs/s (211 steps/s).
- Step latency: p50 15.5 ms, p99 32.0 ms.
- The killed worker's run was recovered in 11.3 s.
- **0 lost runs and 0 duplicate step results**, counted from the history
  table.

| Overview | Runs | A run that lost its worker |
|---|---|---|
| [![Overview](docs/img/overview.png)](docs/img/overview.png) | [![Runs](docs/img/runs.png)](docs/img/runs.png) | [![Run](docs/img/run.png)](docs/img/run.png) |

The third screenshot is `make crash-demo`. Worker-1 was killed after the LLM
step; the vermilion line is the lost lease. Worker-2 took the first two steps
from history (outlined) and ran the rest (solid).

## Architecture

```mermaid
flowchart LR
    cli["CLI and demos<br/>replay start / signal / show"] -->|HTTP JSON| api["replay server<br/>HTTP API and /ui viewer"]
    api -->|"create run, enqueue task,<br/>store signal; read for /ui"| pg[("PostgreSQL<br/>workflow_runs · history_events<br/>tasks · timers · signals · outbox")]
    subgraph workers["replay worker × N"]
        w["claim task (SKIP LOCKED)<br/>lease + heartbeat<br/>replay history, run steps"]
        relay["outbox relay"]
    end
    w -->|"fenced writes:<br/>one transaction per state change"| pg
    w -->|"step functions,<br/>with idempotency keys"| ext["outside systems<br/>quotes service, ERP, LLM"]
    relay -->|"read outbox in order"| pg
    relay -->|"replay.events, keyed by run"| kafka[("Redpanda<br/>(Kafka API)")]
    w -->|"OTLP: a span per step"| jaeger["Jaeger"]
```

Workers keep no state between executions:

1. A worker claims a run's task from PostgreSQL and holds a lease on it.
2. It replays the run's history and runs the next steps.
3. Every write it makes is fenced by its lease's token.

Any worker can therefore pick up any run. [DESIGN.md](DESIGN.md) explains the
history format, leases and fencing, the replay rules, suspension and the
outbox.

## Quick start

You need Go 1.23.8 or later, Docker with Compose (running), and make. `make loadtest` also
needs bash 4 and curl; on Windows, run it from Git Bash. No accounts or API
keys.

```sh
make up          # start PostgreSQL, Redpanda and Jaeger
make demo        # a procurement run from start to end, with an approval
make crash-demo  # the same run, with its worker killed after the LLM step
make loadtest    # 1,000 runs of 10 steps on 4 workers, one killed halfway
make server      # the HTTP API and the run viewer: http://localhost:8080/ui
```

Both demos run a [procurement workflow](examples/procurement/workflow.go): get
quotes, let an LLM pick a vendor, wait for a manager's approval, create a
purchase order. They start their own mock quotes service and ERP, and their
own workers.

- `make demo` starts a run through the HTTP API. A worker runs it until it
  asks for approval, and exits. The demo sends the approval signal, a second
  worker finishes the run, and the demo shows it.
- `make crash-demo` approves the run in advance and kills the first worker
  right after the LLM step. A second worker takes over when the lease expires
  and finishes the run.

Each demo prints the run's history, the number of purchase orders and the
number of LLM calls. Both numbers should be 1. Neither demo needs
`make server`; start it to look at their runs in the viewer. A demo refuses to
start while other runs are unfinished, and says how to finish them.

`make loadtest` starts its own API server on localhost:8081 and four workers.
It kills `worker-2` once half the runs have completed, and starts it again.

When the runs have finished, it checks from the database that:

- every run completed;
- every run has exactly 10 step results;
- no step result was saved twice.

It also prints the throughput, latency and recovery numbers in BENCHMARKS.md.

The workflow's LLM is a mock by default (`LLM=mock`), which picks the cheapest
quote. To use a local model in [Ollama](https://ollama.com), installed
separately:

```sh
LLM=ollama OLLAMA_MODEL=<model> make crash-demo
```

### The viewer

`make server` serves a read-only viewer at http://localhost:8080/ui:

- **Overview**:
  - counts of runs by status, duplicated steps (always 0) and LLM calls avoided
    by replay;
  - charts over the last 15 minutes, hour, day or all time: steps per minute
    (executed or from history), lost leases and their recovery time, step
    latency (p50 to p99, with waits shown apart), and runs in flight;
  - the last 5 recoveries.
- **Runs**: the runs, newest first, filtered by status, each with a small strip
  of its leases that marks where one was lost.
- **A run**:
  - its replay strip, one lane per lease, with solid boxes for steps that ran,
    outlined boxes for steps taken from history, and a vermilion line where a
    lease was lost;
  - two views of the strip: Sequence lists the steps in order, and Time sizes
    them by how long they took;
  - below the strip, every history event, with details on click.

Pages refresh every 2 seconds while a run is active.

### Traces and events

Each run is one trace in Jaeger, at http://localhost:16686, with a span for
each step, whichever worker ran it. `replay show <run>` prints the link.

Every state change of a run is published to the Redpanda topic
`replay.events`, keyed by run ID: started, step completed, waiting, completed
and failed. `make events` prints them all.

## Running it yourself

```sh
make migrate
make server      # the HTTP API and the viewer (/ui), on localhost:8080
make mocks       # the quotes service and ERP, on localhost:8090
make worker
go run ./cmd/replay start procurement
go run ./cmd/replay list
go run ./cmd/replay signal <run> approval
go run ./cmd/replay show <run>
```

Run each long-running command in its own terminal. `go run ./cmd/replay` lists
every command and the environment variables they read.

A workflow is a plain Go function. Abridged from the procurement example:

```go
func(ctx *workflow.Context, _ json.RawMessage) (any, error) {
    quotes, err := workflow.Step(ctx, "get_quotes", func(ctx context.Context) ([]Quote, error) {
        return call[[]Quote](ctx, "GET", url+"/quotes", nil)
    })
    ...
    reply, err := workflow.LLM(ctx, "llm_pick_vendor", prompt(quotes), check)
    ...
    _, err = workflow.WaitForSignal[json.RawMessage](ctx, "approval")
    ...
    return workflow.Step(ctx, "create_po", func(ctx context.Context) (Order, error) {
        return call[Order](ctx, "POST", url+"/orders", quote) // sends workflow.IdempotencyKey(ctx)
    })
}
```

`make test` runs the tests. They need Docker: they start PostgreSQL, and
Redpanda for the event tests, with testcontainers. They include:

- a crash after each step of the procurement workflow;
- a worker paused past its lease, whose late write is rejected;
- a worker killed while a run waits for approval;
- runs whose events must all reach Redpanda, in order;
- a 50-run load test with a worker crash.

GitHub Actions runs them on every push, with the race detector.

## Guarantees

- **Steps run at least once, not exactly once.** A step whose result is saved
  never runs again for that run: replay returns the saved result. But if a
  worker dies after a step has done its work and before the result is saved,
  the next worker runs the step again.
- **Each step's result is saved once.** Every history write happens in one
  transaction that first checks the writer's lease and fencing token. A worker
  whose lease has expired cannot write, even if it wakes up later. A unique
  index also allows only one `step.completed` per step.
- **Side effects need idempotency keys.** `workflow.IdempotencyKey(ctx)` is
  the same every time a step runs, and different for every other step. Send it
  with outside calls, so that the other system can drop duplicates. The demo's
  ERP does this, so a `create_po` that runs again never makes a second order.
- **Not exactly-once.** Replay does not make outside effects happen exactly
  once. It makes them happen at least once, with a key that lets the other
  system make them idempotent.
- **Events are published at least once, and only if their state change
  committed.** Consumers drop duplicates by `event_id`.

## Known limits

- **At least once.** See Guarantees. An LLM call made just before a crash is
  made again. The token budget counts both replies, unless the worker dies
  before the first reply's tokens are saved.
- **Determinism is checked by step ID only.** Workflow code must be
  deterministic: anything that can vary (the time, random numbers, network
  calls) must be inside a step. On replay, if the code calls a different step
  than history has at that point, or returns before calling all of them, the
  run fails at once with `non-determinism detected: expected <history step>,
  got <code step>`. The check compares step names and their order, not what
  the code does between steps or passes to them. Code that calls the same
  steps but decides differently is not caught.
- **Versioning is all or nothing.** Each workflow declares a version (1 by
  default), and new runs store it. A worker fails a run whose version differs
  from its own (`version mismatch: run v1, worker v2`) without running it.
  There is no way to keep old runs going on old code next to new runs, and no
  migration: bump the version only when the runs in progress may fail.
- **No cancellation and no child workflows.** There is no way to cancel or
  reset a run from the API or the viewer.
- **One PostgreSQL, polling.** All workers share one database and poll it
  every 200 ms. There is no sharding and no push notification. Each worker
  runs one run at a time.
- **Recovery waits for the lease.** A dead worker's run is free once its lease
  (10 s by default) expires. A worker's reaper finds it within a third of a
  lease after that: about 11 s in the load test.
- **Retries are fixed.** A step that fails is tried up to 5 times, with full
  jitter backoff from 1 s up to 1 minute. Neither number can be set per step.
- **Panics in goroutines started by a step** are not caught, and crash the
  worker.
- **Tracing.** A worker that is killed loses the spans it has not sent yet,
  about a second's worth. A run that never ends has no root span, so Jaeger
  shows its step spans without a parent.
- **No authentication** on the HTTP API or the viewer. Both are meant for
  localhost.
- **History is never deleted or compacted.** The viewer's overview reads the
  history of every run in the chosen range, so it is not built for very large
  datasets.
- **`make loadtest` has been run on Windows (Git Bash) only.** The script uses
  `kill -9` on Linux, but it has not been run there.
- **The benchmark numbers come from one laptop.** Everything ran on one
  machine, Docker included. The load-test steps are a 3 ms sleep, not real
  work.
- **The schema includes a table that only the load test uses,**
  `loadtest_attempts`, in which the load test's steps record each attempt so
  that steps run again after a crash can be counted.

## Compared with Temporal

Replay was built to learn how durable execution works inside. It follows the
same idea as [Temporal](https://temporal.io): an event history that workers
replay to rebuild a run's state. It has a small fraction of the features.

| | Replay | Temporal |
|---|---|---|
| History and replay of deterministic workflow code | yes | yes |
| Leases, retries with backoff, durable timers, signals | yes | yes |
| Changing code under running workflows | a version number per workflow; runs of another version fail | patching and worker versioning keep old runs going |
| Sharding and scaling past one database | no | yes |
| Child workflows, cancellation | no | yes |
| SDKs | Go only, in this repo | mature SDKs for Go, Java, TypeScript, Python, .NET and more |
| Queries, updates, schedules, search over runs | no | yes |
| Production use | none | years, at large companies |
| Setup | one Go binary and PostgreSQL | a cluster of services, or Temporal Cloud |

If you need durable execution in production, use Temporal.

## Phase 2

Planned, not built:

- a gRPC API and a Python client;
- Prometheus and Grafana metrics (the numbers now come from the history
  table);
- a chaos script that kills random workers during the load test (now one
  worker is killed once).
