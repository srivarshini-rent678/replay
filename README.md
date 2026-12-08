# Replay

A durable execution engine in Go: a small version of what Temporal does. A
workflow is a sequence of steps, and each step's result is saved to PostgreSQL.
If a worker crashes, another one replays the run's history and continues from
the last finished step. A run can also sleep or wait for a signal, such as an
approval, without holding a worker.

## Quick start

You need Go 1.23+, Docker and make. No accounts or API keys.

```sh
make up          # start PostgreSQL, Redpanda and Jaeger
make demo
make crash-demo
```

Both demos run a [procurement workflow](examples/procurement/workflow.go): get
quotes, let an LLM pick a vendor, wait for a manager's approval, create a
purchase order.

- `make demo` starts a run through the HTTP API. A worker runs it until it asks
  for approval, and exits. The demo sends the approval signal, a second worker
  finishes the run, and the demo shows it.
- `make crash-demo` approves the run in advance and kills the first worker right
  after the LLM step. A second worker takes over and finishes the run.

Each demo prints the run's history, the number of purchase orders and the number
of LLM calls. Both numbers should be 1.

Each run is one trace in Jaeger, at http://localhost:16686, with a span for each
step, whichever worker ran it. `replay show` prints the link to the trace.

Every state change of a run (started, step completed, waiting, completed,
failed) is also published to the Redpanda topic `replay.events`, keyed by run
ID. `make events` prints them all.

`make server` also serves a read-only viewer at http://localhost:8080/ui:

- **Overview**: counts of runs by status, duplicated steps (always 0) and LLM
  calls avoided by replay; charts of steps per minute (executed or from
  history), lost leases and their recovery time, step latency (p50 to p99,
  with signal and timer waits summed up apart) and runs in flight, over the
  last 15 minutes, hour, day or all time, zoomed to when there was activity;
  and the last 5 recoveries of all time.
- **Runs**: the runs, newest first, by status, each with a small strip of its
  leases that marks where one was lost.
- **A run**: its replay strip, one lane per lease, with solid bars for steps
  that ran, outlined bars for steps taken from history and a vermilion seam
  where a worker was lost. The strip has two views: Sequence (the default)
  lists the steps in order, each as wide as its name, with its duration under
  it and a divider between lanes that says why the next lease began (a lost
  lease, or a resume after a signal or timer); Time sizes steps by how long
  they took. Below it, every history event, with details on click; a result
  that is JSON inside a string is shown as that JSON.

Pages refresh themselves every 2 seconds while a run is active.

The LLM is a mock by default, which picks the cheapest quote. To use a local
model in [Ollama](https://ollama.com):

```sh
LLM=ollama OLLAMA_MODEL=<model> make crash-demo
```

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
every command. `make test` runs the tests, which need Docker; they include a
crash after each step of the workflow, a worker killed while a run waits
for approval, runs whose events must all reach Redpanda in order, and a 50-run
load test with a worker crash.

`make loadtest` runs 1,000 workflows of 10 steps on 4 workers, kills one worker
halfway and checks from the database that no run was lost and no step result
saved twice. [BENCHMARKS.md](BENCHMARKS.md) has the numbers from one laptop.

## Known limits

- Steps run at least once, not exactly once. If a worker dies after a step has
  done its work but before the result is saved, the step runs again. Purchase
  orders are not duplicated, because the ERP drops repeated idempotency keys. An
  LLM call in that position is made twice. The token budget counts both replies,
  unless the worker dies before the first reply's tokens are saved.
- Workflow code must be deterministic, and must not change while a run is in
  progress.
- Panics in goroutines started by a step are not caught and crash the worker.
- A worker that is killed loses the spans it has not sent yet, about a second's
  worth. A run that never ends has no root span, so Jaeger shows its step spans
  without a parent.
