# Replay

A durable execution engine in Go: a small version of what Temporal does. A
workflow is a sequence of steps, and each step's result is saved to PostgreSQL.
If a worker crashes, another one replays the run's history and continues from
the last finished step.

## Quick start

You need Go 1.23+, Docker and make. No accounts or API keys.

```sh
make up          # start PostgreSQL (and Redpanda and Jaeger, not used yet)
make crash-demo
```

The demo runs a [procurement workflow](examples/procurement/workflow.go): get
quotes, let an LLM pick a vendor, create a purchase order. The first worker is
killed right after the LLM step. A second worker takes over and finishes the
run. At the end, the demo prints the run's history, the number of purchase
orders and the number of LLM calls. Both numbers should be 1.

The LLM is a mock by default. To use a local model in [Ollama](https://ollama.com):

```sh
LLM=ollama OLLAMA_MODEL=<model> make crash-demo
```

`go run ./cmd/replay` lists the other commands. `make test` runs the tests,
which need Docker; they include a crash after each step of the workflow.

## Known limits

- Steps run at least once, not exactly once. If a worker dies after a step has
  done its work but before the result is saved, the step runs again. Purchase
  orders are not duplicated, because the ERP drops repeated idempotency keys. An
  LLM call in that position is made twice, and the token budget counts only the
  second.
- Workflow code must be deterministic, and must not change while a run is in
  progress.
- Panics in goroutines started by a step are not caught and crash the worker.
- Workflows cannot wait for timers or signals yet, so the procurement workflow
  has no approval step.
