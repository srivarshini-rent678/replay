# Replay

A durable execution engine in Go. A workflow is a sequence of steps, and each
step's result is saved to PostgreSQL. If a worker crashes, another one replays
the run's history and continues from the last finished step.

## Known limits

- Panics in goroutines started by a step are not caught and crash the worker.
