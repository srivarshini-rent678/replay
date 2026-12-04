# Replay
Durable execution engine in Go (mini-Temporal). A workflow is a sequence of steps; each step's result is saved to Postgres. If a worker crashes, another worker replays history and skips finished steps. PLAN.md is the spec.

Stack: Go 1.23, pgx/v5, PostgreSQL 16, Redpanda, Jaeger (docker compose), testcontainers-go. Ask before adding any dependency a prompt doesn't name.
Layout: cmd/replay (one binary: worker, server, CLI subcommands) · sdk/workflow · internal/{store,queue,worker,api,ui} · examples/procurement · migrations/ (embedded SQL, tiny runner).

Rules:
- Step ID = step name + call sequence number in the run. Replay must be deterministic.
- Each state change happens in one DB transaction.
- Run `go test ./...` before every commit; never commit with failing tests.
- Small commits, conventional messages. Build only the current milestone.
- Never claim in docs anything that isn't implemented.
