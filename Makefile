.PHONY: up test migrate worker server mocks events demo crash-m2 crash-demo loadtest

up:
	docker compose up -d --wait

test:
	go test ./...

migrate: up
	go run ./cmd/replay migrate

worker:
	go run ./cmd/replay worker $(ARGS)

server:
	go run ./cmd/replay server $(ARGS)

mocks:
	go run ./cmd/replay mocks $(ARGS)

# Print every event workers have published to Redpanda, then new ones as they come.
events:
	go run ./cmd/replay events

# Run a procurement run from start to end through the HTTP API, approving it
# when it asks.
demo: migrate
	go run ./cmd/replay demo

# Kill one of two workers in the middle of a run; the other one finishes it.
crash-m2: migrate
	go run ./cmd/replay crash-m2

# Kill a worker after the LLM step of a procurement run; another one finishes it.
crash-demo: migrate
	go run ./cmd/replay crash-demo

# 1,000 runs of 10 steps on 4 workers, with one worker killed halfway; see
# BENCHMARKS.md. RUNS, STEPS and TRACING=on change it: see scripts/loadtest.sh.
loadtest:
	bash scripts/loadtest.sh
