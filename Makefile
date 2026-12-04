.PHONY: up test migrate worker crash-m1

up:
	docker compose up -d --wait

test:
	go test ./...

migrate: up
	go run ./cmd/replay migrate

worker:
	go run ./cmd/replay worker $(ARGS)

# Kill a worker after step 2 of 3, then restart it. The first worker is meant
# to fail, so make ignores its error.
crash-m1: migrate
	go run ./cmd/replay start three-step
	-$(MAKE) --no-print-directory worker ARGS="-drain -lease 3s" REPLAY_CRASH_AFTER=two
	$(MAKE) --no-print-directory worker ARGS="-drain -lease 3s"
