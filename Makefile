.PHONY: up test migrate

up:
	docker compose up -d --wait

test:
	go test ./...

migrate: up
	go run ./cmd/replay migrate
