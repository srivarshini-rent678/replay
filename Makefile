.PHONY: up test

up:
	docker compose up -d --wait

test:
	go test ./...
