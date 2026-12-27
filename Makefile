.PHONY: test test-race test-integration chaos ops-mcp build sqlc seed reconcile replay-dlq replay-outbox up down logs benchmark contracts lint

test:
	go test ./...

test-race:
	go test -race ./...

test-integration:
	go test -race -v ./tests/integration/... ./tests/concurrency/... ./tests/chaos/...

chaos:
	go test -race -v ./tests/chaos/...

ops-mcp:
	go run ./cmd/ops-mcp

vet:
	go vet ./...

fmt:
	gofmt -s -w cmd contracts internal pkg tests

contracts:
	go test -v ./contracts/...

lint:
	gofmt -s -l cmd contracts internal pkg tests
	go vet ./...
	node .agents/skills/hallmark/scripts/sloplint.mjs frontend/src --genre editorial

sqlc:
	go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.29.0 generate

build:
	go build ./cmd/...

seed:
	go run ./cmd/seed

reconcile:
	go run ./cmd/reconcile

replay-dlq:
	go run ./cmd/replay --mode=dlq --topic=$(TOPIC)

replay-outbox:
	go run ./cmd/replay --mode=outbox

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f

benchmark:
	powershell -ExecutionPolicy Bypass -File scripts/benchmark.ps1
