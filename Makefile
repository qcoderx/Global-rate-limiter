# Convenience wrappers. Everything here also works as a plain docker or
# go command — see README.md.

.PHONY: up down logs test test-unit test-race bench loadtest fmt vet clean

## Bring up the whole stack (Postgres, Redis, 3 API instances, nginx).
up:
	docker compose up --build

down:
	docker compose down -v

logs:
	docker compose logs -f api1 api2 api3

## Full suite inside Docker, including the Redis integration and
## cross-instance race condition tests.
test:
	docker compose up -d redis postgres
	docker compose run --rm tests

## Unit tests only — no Docker, no dependencies. Integration tests skip.
test-unit:
	go test ./... -count=1

## Race detector across every package.
test-race:
	go test -race ./... -count=1

## Benchmarks. Set REDIS_TEST_ADDR to include the real Redis hot path.
bench:
	REDIS_TEST_ADDR=localhost:6379 go test -bench=. -benchmem -run=^$$ ./...

## Load & performance test against the running cluster.
loadtest:
	docker compose run --rm loadtest

fmt:
	go fmt ./...

vet:
	go vet ./...

clean:
	docker compose down -v --remove-orphans
