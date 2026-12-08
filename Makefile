SHELL := /bin/bash
COMPOSE ?= docker compose
TEST_DATABASE_URL ?= postgres://headway:headway@localhost:15432/headway_test?sslmode=disable

.PHONY: help up down logs ps build lint test test-integration

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk -F':.*?## ' '{printf "  %-20s %s\n", $$1, $$2}'

up: ## Build and start the whole stack, wait until healthy
	$(COMPOSE) up -d --build --wait

down: ## Stop everything and delete data
	$(COMPOSE) --profile test --profile harness down -v --remove-orphans

logs: ## Follow logs of the app services
	$(COMPOSE) logs -f api worker-1 worker-2

ps: ## Show service status
	$(COMPOSE) ps

build: ## Build the binary locally
	go build -o bin/headway ./cmd/headway

lint: ## gofmt + go vet
	@out="$$(gofmt -l cmd internal)"; if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi
	go vet ./...

test: ## Unit tests (integration tests skip without a database)
	go test -race -count=1 ./...

test-integration: ## All tests against a throwaway Postgres
	$(COMPOSE) --profile test up -d --wait postgres-test
	HEADWAY_TEST_DATABASE_URL='$(TEST_DATABASE_URL)' go test -race -count=1 ./...
