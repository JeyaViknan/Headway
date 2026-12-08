SHELL := /bin/bash
COMPOSE ?= docker compose
TEST_DATABASE_URL ?= postgres://headway:headway@localhost:15432/headway_test?sslmode=disable

.PHONY: help up down logs ps build lint test test-integration verify verify-l1 verify-l2 verify-l3 chaos scenario image scan demo-cve-gate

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

lint: ## gofmt + go vet (service and harness)
	@out="$$(gofmt -l cmd internal harness)"; if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi
	go vet ./...
	cd harness && go vet ./...

test: ## Unit tests (integration tests skip without a database)
	go test -race -count=1 ./...
	cd harness && go test -race -count=1 ./...

test-integration: ## All tests against a throwaway Postgres
	$(COMPOSE) --profile test up -d --wait postgres-test
	HEADWAY_TEST_DATABASE_URL='$(TEST_DATABASE_URL)' go test -race -count=1 ./...
	cd harness && go test -race -count=1 ./...

HARNESS = $(COMPOSE) --profile harness run --rm --build harness run

verify: up ## Run every scenario and print the scorecard
	$(HARNESS) all

verify-l1: up ## Level 1 scenarios only
	$(HARNESS) level1

verify-l2: up ## Level 2 scenarios only
	$(HARNESS) level2

verify-l3: up ## Level 3 scenarios only
	$(HARNESS) level3

chaos: up ## Failure-injection scenarios (kill -9, frozen worker, database restart)
	$(HARNESS) chaos

scenario: up ## One scenario: make scenario S=dlq-replay
	$(HARNESS) $(S)

# ---- supply chain ----

TRIVY_IMAGE ?= aquasec/trivy:0.77.0
TRIVY = docker run --rm -v /var/run/docker.sock:/var/run/docker.sock -v headway-trivy-cache:/root/.cache $(TRIVY_IMAGE)
SCAN = $(TRIVY) image --scanners vuln --severity CRITICAL --ignore-unfixed --exit-code 1 --no-progress

image: ## Build the service image as headway:local
	docker build -t headway:local .

scan: image ## The CI gate: fail on any fixable CRITICAL CVE in the image
	$(SCAN) headway:local

demo-cve-gate: image ## Watch the gate block an image built on a base with known critical CVEs
	@echo "==> fetching the vulnerability database first, so a network error can't pass for a block"
	$(TRIVY) image --download-db-only --no-progress
	@echo "==> same service, built on alpine:3.14.0 (2021, known critical CVEs)"
	docker build -q --build-arg RUNTIME_BASE=alpine:3.14.0 -t headway:cve-demo .
	@out="$$($(SCAN) headway:cve-demo 2>&1)"; rc=$$?; echo "$$out" | grep -vE '^[0-9TZ:.-]+[[:space:]]+(INFO|WARN)'; \
	 if [ $$rc -eq 0 ]; then echo "==> the gate did not block: this is a bug"; exit 1; \
	 elif echo "$$out" | grep -qE 'CRITICAL: [1-9]'; then echo "==> BLOCKED: critical CVEs found, so CI skips the deploy job for this commit"; \
	 else echo "==> the scan failed without reporting CVEs (see above), so this run demonstrates nothing"; exit 1; fi
	@echo "==> the real image, on distroless static"
	$(SCAN) headway:local && echo "==> PASSED: no fixable critical CVEs, deploy may proceed"
