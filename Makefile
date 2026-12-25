SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

DATABASE_URL ?= postgres://chronoqueue:chronoqueue@localhost:5432/chronoqueue?sslmode=disable
API_URL      ?= http://localhost:8080
BUILD_DIR    ?= build
WORKER_BIN   ?= ./$(BUILD_DIR)/bin/worker
BENCH_BIN    ?= ./$(BUILD_DIR)/bin/bench

.PHONY: help up down restart logs migrate build test test-tsan test-integration chaos chaos-local bench bench-local clean

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

up: ## Start PostgreSQL 16, C++20 API, worker, and Prometheus via Docker Compose
	docker compose up -d --build postgres api worker prometheus
	@echo "Waiting for API readiness..."
	@for i in $$(seq 1 30); do \
		if curl -sf $(API_URL)/readyz >/dev/null 2>&1; then \
			echo "ChronoQueue is ready at $(API_URL) (Prometheus: http://localhost:9090)"; \
			exit 0; \
		fi; \
		sleep 1; \
	done; \
	echo "Timed out waiting for $(API_URL)/readyz"; exit 1

down: ## Stop all containers and remove volumes
	docker compose down -v --remove-orphans

restart: ## Rebuild and restart all services
	$(MAKE) down && $(MAKE) up

logs: ## Follow Docker Compose logs
	docker compose logs -f

migrate: ## Apply SQL migrations via the API binary
	docker compose run --rm api /app/bin/api --migrate-only

build: ## Configure and compile C++20 binaries + tests into ./build/bin
	cmake -B $(BUILD_DIR) -G Ninja -DCMAKE_BUILD_TYPE=Release -DCHRONOQUEUE_BUILD_TESTS=ON
	cmake --build $(BUILD_DIR) -j$$(nproc)

test: build ## Run GoogleTest unit tests
	ctest --test-dir $(BUILD_DIR) -R unit_tests --output-on-failure

test-tsan: ## Compile and run unit tests with ThreadSanitizer (-fsanitize=thread)
	cmake -B $(BUILD_DIR)-tsan -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DCHRONOQUEUE_ENABLE_TSAN=ON -DCHRONOQUEUE_BUILD_TESTS=ON
	cmake --build $(BUILD_DIR)-tsan -j$$(nproc)
	ctest --test-dir $(BUILD_DIR)-tsan -R unit_tests --output-on-failure

test-integration: build ## Run PostgreSQL integration tests (requires DATABASE_URL)
	DATABASE_URL="$(DATABASE_URL)" ctest --test-dir $(BUILD_DIR) -R integration_tests --output-on-failure

chaos: ## Run 5,000-job SIGKILL chaos test in Docker against live Postgres & API
	docker compose stop worker
	docker compose run --rm --build tools bash /app/scripts/chaos_test.sh
	docker compose start worker

chaos-local: build ## Run 5,000-job SIGKILL chaos test using local C++ binaries & psql
	DATABASE_URL="$(DATABASE_URL)" API_URL="$(API_URL)" WORKER_BIN="$(WORKER_BIN)" bash scripts/chaos_test.sh

bench: ## Run 10,000-job benchmark across 4 workers and print Markdown table
	docker compose stop worker
	docker compose run --rm --build tools /app/bin/bench --jobs 10000 --workers 4 --concurrency 16 --mode concurrent
	docker compose start worker

bench-local: build ## Run 10,000-job benchmark locally
	$(BENCH_BIN) --db-url "$(DATABASE_URL)" --jobs 10000 --workers 4 --concurrency 16 --mode concurrent

clean: ## Remove CMake build artifacts
	rm -rf $(BUILD_DIR) $(BUILD_DIR)-tsan
