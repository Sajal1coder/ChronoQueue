param(
    [Parameter(Position = 0)]
    [ValidateSet("up", "down", "restart", "logs", "migrate", "chaos", "bench", "test-integration", "help")]
    [string]$Target = "help"
)

$ErrorActionPreference = "Stop"

switch ($Target) {
    "up" {
        docker compose up -d --build postgres api worker prometheus
        Write-Host "Waiting for API readiness at http://localhost:8080/readyz..."
        $ready = $false
        for ($i = 0; $i -lt 30; $i++) {
            try {
                $resp = Invoke-RestMethod -Uri "http://localhost:8080/readyz" -TimeoutSec 2
                if ($resp.status -eq "ready") {
                    $ready = $true
                    break
                }
            } catch {
                Start-Sleep -Seconds 1
            }
        }
        if (-not $ready) {
            throw "Timed out waiting for http://localhost:8080/readyz"
        }
        Write-Host "ChronoQueue is ready at http://localhost:8080 (Prometheus: http://localhost:9090)"
    }
    "down" {
        docker compose down -v --remove-orphans
    }
    "restart" {
        docker compose down -v --remove-orphans
        & $PSCommandPath up
    }
    "logs" {
        docker compose logs -f
    }
    "migrate" {
        docker compose run --rm api /app/bin/api --migrate-only
    }
    "chaos" {
        docker compose stop worker
        try {
            docker compose run --rm --build tools bash /app/scripts/chaos_test.sh
        } finally {
            docker compose start worker
        }
    }
    "bench" {
        docker compose stop worker
        try {
            docker compose run --rm --build tools /app/bin/bench --jobs 10000 --workers 4 --concurrency 16 --mode concurrent
        } finally {
            docker compose start worker
        }
    }
    "test-integration" {
        docker compose up -d --wait postgres
        docker compose stop worker
        try {
            docker build --target builder -t chronoqueue-builder .
            docker run --rm --network distributed_queue_default -e DATABASE_URL="postgres://chronoqueue:chronoqueue@postgres:5432/chronoqueue?sslmode=disable" -w /src chronoqueue-builder /build/chronoqueue_integration_tests
        } finally {
            docker compose start worker
        }
    }
    default {
        Write-Host "Usage: .\run.ps1 <target>"
        Write-Host ""
        Write-Host "Targets:"
        Write-Host "  up                Build C++20 images, run unit tests, start Postgres + API + worker + Prometheus"
        Write-Host "  down              Stop containers and remove volumes"
        Write-Host "  restart           Rebuild and restart all services"
        Write-Host "  logs              Follow container logs"
        Write-Host "  migrate           Apply SQL migrations"
        Write-Host "  chaos             Run 5,000-job SIGKILL chaos test and assert 4 SQL invariants"
        Write-Host "  bench             Run 10,000-job benchmark across 4 workers and print Markdown table"
        Write-Host "  test-integration  Run PostgreSQL integration tests"
    }
}
