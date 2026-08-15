.PHONY: help install dev test lint fmt run up down scale load load-open logs clean

help:
	@echo "install   install runtime + dev dependencies"
	@echo "run       run the service locally (memory backend) on :8000"
	@echo "test      run the suite with the coverage gate"
	@echo "lint      ruff check + format check"
	@echo "up        build and start the full stack (LB, API x3, workers x2, Prometheus, Grafana)"
	@echo "scale     scale to API x5 / worker x4"
	@echo "load      closed-loop load test through the load balancer"
	@echo "load-open open-loop load test at a fixed arrival rate (RPS=...)"
	@echo "down      stop the stack and remove volumes"

install:
	python -m pip install -r requirements-dev.txt

run:
	uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload

test:
	pytest

lint:
	ruff check app loadtest tests
	ruff format --check app loadtest tests

fmt:
	ruff format app loadtest tests
	ruff check --fix app loadtest tests

up:
	docker compose up -d --build

scale:
	docker compose up -d --scale api=5 --scale worker=4

down:
	docker compose down -v

logs:
	docker compose logs -f api worker

CONCURRENCY ?= 50
DURATION ?= 30
RPS ?= 500

load:
	python -m loadtest.harness --url http://localhost:8000 \
		--concurrency $(CONCURRENCY) --duration $(DURATION) --wait-drain 120 \
		--json results/closed-loop.json --csv results/closed-loop.csv

load-open:
	python -m loadtest.harness --url http://localhost:8000 \
		--rps $(RPS) --duration $(DURATION) --wait-drain 120 \
		--json results/open-loop.json

clean:
	rm -rf .pytest_cache .ruff_cache htmlcov coverage.xml junit.xml .coverage results
