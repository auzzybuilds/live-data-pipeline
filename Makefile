VENV := .venv
PY := $(VENV)/bin/python
PIP := $(VENV)/bin/pip
DOCKER ?= docker
export BROKER_BACKEND ?= sqlite
export SQLITE_QUEUE_PATH ?= .local/queue.db
export DATABASE_URL ?= $(shell cat .local/database_url 2>/dev/null)

.PHONY: help install local-db test producer consumer dashboard docker-up docker-down

help:
	@echo "make install     Create .venv and install runtime + dev dependencies"
	@echo "make local-db    Start bundled local PostgreSQL and write .local/database_url"
	@echo "make test        Run pytest (set TEST_DATABASE_URL for PostgreSQL integration tests)"
	@echo "make producer    Run the producer in the foreground (INTERVAL=5 by default)"
	@echo "make consumer    Run the consumer in the foreground"
	@echo "make dashboard   Run the dashboard on http://localhost:8000"
	@echo "make docker-up   Start Kafka + Postgres + producer + consumer + dashboard"
	@echo "make docker-down Stop the Docker stack (keeps the Postgres volume)"

install:
	python3 -m venv $(VENV)
	$(PY) -m pip install -q --upgrade pip
	$(PIP) install -q -r requirements-dev.txt

local-db:
	$(PY) scripts/local_postgres.py

test:
	$(PY) -m pytest -q

producer:
	$(PY) -m pipeline.producer --interval $(or $(INTERVAL),5)

consumer:
	$(PY) -m pipeline.consumer

dashboard:
	$(PY) -m pipeline.dashboard

docker-up:
	$(DOCKER) compose up --build

docker-down:
	$(DOCKER) compose down
