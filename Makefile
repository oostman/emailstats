.PHONY: build run reset-db test lint up up-otel down

# Local Postgres for tests and `make run`: docker compose up -d postgres
POSTGRES_PORT ?= 5432
POSTGRES_PASSWORD ?= emailstats
DATABASE_URL ?= postgres://postgres@localhost:$(POSTGRES_PORT)/emailstats?sslmode=disable
TEST_DATABASE_URL ?= $(DATABASE_URL)
export DATABASE_URL TEST_DATABASE_URL
export PGPASSWORD ?= $(POSTGRES_PASSWORD)
DATASET_PATH ?= data/enron_mail_20150507.tar.gz

build:
	go build -o bin/emailstats ./cmd/emailstats

run: build
	EMAIL_DATASET_PATH='$(DATASET_PATH)' ./bin/emailstats

reset-db: build
	./bin/emailstats reset-db

test:
	go test -race ./...

lint:
	golangci-lint run ./...

up:
	docker compose up --build

# Same as up, plus Grafana with metrics and traces at http://localhost:3000.
up-otel:
	OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-lgtm:4318 docker compose --profile otel up --build

down:
	docker compose --profile otel down
