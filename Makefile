.PHONY: build run test lint up up-otel down

# Local Postgres for tests and `make run`: docker compose up -d postgres
DATABASE_URL ?= postgres://postgres:emailstats@localhost:5432/emailstats?sslmode=disable
DATASET_PATH ?= data/enron_mail_20150507.tar.gz

build:
	go build -o bin/emailstats ./cmd/emailstats

run: build
	DATABASE_URL='$(DATABASE_URL)' EMAIL_DATASET_PATH='$(DATASET_PATH)' ./bin/emailstats

test:
	TEST_DATABASE_URL='$(DATABASE_URL)' go test -race ./...

lint:
	golangci-lint run ./...

up:
	docker compose up --build

# Same as up, plus Grafana with metrics and traces at http://localhost:3000.
up-otel:
	OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-lgtm:4318 docker compose --profile otel up --build

down:
	docker compose --profile otel down
