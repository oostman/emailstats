.PHONY: build run test lint up down

# Local Postgres for tests and `make run`: docker compose up -d postgres
DATABASE_URL ?= postgres://postgres:enron@localhost:5432/enron?sslmode=disable
DATASET_PATH ?= data/enron_mail_20150507.tar.gz

build:
	go build -o bin/enron ./cmd/enron

run: build
	DATABASE_URL='$(DATABASE_URL)' ENRON_DATASET_PATH='$(DATASET_PATH)' ./bin/enron

test:
	TEST_DATABASE_URL='$(DATABASE_URL)' go test -race ./...

lint:
	golangci-lint run ./...

up:
	docker compose up --build

down:
	docker compose down
