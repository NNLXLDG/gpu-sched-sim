SHELL := /bin/bash

.PHONY: up down migrate run-api run-analyzer test test-python fmt vet

up:
	docker compose up -d

down:
	docker compose down

migrate:
	go run ./cmd/migrate

run-api:
	go run ./cmd/api

run-analyzer:
	go run ./cmd/analyzer

test:
	go test -race ./...

test-python:
	.venv/bin/pytest -o addopts='' -q

fmt:
	gofmt -w cmd internal test

vet:
	go vet ./...
