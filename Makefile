.PHONY: help build run test clean docker-build docker-up docker-down

# Default target
help:
	@echo "Available commands:"
	@echo "  build        - Build the Go application"
	@echo "  run          - Run the application locally"
	@echo "  run-sidecar  - Run in sidecar mode (triggers enabled, no HTTP)"
	@echo "  test         - Run tests"
	@echo "  clean        - Clean build artifacts"
	@echo "  docker-build - Build Docker image"
	@echo "  docker-up    - Start services with Docker Compose"
	@echo "  docker-down  - Stop Docker Compose services"
	@echo "  postgres     - Start PostgreSQL container only"
	@echo "  test-http    - Test HTTP API endpoint"
	@echo "  test-db      - Test direct database insert"

# Go commands
build:
	go build -o app .

run:
	export ENABLE_TRIGGERS=false && export RUN_HTTP_SERVER=true && go run .

run-sidecar:
	export ENABLE_TRIGGERS=true && export RUN_HTTP_SERVER=false && go run .

test:
	go test -v ./...

clean:
	rm -f app

# Docker commands
docker-build:
	docker build -t outbox-poc .

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down -v

postgres:
	docker run --name postgres-outbox \
		-e POSTGRES_USER=user \
		-e POSTGRES_PASSWORD=password \
		-e POSTGRES_DB=outboxdb \
		-p 5432:5432 \
		-d postgres:15

# Testing commands
test-http:
	curl -X POST http://localhost:8080/trigger \
		-H "Content-Type: application/json" \
		-d '{"name": "test-org-'$$(date +%s)'", "user_id": 123}'

test-db:
	@echo "Connect to PostgreSQL and run:"
	@echo "psql postgres://user:password@localhost:5432/outboxdb"
	@echo ""
	@echo "Then execute this transaction:"
	@echo "BEGIN;"
	@echo "INSERT INTO organization (id, name, user_id, created_at) VALUES (gen_random_uuid(), 'manual-org', 999, NOW());"
	@echo "INSERT INTO outbox (id, payload, metadata, created_at, scheduled_at, times_attempted)"
	@echo "VALUES (gen_random_uuid(), '{\"event_type\": \"org.created\", \"data\": {\"name\": \"manual-org\", \"user_id\": 999}}'::bytea, '{\"trace_id\": \"manual\"}'::bytea, NOW(), NOW(), 0);"
	@echo "COMMIT;"

# Development helpers
dev-setup: postgres
	@echo "Waiting for PostgreSQL to be ready..."
	@sleep 5
	@echo "PostgreSQL is ready. Run 'make run' or 'make run-sidecar' to start the application."

logs:
	docker-compose logs -f

status:
	docker-compose ps