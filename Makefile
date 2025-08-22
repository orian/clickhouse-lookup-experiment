BINARY_NAME=data-generator

.PHONY: build run clean deps start-db stop-db

build:
	go build -o $(BINARY_NAME) .

deps:
	go mod tidy
	go mod download

run: build
	./$(BINARY_NAME)

run-small: build
	./$(BINARY_NAME) -person-events=1000000 -behavioural-events=5000000 -workers=4

start-db:
	./start.sh

stop-db:
	docker-compose down

clean:
	rm -f $(BINARY_NAME)
	go clean

test-connection:
	docker-compose exec clickhouse clickhouse-client --database lookup_experiment --query "SELECT count() FROM person_performed_events"
	docker-compose exec clickhouse clickhouse-client --database lookup_experiment --query "SELECT count() FROM behavioural_filter_matched_events"

help:
	@echo "Available targets:"
	@echo "  build         - Build the data generator binary"
	@echo "  deps          - Download and tidy Go dependencies"
	@echo "  run           - Build and run with default settings (400M + 2B records)"
	@echo "  run-small     - Build and run with smaller dataset for testing"
	@echo "  start-db      - Start ClickHouse database"
	@echo "  stop-db       - Stop ClickHouse database"
	@echo "  test-connection - Test database connection and show record counts"
	@echo "  clean         - Clean build artifacts"
	@echo "  help          - Show this help message"