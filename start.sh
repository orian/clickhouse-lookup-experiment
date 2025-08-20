#!/bin/bash

echo "Starting ClickHouse lookup experiment..."

# Start ClickHouse
docker-compose up -d

# Wait for ClickHouse to be ready
echo "Waiting for ClickHouse to be ready..."
until docker-compose exec clickhouse clickhouse-client --query "SELECT 1" >/dev/null 2>&1; do
    echo "Waiting for ClickHouse..."
    sleep 2
done

echo "ClickHouse is ready!"
echo ""
echo "Connection details:"
echo "  HTTP interface: http://localhost:8123"
echo "  Native interface: localhost:9000"
echo "  Database: lookup_experiment"
echo ""
echo "To connect via CLI:"
echo "  docker-compose exec clickhouse clickhouse-client --database lookup_experiment"
echo ""
echo "To view logs:"
echo "  docker-compose logs -f clickhouse"