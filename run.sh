#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo ">> Building and starting the whole pipeline..."
docker compose up -d --build

echo ">> Waiting for services to become healthy..."
for svc in kafka1 kafka2 schema-registry clickhouse postgres minio; do
  for i in {1..60}; do
    state=$(docker inspect -f '{{.State.Health.Status}}' "$svc" 2>/dev/null || echo "starting")
    if [[ "$state" == "healthy" ]]; then
      echo "   $svc: healthy"
      break
    fi
    sleep 2
  done
done

echo
echo "Stack is up. Useful endpoints:"
echo "  Producer HTTP API      -> http://localhost:8000/docs"
echo "  Aggregator HTTP API    -> http://localhost:8001/docs"
echo "  ClickHouse HTTP        -> http://localhost:8123"
echo "  Schema Registry        -> http://localhost:8081/subjects"
echo "  Grafana                -> http://localhost:3000   (anon admin access)"
echo "  MinIO console          -> http://localhost:9002   (minioadmin / minioadmin)"
echo "  PostgreSQL             -> localhost:5432  (analytics / analytics)"
echo
echo "Run tests:  ./run_tests.sh"
