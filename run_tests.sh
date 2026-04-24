#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo "========================================="
echo " 1. Check stack is up"
echo "========================================="
if ! docker compose ps --services --status running | grep -q producer; then
  echo "Stack is not running. Launching with ./run.sh ..."
  ./run.sh
  echo "Waiting 30s for producer and aggregator to start..."
  sleep 30
fi

echo
echo "========================================="
echo " 2. Verify Kafka topic and schema"
echo "========================================="
echo "-- Topics on kafka1:"
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic movie-events
echo
echo "-- Schema Registry subjects:"
curl -s http://localhost:8081/subjects | sed 's/,/\n/g'
echo
echo "-- Registered Avro schema (movie-events-value, latest):"
curl -s http://localhost:8081/subjects/movie-events-value/versions/latest | python3 -m json.tool || true

echo
echo "========================================="
echo " 3. End-to-end pipeline test"
echo "========================================="
python3 tests/test_pipeline.py

echo
echo "========================================="
echo " 4. ClickHouse data sanity check"
echo "========================================="
echo "-- Event count in ClickHouse:"
curl -s 'http://localhost:8123/?query=SELECT%20count()%20FROM%20analytics.movie_events'
echo
echo "-- Event types distribution:"
curl -s --data-urlencode "query=SELECT event_type, count() FROM analytics.movie_events GROUP BY event_type ORDER BY count() DESC FORMAT PrettyCompact" http://localhost:8123/

echo
echo "========================================="
echo " 5. PostgreSQL aggregates"
echo "========================================="
docker exec postgres psql -U analytics -d analytics -c "SELECT metric_date, metric_name, dimension, value, computed_at FROM aggregates ORDER BY metric_date DESC, metric_name LIMIT 30;"

echo
echo "========================================="
echo " 6. S3 (MinIO) export listing"
echo "========================================="
NETWORK=$(docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' minio 2>/dev/null || echo "")
if [[ -n "$NETWORK" ]]; then
  docker run --rm --network "$NETWORK" --entrypoint sh minio/mc:RELEASE.2024-10-08T09-37-26Z \
    -c "mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null && mc ls -r local/movie-analytics/ || true"
else
  echo "(minio container not found, skipping listing)"
fi

echo
echo "========================================="
echo " 7. Kafka replication: broker info"
echo "========================================="
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic movie-events | grep -E "ReplicationFactor|Partition"

echo
echo "All checks finished."
echo "Open Grafana at http://localhost:3000 to see dashboards."
