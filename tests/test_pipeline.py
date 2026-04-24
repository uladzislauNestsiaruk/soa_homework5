"""Integration test: publishes an event via producer HTTP API and verifies it lands in ClickHouse."""
import os
import sys
import time
import uuid
import json
import urllib.request
import urllib.parse
import urllib.error

PRODUCER_URL = os.getenv("PRODUCER_URL", "http://localhost:8000")
CH_URL = os.getenv("CH_URL", "http://localhost:8123")
AGG_URL = os.getenv("AGG_URL", "http://localhost:8001")
PG_DSN = os.getenv("PG_DSN", "postgresql://analytics:analytics@localhost:5432/analytics")
MINIO_URL = os.getenv("MINIO_URL", "http://localhost:9001")


def http(method, url, data=None, headers=None, timeout=15):
    body = None
    if data is not None:
        body = json.dumps(data).encode() if isinstance(data, (dict, list)) else data
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    if data is not None and isinstance(data, (dict, list)):
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read().decode()


def ch_query(sql):
    url = f"{CH_URL}/?query={urllib.parse.quote(sql)}"
    status, body = http("GET", url)
    return body.strip()


def wait_for(check, timeout=60, interval=2, label=""):
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            if check():
                return True
        except Exception as e:
            last_err = e
        time.sleep(interval)
    raise TimeoutError(f"timeout waiting for {label}: {last_err}")


def test_end_to_end():
    print(">> waiting for producer health")
    wait_for(lambda: http("GET", f"{PRODUCER_URL}/health")[0] == 200, timeout=120, label="producer")
    print(">> waiting for clickhouse")
    wait_for(lambda: ch_query("SELECT 1") == "1", timeout=120, label="clickhouse")

    marker_user = f"test_user_{uuid.uuid4().hex[:8]}"
    event = {
        "user_id": marker_user,
        "movie_id": "test_movie_1",
        "event_type": "VIEW_STARTED",
        "device_type": "DESKTOP",
        "session_id": f"sess_{uuid.uuid4().hex[:8]}",
        "progress_seconds": 0,
    }
    print(f">> publishing event for user_id={marker_user}")
    status, body = http("POST", f"{PRODUCER_URL}/events", data=event)
    assert status == 200, f"producer returned {status}: {body}"
    resp = json.loads(body)
    event_id = resp["event_id"]
    print(f"   event_id={event_id}")

    http("POST", f"{PRODUCER_URL}/flush")

    print(">> verifying event landed in ClickHouse")

    def check_event():
        q = f"SELECT count() FROM analytics.movie_events WHERE user_id = '{marker_user}'"
        c = ch_query(q)
        return int(c) >= 1

    wait_for(check_event, timeout=120, interval=2, label="event in ClickHouse")
    print("   OK: event found in ClickHouse")

    # Verify aggregation
    print(">> triggering aggregation recompute")
    status, body = http("POST", f"{AGG_URL}/recompute", data={})
    assert status == 200, f"recompute failed: {body}"
    print(f"   {body}")

    print(">> checking aggregates in PostgreSQL")
    status, body = http("GET", f"{AGG_URL}/aggregates")
    rows = json.loads(body)
    assert any(r["metric_name"] == "dau" for r in rows), "dau metric missing"
    print(f"   found {len(rows)} aggregate rows, DAU present")

    # S3 export
    print(">> triggering S3 export")
    from datetime import datetime, timezone
    today = datetime.now(tz=timezone.utc).date().isoformat()
    status, body = http("POST", f"{AGG_URL}/export?d={today}", data={})
    assert status == 200, f"export failed: {body}"
    print(f"   {body}")

    print("\nALL TESTS PASSED")


if __name__ == "__main__":
    try:
        test_end_to_end()
    except Exception as e:
        print(f"TEST FAILED: {e}", file=sys.stderr)
        sys.exit(1)
