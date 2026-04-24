import os
import io
import csv
import json
import time
import logging
from datetime import datetime, date, timedelta, timezone
from typing import Optional

import clickhouse_connect
import psycopg
import boto3
from botocore.client import Config as BotoConfig
from fastapi import FastAPI, HTTPException, Query
import uvicorn
from apscheduler.schedulers.background import BackgroundScheduler

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
log = logging.getLogger("aggregator")

CH_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CH_DB = os.getenv("CLICKHOUSE_DB", "analytics")
PG_DSN = os.getenv("POSTGRES_DSN", "postgresql://analytics:analytics@postgres:5432/analytics")
INTERVAL = int(os.getenv("SCHEDULE_INTERVAL_SECONDS", "60"))

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_AK = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SK = os.getenv("S3_SECRET_KEY", "minioadmin")
S3_BUCKET = os.getenv("S3_BUCKET", "movie-analytics")


def ch_client():
    return clickhouse_connect.get_client(host=CH_HOST, port=CH_PORT, database=CH_DB)


def pg_conn():
    return psycopg.connect(PG_DSN, autocommit=False)


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_AK,
        aws_secret_access_key=S3_SK,
        config=BotoConfig(signature_version="s3v4"),
        region_name="us-east-1",
    )


# ---------- Metric computation ----------

def compute_for_date(d: date) -> list[tuple]:
    """Return list of (metric_date, metric_name, dimension, value)."""
    ch = ch_client()
    rows: list[tuple] = []
    d_str = d.isoformat()

    # DAU
    r = ch.query(
        "SELECT uniqExact(user_id) FROM movie_events WHERE event_date = %(d)s",
        parameters={"d": d_str},
    ).result_rows
    rows.append((d, "dau", "", float(r[0][0] if r else 0)))

    # Average progress_seconds for VIEW_FINISHED
    r = ch.query(
        """
        SELECT avg(progress_seconds)
        FROM movie_events
        WHERE event_date = %(d)s AND event_type = 'VIEW_FINISHED' AND progress_seconds IS NOT NULL
        """,
        parameters={"d": d_str},
    ).result_rows
    rows.append((d, "avg_view_seconds", "", float(r[0][0] or 0)))

    # Top movies by VIEW_STARTED count
    r = ch.query(
        """
        SELECT movie_id, count() AS c
        FROM movie_events
        WHERE event_date = %(d)s AND event_type = 'VIEW_STARTED'
        GROUP BY movie_id ORDER BY c DESC LIMIT 10
        """,
        parameters={"d": d_str},
    ).result_rows
    for movie_id, c in r:
        rows.append((d, "top_movie_views", movie_id, float(c)))

    # Conversion: VIEW_FINISHED / VIEW_STARTED
    r = ch.query(
        """
        SELECT
            sumIf(1, event_type = 'VIEW_FINISHED') AS f,
            sumIf(1, event_type = 'VIEW_STARTED') AS s
        FROM movie_events WHERE event_date = %(d)s
        """,
        parameters={"d": d_str},
    ).result_rows
    f, s = r[0] if r else (0, 0)
    conv = float(f) / float(s) if s else 0.0
    rows.append((d, "view_conversion", "", conv))

    # Device breakdown (bonus)
    r = ch.query(
        """
        SELECT device_type, uniqExact(user_id)
        FROM movie_events WHERE event_date = %(d)s
        GROUP BY device_type
        """,
        parameters={"d": d_str},
    ).result_rows
    for dev, c in r:
        rows.append((d, "dau_by_device", dev, float(c)))

    # Retention D1 and D7 (window function on first activity date)
    # For users whose first_event_date == d, what fraction had any event on d+1 / d+7
    for n in (1, 7):
        r = ch.query(
            f"""
            WITH cohort AS (
                SELECT user_id, min(event_date) AS first_day
                FROM movie_events
                GROUP BY user_id
                HAVING first_day = %(d)s
            )
            SELECT
                count() AS cohort_size,
                sum(user_id IN (
                    SELECT DISTINCT user_id FROM movie_events
                    WHERE event_date = toDate(%(d)s) + {n}
                )) AS returned
            FROM cohort
            """,
            parameters={"d": d_str},
        ).result_rows
        cohort_size, returned = r[0] if r else (0, 0)
        ret = float(returned) / float(cohort_size) if cohort_size else 0.0
        rows.append((d, f"retention_d{n}", "", ret))

    return rows


def upsert_pg(rows: list[tuple]) -> int:
    if not rows:
        return 0
    retries = 3
    last_err = None
    for attempt in range(retries):
        try:
            with pg_conn() as conn, conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO aggregates(metric_date, metric_name, dimension, value, computed_at)
                    VALUES (%s, %s, %s, %s, now())
                    ON CONFLICT (metric_date, metric_name, dimension)
                    DO UPDATE SET value = EXCLUDED.value, computed_at = EXCLUDED.computed_at
                    """,
                    rows,
                )
                conn.commit()
            return len(rows)
        except Exception as e:
            last_err = e
            log.warning(f"pg upsert failed (attempt {attempt+1}): {e}")
            time.sleep(1 * (attempt + 1))
    raise RuntimeError(f"postgres upsert failed after retries: {last_err}")


def persist_ch_aggregates(rows: list[tuple]):
    """Materialize agg_daily in ClickHouse too."""
    if not rows:
        return
    ch = ch_client()
    data = [[r[0], r[1], r[2], r[3]] for r in rows]
    ch.insert("agg_daily", data, column_names=["metric_date", "metric_name", "dimension", "value"])


def run_for_date(d: date) -> dict:
    start = time.time()
    log.info(f"aggregation cycle start for date={d}")
    rows = compute_for_date(d)
    persist_ch_aggregates(rows)
    n = upsert_pg(rows)
    elapsed = time.time() - start
    log.info(f"aggregation cycle done date={d} rows={n} elapsed={elapsed:.2f}s")
    return {"date": d.isoformat(), "rows": n, "elapsed_seconds": elapsed}


def run_recent():
    """Recalculate today + yesterday (to catch late-arriving events)."""
    today = datetime.now(tz=timezone.utc).date()
    results = []
    for d in (today - timedelta(days=1), today):
        try:
            results.append(run_for_date(d))
        except Exception as e:
            log.exception(f"aggregation for {d} failed: {e}")
    # Also do daily S3 export of yesterday
    try:
        export_to_s3(today - timedelta(days=1))
    except Exception as e:
        log.exception(f"s3 export failed: {e}")
    return results


# ---------- S3 export ----------

def export_to_s3(d: date) -> dict:
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT metric_date, metric_name, dimension, value, computed_at FROM aggregates WHERE metric_date = %s ORDER BY metric_name, dimension",
            (d,),
        )
        rows = cur.fetchall()

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["metric_date", "metric_name", "dimension", "value", "computed_at"])
    for r in rows:
        writer.writerow([r[0].isoformat(), r[1], r[2], r[3], r[4].isoformat()])
    body = buf.getvalue().encode("utf-8")

    key = f"daily/{d.isoformat()}/aggregates.csv"
    s3 = s3_client()
    retries = 3
    last_err = None
    for attempt in range(retries):
        try:
            s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="text/csv")
            log.info(f"s3 export ok: s3://{S3_BUCKET}/{key} ({len(rows)} rows)")
            return {"bucket": S3_BUCKET, "key": key, "rows": len(rows)}
        except Exception as e:
            last_err = e
            log.warning(f"s3 put failed (attempt {attempt+1}): {e}")
            time.sleep(1 * (attempt + 1))
    raise RuntimeError(f"s3 export failed: {last_err}")


# ---------- HTTP ----------

app = FastAPI(title="Aggregation Service")


@app.get("/health")
def health():
    return {"ok": True}


@app.post("/recompute")
def recompute(d: Optional[str] = Query(None, description="YYYY-MM-DD, default today UTC")):
    if d is None:
        target = datetime.now(tz=timezone.utc).date()
    else:
        try:
            target = date.fromisoformat(d)
        except ValueError:
            raise HTTPException(status_code=400, detail="bad date format, want YYYY-MM-DD")
    try:
        result = run_for_date(target)
    except Exception as e:
        log.exception("recompute error")
        raise HTTPException(status_code=500, detail=str(e))
    return result


@app.post("/export")
def export(d: Optional[str] = Query(None)):
    if d is None:
        target = datetime.now(tz=timezone.utc).date() - timedelta(days=1)
    else:
        try:
            target = date.fromisoformat(d)
        except ValueError:
            raise HTTPException(status_code=400, detail="bad date format")
    try:
        return export_to_s3(target)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/aggregates")
def list_aggregates(d: Optional[str] = Query(None)):
    with pg_conn() as conn, conn.cursor() as cur:
        if d:
            cur.execute("SELECT metric_date, metric_name, dimension, value, computed_at FROM aggregates WHERE metric_date = %s", (d,))
        else:
            cur.execute("SELECT metric_date, metric_name, dimension, value, computed_at FROM aggregates ORDER BY metric_date DESC LIMIT 200")
        rows = cur.fetchall()
    return [
        {
            "metric_date": r[0].isoformat(),
            "metric_name": r[1],
            "dimension": r[2],
            "value": r[3],
            "computed_at": r[4].isoformat(),
        }
        for r in rows
    ]


def startup_wait():
    # wait for ClickHouse to be ready
    for _ in range(60):
        try:
            ch_client().query("SELECT 1")
            return
        except Exception:
            time.sleep(2)


if __name__ == "__main__":
    startup_wait()
    scheduler = BackgroundScheduler(timezone="UTC")
    scheduler.add_job(run_recent, "interval", seconds=INTERVAL, next_run_time=datetime.now(tz=timezone.utc) + timedelta(seconds=15))
    scheduler.start()
    uvicorn.run(app, host="0.0.0.0", port=8001, log_level="info")
