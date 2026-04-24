import os
import json
import uuid
import time
import random
import logging
import threading
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
import uvicorn

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer, SerializationContext, MessageField

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
log = logging.getLogger("producer")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = os.getenv("KAFKA_TOPIC", "movie-events")
GEN_ENABLED = os.getenv("GENERATOR_ENABLED", "true").lower() == "true"
GEN_INTERVAL_MS = int(os.getenv("GENERATOR_INTERVAL_MS", "200"))
GEN_USERS = int(os.getenv("GENERATOR_USERS", "50"))
GEN_MOVIES = int(os.getenv("GENERATOR_MOVIES", "20"))

AVRO_SCHEMA = {
    "type": "record",
    "name": "MovieEvent",
    "namespace": "com.cinema.analytics",
    "fields": [
        {"name": "event_id", "type": {"type": "string", "logicalType": "uuid"}},
        {"name": "user_id", "type": "string"},
        {"name": "movie_id", "type": "string"},
        {"name": "event_type", "type": {
            "type": "enum",
            "name": "EventType",
            "symbols": ["VIEW_STARTED", "VIEW_FINISHED", "VIEW_PAUSED", "VIEW_RESUMED", "LIKED", "SEARCHED"]
        }},
        {"name": "timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "device_type", "type": {
            "type": "enum",
            "name": "DeviceType",
            "symbols": ["MOBILE", "DESKTOP", "TV", "TABLET"]
        }},
        {"name": "session_id", "type": "string"},
        {"name": "progress_seconds", "type": ["null", "int"], "default": None}
    ]
}
AVRO_SCHEMA_STR = json.dumps(AVRO_SCHEMA)

EVENT_TYPES = ["VIEW_STARTED", "VIEW_FINISHED", "VIEW_PAUSED", "VIEW_RESUMED", "LIKED", "SEARCHED"]
DEVICES = ["MOBILE", "DESKTOP", "TV", "TABLET"]


def to_dict(obj, ctx):
    return obj


sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
avro_serializer = AvroSerializer(sr_client, AVRO_SCHEMA_STR, to_dict)
string_serializer = StringSerializer("utf_8")

producer_conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "acks": "all",
    "retries": 10,
    "retry.backoff.ms": 200,
    "enable.idempotence": True,
    "linger.ms": 10,
    "compression.type": "lz4",
}
producer = Producer(producer_conf)


def validate_event(ev: dict) -> None:
    required = ["event_id", "user_id", "movie_id", "event_type", "timestamp", "device_type", "session_id"]
    for f in required:
        if f not in ev or ev[f] is None:
            raise ValueError(f"missing required field: {f}")
    if ev["event_type"] not in EVENT_TYPES:
        raise ValueError(f"invalid event_type: {ev['event_type']}")
    if ev["device_type"] not in DEVICES:
        raise ValueError(f"invalid device_type: {ev['device_type']}")


def delivery_report(err, msg):
    if err is not None:
        log.error(f"delivery failed: {err}")
    else:
        log.info(f"published offset={msg.offset()} partition={msg.partition()}")


def publish_event(ev: dict) -> str:
    validate_event(ev)
    # partition key = user_id to preserve order per user
    key = ev["user_id"]
    value_bytes = avro_serializer(ev, SerializationContext(TOPIC, MessageField.VALUE))
    key_bytes = string_serializer(key)
    producer.produce(
        topic=TOPIC,
        key=key_bytes,
        value=value_bytes,
        on_delivery=delivery_report,
    )
    producer.poll(0)
    log.info(f"event_id={ev['event_id']} event_type={ev['event_type']} ts={ev['timestamp']}")
    return ev["event_id"]


# ---------- HTTP API ----------
app = FastAPI(title="Movie Events Producer")


class EventIn(BaseModel):
    event_id: Optional[str] = None
    user_id: str
    movie_id: str
    event_type: str
    timestamp: Optional[int] = None
    device_type: str
    session_id: str
    progress_seconds: Optional[int] = None


@app.get("/health")
def health():
    return {"ok": True}


@app.post("/events")
def post_event(e: EventIn):
    ev = e.model_dump()
    if not ev.get("event_id"):
        ev["event_id"] = str(uuid.uuid4())
    if not ev.get("timestamp"):
        ev["timestamp"] = int(datetime.now(tz=timezone.utc).timestamp() * 1000)
    try:
        eid = publish_event(ev)
    except ValueError as err:
        raise HTTPException(status_code=400, detail=str(err))
    except Exception as err:
        log.exception("publish error")
        raise HTTPException(status_code=500, detail=f"publish error: {err}")
    return {"event_id": eid, "status": "published"}


@app.post("/flush")
def flush():
    producer.flush(10)
    return {"ok": True}


# ---------- Generator ----------
class UserSession:
    def __init__(self, user_id: str):
        self.user_id = user_id
        self.device = random.choice(DEVICES)
        self.session_id = str(uuid.uuid4())
        self.movie_id = None
        self.progress = 0
        self.state = "idle"  # idle, playing, paused, finished

    def step(self):
        now = int(datetime.now(tz=timezone.utc).timestamp() * 1000)

        def make(etype, progress=None):
            return {
                "event_id": str(uuid.uuid4()),
                "user_id": self.user_id,
                "movie_id": self.movie_id or "none",
                "event_type": etype,
                "timestamp": now,
                "device_type": self.device,
                "session_id": self.session_id,
                "progress_seconds": progress,
            }

        if self.state == "idle":
            if random.random() < 0.15:
                return make("SEARCHED")
            self.movie_id = f"movie_{random.randint(1, GEN_MOVIES)}"
            self.progress = 0
            self.state = "playing"
            return make("VIEW_STARTED", 0)
        if self.state == "playing":
            self.progress += random.randint(30, 180)
            r = random.random()
            if r < 0.15:
                self.state = "paused"
                return make("VIEW_PAUSED", self.progress)
            if r < 0.25 or self.progress > 3600:
                self.state = "idle"
                ev = make("VIEW_FINISHED", self.progress)
                if random.random() < 0.35:
                    self.session_id = str(uuid.uuid4())
                return ev
            if r < 0.30:
                return make("LIKED")
            return make("VIEW_STARTED", self.progress) if self.progress == 0 else make("VIEW_RESUMED", self.progress)
        if self.state == "paused":
            self.state = "playing"
            return make("VIEW_RESUMED", self.progress)
        return make("SEARCHED")


def generator_loop():
    log.info("generator starting")
    # wait for schema registry available
    time.sleep(3)
    users = [UserSession(f"user_{i}") for i in range(1, GEN_USERS + 1)]
    while True:
        try:
            u = random.choice(users)
            ev = u.step()
            publish_event(ev)
        except Exception as e:
            log.error(f"generator error: {e}")
            time.sleep(1)
        time.sleep(GEN_INTERVAL_MS / 1000.0)


if __name__ == "__main__":
    if GEN_ENABLED:
        t = threading.Thread(target=generator_loop, daemon=True)
        t.start()
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")
