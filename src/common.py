import os
from datetime import datetime, timezone
from pydantic import BaseModel, ConfigDict, AwareDatetime, FiniteFloat
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

BROKER = os.getenv("BROKER", "localhost:19092")
TOPIC = "events"
DLQ = "events.dead"

class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    source: str
    metric: str
    ts: AwareDatetime
    value: FiniteFloat
    injected: bool = False

def now():
    return datetime.now(timezone.utc)

def setup():
    admin = AdminClient({"bootstrap.servers": BROKER})
    for future in admin.create_topics([NewTopic(t, 1, 1) for t in (TOPIC, DLQ)]).values():
        try:
            future.result()
        except Exception as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise

def producer():
    return Producer({"bootstrap.servers": BROKER, "enable.idempotence": True})

def send(p, topic, payload, key=None):
    errors = []
    p.produce(topic, payload, key=key, on_delivery=lambda err, msg: errors.append(err) if err else None)
    if p.flush(15) or errors:
        raise RuntimeError(f"Delivery failed: {errors}")
