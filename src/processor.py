import os
import json
import time
from collections import defaultdict
from pathlib import Path
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from confluent_kafka import Consumer, TopicPartition
from prometheus_client import Counter, Histogram, Gauge, start_http_server
from src.common import BROKER, TOPIC, DLQ, Event, setup, producer, send, now
from src.detection import Detector

COUNT = Counter("streamguard_events_total", "Committed events")
ANOM = Counter("streamguard_anomalies_total", "Detected anomalies")
LAT = Histogram("streamguard_processing_seconds", "Processing duration")
LAG = Gauge("streamguard_consumer_lag", "Remaining offsets")

def main():
    setup()
    start_http_server(8000)
    c = Consumer({"bootstrap.servers": BROKER, "group.id": "streamguard-v1", "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([TOPIC])
    p = producer()
    states = defaultdict(Detector)
    archive = Path("/archive")
    archive.mkdir(exist_ok=True)
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        try:
            while True:
                msg = c.poll(1)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(msg.error())
                start = time.monotonic()
                try:
                    e = Event.model_validate_json(msg.value())
                except ValueError as exc:
                    send(p, DLQ, json.dumps({"raw": msg.value().decode(errors="replace"), "error": str(exc)}))
                    c.commit(message=msg, asynchronous=False)
                    continue
                row = db.execute("SELECT z,ewma,ml,anomaly,late FROM events WHERE id=%s", (e.id,)).fetchone()
                fresh = row is None
                if fresh:
                    row = states[(e.source,e.metric)].score(e)
                    db.execute("INSERT INTO events(id,source,metric,ts,value,injected,z,ewma,ml,anomaly,late) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING", (e.id,e.source,e.metric,e.ts,e.value,e.injected,*row))
                record = e.model_dump() | dict(zip(["z","ewma","ml","anomaly","late"],row))
                target = archive / f"{msg.partition()}-{msg.offset()}.parquet"
                tmp = target.with_suffix(".tmp")
                pq.write_table(pa.Table.from_pylist([record]), tmp)
                tmp.replace(target)
                c.commit(message=msg, asynchronous=False)
                COUNT.inc()
                if fresh and row[3]:
                    ANOM.inc()
                    hook = os.getenv("SLACK_WEBHOOK")
                    if hook:
                        try:
                            requests.post(hook,json={"text":f"StreamGuard anomaly: {e.metric} = {e.value:.2f}"},timeout=3).raise_for_status()
                        except requests.RequestException as exc:
                            print("Alert failed", type(exc).__name__)
                _, high = c.get_watermark_offsets(TopicPartition(msg.topic(),msg.partition()),cached=True)
                LAG.set(max(0,high-msg.offset()-1))
                LAT.observe(time.monotonic()-start)
        finally:
            c.close()

if __name__ == "__main__":
    main()
