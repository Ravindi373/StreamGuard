import json
import math
import os
import random
import threading
import time
import uuid
import websocket
from src.common import Event, now, setup, producer, send, TOPIC, DLQ

def publish(p, raw):
    try:
        event = Event.model_validate(raw)
    except ValueError as exc:
        send(p, DLQ, json.dumps({"raw": raw, "error": str(exc)}, default=str))
        return
    send(p, TOPIC, event.model_dump_json(), f"{event.source}:{event.metric}")

def live():
    p = producer()
    while True:
        try:
            ws = websocket.create_connection("wss://stream.binance.com:9443/ws/btcusdt@trade", timeout=20)
            try:
                last = 0
                while True:
                    raw = json.loads(ws.recv())
                    if time.monotonic() - last < 0.5:
                        continue
                    last = time.monotonic()
                    from datetime import datetime, timezone
                    publish(p, dict(id=f"btc-{raw['t']}", source="binance", metric="BTCUSDT", ts=datetime.fromtimestamp(raw['T']/1000, timezone.utc), value=float(raw['p'])))
            finally:
                ws.close()
        except Exception as exc:
            print("Live feed reconnecting:", exc)
            time.sleep(5)

def main():
    setup()
    if os.getenv("LIVE_FEED", "1") == "1":
        threading.Thread(target=live, daemon=True).start()
    p = producer()
    rate = max(0.1, float(os.getenv("EVENT_RATE", "5")))
    i = 0
    while True:
        i += 1
        metric, base = [("temperature", 65), ("vibration", 12), ("pressure", 100)][i % 3]
        fault = i % 41 == 0
        value = base + math.sin(i/30) + random.gauss(0, 0.5) + (15 if fault else 0)
        publish(p, dict(id=str(uuid.uuid4()), source="simulator", metric=metric, ts=now(), value=value, injected=fault))
        time.sleep(1/rate)

if __name__ == "__main__":
    main()
