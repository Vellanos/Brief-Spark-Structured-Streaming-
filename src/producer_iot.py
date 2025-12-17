# file: iot_producer.py

import json
import random
import time
from datetime import datetime, timezone
from confluent_kafka import Producer

BOOTSTRAP = "localhost:9092"
TOPIC = "iot_smartech"

devices = [
    ("sensor-temp-001", "A", 2, "temperature", "°C", (-10, 40)),
    ("sensor-temp-003", "B", 3, "temperature", "°C", (-10, 40)),
    ("sensor-hum-002",  "B", 1, "humidity",    "%",  (0, 100)),
    ("sensor-co2-020",  "A", 2, "co2",         "ppm", (350, 2000)),
]

producer = Producer({"bootstrap.servers": BOOTSTRAP})


def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    # Pourquoi commenté : éviter le bruit en prod ; décommentez pour debug.
    # print(f"✅ Sent to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


while True:
    device, building, floor, kind, unit, bounds = random.choice(devices)
    low, high = bounds

    payload = {
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "device_id": device,
        "building": building,
        "floor": floor,
        "type": kind,
        "value": (
            round(random.uniform(low, high), 2) if kind != "co2" else int(random.uniform(low, high))
        ),
        "unit": unit,
    }

    key_bytes = device.encode("utf-8")
    value_bytes = json.dumps(payload).encode("utf-8")

    producer.produce(TOPIC, key=key_bytes, value=value_bytes, callback=delivery_report)
    producer.poll(0)  # Pourquoi : déclenche l’exécution des callbacks de delivery
    time.sleep(0.3)
