"""Synthetic cold-chain telemetry producer -> Kafka topic `telemetry`.

Three freezers, mostly cold (~-20 C), occasionally warming past the -16 C threshold
so the Flink job raises breach alerts. JSON matches coldchain.Reading.
"""
import json
import os
import random
import time

from confluent_kafka import Producer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
DEVICES = [f"freezer-{i:02d}" for i in range(3)]

producer = Producer({"bootstrap.servers": BOOTSTRAP})
print(f"producing to {BOOTSTRAP} topic=telemetry", flush=True)

seq = 0
while True:
    for device in DEVICES:
        warming = random.random() < 0.05          # 5% of readings drift warm
        temp = -20 + random.random() * 2 + (8 if warming else 0)
        seq += 1
        msg = {
            "device_id": device,
            "ts": time.time(),                     # epoch SECONDS
            "temp_c": round(temp, 2),
            "door_open": warming,
            "seq": seq,
        }
        producer.produce("telemetry", key=device, value=json.dumps(msg))
    producer.flush()
    time.sleep(1)
