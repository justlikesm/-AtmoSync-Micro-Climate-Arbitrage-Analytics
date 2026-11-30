import csv
import json
import os
import time
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

conf = {
    "bootstrap.servers": os.getenv("REDPANDA_BOOTSTRAP_SERVERS"),
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-256",
    "sasl.username": os.getenv("REDPANDA_USERNAME"),
    "sasl.password": os.getenv("REDPANDA_PASSWORD"),
}

producer = Producer(conf)
TOPIC = os.getenv("REDPANDA_TOPIC", "atmosync-weather-raw")
CSV_PATH = "data/weather_data.csv"  # Update to your exact CSV filename

def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] {err}")
    else:
        print(f"[SENT] Row sent to {msg.topic()} @ offset {msg.offset()}")

with open(CSV_PATH, mode="r", encoding="utf-8") as file:
    reader = csv.DictReader(file)
    for row in reader:
        producer.produce(
            TOPIC,
            value=json.dumps(row).encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)
        time.sleep(0.2)  # Simulates streaming flow

producer.flush()
print("Finished streaming CSV to Redpanda.")
