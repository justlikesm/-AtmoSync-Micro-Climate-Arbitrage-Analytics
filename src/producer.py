import json
import time
import random
from datetime import datetime, timezone
from confluent_kafka import Producer

# 1. Connect to Redpanda Cloud (Kafka)
conf = {
    'bootstrap.servers': 'dc0tvp7se2tc73dbuok0.any.ap-south-1.mpx.prd.cloud.redpanda.com:9092',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'SCRAM-SHA-256',
    'sasl.username': 'atmosync_user',
    'sasl.password': 'wNWUr5h5GvoM6GTkmm17tuB8kJUdnp'
}
producer = Producer(conf)

# 2. Define 5 tomato supply trucks heading to Mumbai markets
trucks = [
    {"id": "TRUCK-MUM-01", "origin": "Nashik", "market": "APMC Mumbai", "grade": "FAQ"},
    {"id": "TRUCK-MUM-02", "origin": "Pune", "market": "APMC Mumbai", "grade": "Local"},
    {"id": "TRUCK-MUM-03", "origin": "Satara", "market": "Mumbai- Fruit Market", "grade": "FAQ"},
    {"id": "TRUCK-MUM-04", "origin": "Ahmednagar", "market": "APMC Mumbai", "grade": "Local"},
    {"id": "TRUCK-MUM-05", "origin": "Solapur", "market": "Mumbai APMC", "grade": "FAQ"}
]

print("Starting live tomato container IoT stream...")
for i in range(1, 201):
    truck = random.choice(trucks)
    # Ideal tomato transit: 10-13.5°C. Simulate refrigeration spike 25% of the time:
    is_overheating = random.random() < 0.25
    temp = round(random.uniform(18.5, 27.0), 2) if is_overheating else round(random.uniform(10.0, 13.5), 2)
    humidity = round(random.uniform(93.0, 99.0), 2) if is_overheating else round(random.uniform(85.0, 90.0), 2)

    sensor_event = {
        "event_id": f"EVT-{1000 + i}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "container_id": truck["id"],
        "commodity": "Tomato",
        "grade": truck["grade"],
        "origin": truck["origin"],
        "target_market": truck["market"],
        "temperature_c": temp,
        "humidity_pct": humidity,
        "vibration_g": round(random.uniform(0.1, 1.5), 2),
        "cargo_quintals": 100
    }

    producer.produce("tomato_sensors", value=json.dumps(sensor_event))
    producer.poll(0)
    if i % 50 == 0:
        print(f"Streamed {i}/200 sensor packets to Kafka...")
    time.sleep(0.05)

producer.flush()
print("DONE: All 200 live IoT packets sent to Redpanda/Kafka!")
