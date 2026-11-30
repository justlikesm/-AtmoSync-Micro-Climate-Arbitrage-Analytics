import snowflake.connector
from confluent_kafka import Consumer

# 1. Connect to Redpanda Cloud (Kafka)
consumer = Consumer({
    'bootstrap.servers': 'dc0tvp7se2tc73dbuok0.any.ap-south-1.mpx.prd.cloud.redpanda.com:9092',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'SCRAM-SHA-256',
    'sasl.username': 'atmosync_user',
    'sasl.password': 'wNWUr5h5GvoM6GTkmm17tuB8kJUdnp',
    'group.id': 'atmosync-loader-v2',
    'auto.offset.reset': 'earliest'
})
consumer.subscribe(['tomato_sensors'])

# 2. Connect to Snowflake Warehouse
conn = snowflake.connector.connect(
    user='ATMOSYNC_PYTHON',
    password='Atmosync2026User',
    account='ed98594.ap-southeast-7.aws',
    warehouse='COMPUTE_WH',
    database='ATMOSYNC_DB',
    schema='RAW'
)
cur = conn.cursor()

print("Listening to Kafka and loading into Snowflake...")
loaded = 0
while loaded < 200:
    msg = consumer.poll(2.0)
    if msg is None:
        continue
    if msg.error():
        print("Kafka error:", msg.error())
        continue
    raw_json = msg.value().decode('utf-8')
    cur.execute("INSERT INTO IOT_TELEMETRY (RAW_PAYLOAD) SELECT PARSE_JSON(%s)", (raw_json,))
    loaded += 1
    if loaded % 50 == 0:
        print(f"Saved {loaded}/200 rows into Snowflake...")

conn.commit()
cur.close()
conn.close()
consumer.close()
print("DONE: All 200 JSON sensor records are inside Snowflake!")
