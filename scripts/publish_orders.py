import json
from pathlib import Path
from kafka import KafkaProducer

project = Path(__file__).resolve().parents[1]
orders_file = project / "data" / "orders.jsonl"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda order: json.dumps(order).encode("utf-8"),
)

count = 0

with orders_file.open(encoding="utf-8") as file:
    for line in file:
        order = json.loads(line)
        producer.send("orders", key=order["event_id"], value=order)
        count += 1

producer.flush()
producer.close()

print(f"Sent {count} orders to Kafka topic 'orders'")