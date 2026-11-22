import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

random.seed(42)

project = Path(__file__).resolve().parents[1]
output_file = project / "data" / "orders.jsonl"
output_file.parent.mkdir(parents=True, exist_ok=True)

cities = ["Chicago", "Austin", "Seattle", "Boston", "Denver"]
payments = ["card", "paypal", "gift_card"]
statuses = ["completed", "completed", "completed", "cancelled", "refunded"]
start_time = datetime(2026, 1, 1, tzinfo=timezone.utc)

with output_file.open("w", encoding="utf-8") as file:
    for number in range(1, 10_001):
        order_time = start_time + timedelta(
            minutes=random.randint(0, 60 * 24 * 90)
        )

        order = {
            "event_id": f"evt-{number:06}",
            "order_id": f"ord-{number:06}",
            "customer_id": f"cust-{random.randint(1, 1500):05}",
            "product_id": f"prod-{random.randint(1, 100):04}",
            "order_ts": order_time.isoformat(),
            "quantity": -1 if number % 997 == 0 else random.randint(1, 5),
            "unit_price": round(random.uniform(5, 250), 2),
            "city": random.choice(cities),
            "payment_method": random.choice(payments),
            "order_status": random.choice(statuses),
        }

        file.write(json.dumps(order) + "\n")

print(f"Created 10,000 orders at: {output_file}")