import json, csv, random
from faker import Faker
from datetime import datetime, timedelta

fake = Faker()

# --- Generate orders.csv ---
products = ["Laptop", "Phone", "Headphones", "Keyboard", "Monitor"]
user_ids = [fake.uuid4() for _ in range(20)]

with open("orders.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=[
        "order_id", "user_id", "product", "quantity", "price", "ordered_at"
    ])
    writer.writeheader()
    for _ in range(500):
        writer.writerow({
            "order_id":   fake.uuid4(),
            "user_id":    random.choice(user_ids),
            "product":    random.choice(products),
            "quantity":   random.randint(1, 5),
            "price":      round(random.uniform(10, 1500), 2),
            "ordered_at": fake.date_time_between(
                start_date="-30d", end_date="now"
            ).isoformat()
        })

print("✓ orders.csv generated (500 rows)")

# --- Generate users.json ---
users = []
for uid in user_ids:
    users.append({
        "user_id":    uid,
        "name":       fake.name(),
        "email":      fake.email(),
        "country":    fake.country(),
        "created_at": fake.date_time_between(
            start_date="-1y", end_date="-30d"
        ).isoformat()
    })

with open("users.json", "w") as f:
    json.dump(users, f, indent=2)

print("✓ users.json generated (20 users)")