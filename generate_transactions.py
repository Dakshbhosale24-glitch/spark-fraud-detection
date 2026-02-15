import random
from datetime import datetime, timedelta

users = [f"user_{i}" for i in range(1, 201)]
merchants = ["Amazon", "Flipkart", "Walmart", "Target", "BestBuy"]
locations = ["Mumbai", "Delhi", "Bangalore", "Chennai", "Hyderabad"]

start_time = datetime(2026, 1, 1)

rows = []

for i in range(10000):
    user = random.choice(users)

    if random.random() < 0.02:
        amount = random.randint(20000, 50000)
        fraud = 1
    else:
        amount = random.randint(100, 5000)
        fraud = 0

    timestamp = start_time + timedelta(seconds=random.randint(0, 86400))
    merchant = random.choice(merchants)
    location = random.choice(locations)

    rows.append(
        f"{i},{user},{amount},{timestamp},{merchant},{location},{fraud}"
    )

with open("transactions.csv", "w") as f:
    f.write("transaction_id,user_id,amount,timestamp,merchant,location,is_fraud\n")
    for row in rows:
        f.write(row + "\n")