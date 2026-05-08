import pandas as pd
import random
from datetime import datetime, timedelta

# PRODUCTS
products = [
    {
        "product_id": i,
        "product_name": f"Product_{i}",
        "category": random.choice(["Electronics", "Clothing", "Home"])
    }
    for i in range(1, 21)
]

pd.DataFrame(products).to_csv("products.csv", index=False)

# SALES
sales = []
start_date = datetime(2024, 1, 1)

for i in range(1, 1000):
    sales.append({
        "order_id": i,
        "product_id": random.randint(1, 20),
        "price": round(random.uniform(10, 200), 2),
        "quantity": random.randint(1, 5),
        "date": (start_date + timedelta(days=random.randint(0, 365))).strftime("%Y-%m-%d")
    })

pd.DataFrame(sales).to_csv("sales.csv", index=False)

print("Datasets generados")