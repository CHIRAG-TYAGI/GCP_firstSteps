"""Synthetic e-commerce dataset generator (customers NDJSON, products, orders, order_items CSV)."""

from __future__ import annotations

import csv
import json
import os
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
import uuid

DEFAULT_SAMPLE_DIR = Path(__file__).resolve().parent / "sample_data"


def _resolve_output_dir(output_dir: str | Path | None) -> Path:
    target = Path(output_dir) if output_dir is not None else DEFAULT_SAMPLE_DIR
    target.mkdir(parents=True, exist_ok=True)
    return target


def generate_customers(
    num_customers: int = 100,
    output_dir: str | Path | None = None,
) -> list[dict]:
    """Generate synthetic customer records as newline-delimited JSON."""
    out_dir = _resolve_output_dir(output_dir)
    countries = ["USA", "UK", "Canada", "Australia", "Germany", "India"]
    now = datetime.now(timezone.utc)
    customers = [
        {
            "customer_id": str(uuid.uuid4()),
            "first_name": f"User{i}",
            "last_name": f"LastName{i}",
            "email": f"user{i}@example.com",
            "registration_date": (now - timedelta(days=random.randint(1, 365))).isoformat(),
            "country": random.choice(countries),
        }
        for i in range(num_customers)
    ]

    with (out_dir / "customers.json").open("w", encoding="utf-8") as handle:
        for customer in customers:
            handle.write(json.dumps(customer) + "\n")
    return customers


def generate_products(
    num_products: int = 50,
    output_dir: str | Path | None = None,
) -> list[dict]:
    """Generate synthetic product catalog records as CSV."""
    out_dir = _resolve_output_dir(output_dir)
    categories = ["Electronics", "Clothing", "Books", "Home & Garden", "Sports"]
    products = [
        {
            "product_id": str(uuid.uuid4()),
            "name": f"Product{i}",
            "category": random.choice(categories),
            "price": round(random.uniform(10, 1000), 2),
            "description": f"Description for Product{i}",
            "stock_quantity": random.randint(0, 100),
        }
        for i in range(num_products)
    ]

    if products:
        with (out_dir / "products.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(products[0].keys()))
            writer.writeheader()
            writer.writerows(products)
    return products


def generate_orders(
    num_orders: int = 1000,
    output_dir: str | Path | None = None,
    num_customers: int = 100,
    num_products: int = 50,
) -> tuple[list[dict], list[dict]]:
    """Generate referentially consistent orders and order_items CSVs."""
    out_dir = _resolve_output_dir(output_dir)
    customers = generate_customers(num_customers=num_customers, output_dir=out_dir)
    products = generate_products(num_products=num_products, output_dir=out_dir)

    now = datetime.now(timezone.utc)
    orders: list[dict] = []
    order_items: list[dict] = []

    for _ in range(num_orders):
        customer = random.choice(customers)
        order_id = str(uuid.uuid4())
        num_items = random.randint(1, 5)
        order_total = 0.0

        for _ in range(num_items):
            product = random.choice(products)
            quantity = random.randint(1, 3)
            unit_price = float(product["price"])
            order_total += quantity * unit_price
            order_items.append(
                {
                    "order_item_id": str(uuid.uuid4()),
                    "order_id": order_id,
                    "product_id": product["product_id"],
                    "quantity": quantity,
                    "unit_price": unit_price,
                }
            )

        orders.append(
            {
                "order_id": order_id,
                "customer_id": customer["customer_id"],
                "order_date": (now - timedelta(days=random.randint(1, 180))).isoformat(),
                "status": random.choice(["Completed", "Processing", "Shipped", "Cancelled"]),
                "payment_method": random.choice(["Credit Card", "PayPal", "Bank Transfer"]),
                "total_amount": round(order_total, 2),
            }
        )

    if orders:
        with (out_dir / "orders.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(orders[0].keys()))
            writer.writeheader()
            writer.writerows(orders)

    if order_items:
        with (out_dir / "order_items.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(order_items[0].keys()))
            writer.writeheader()
            writer.writerows(order_items)

    return orders, order_items


if __name__ == "__main__":
    sample_dir = Path(os.getenv("SAMPLE_DATA_DIR", str(DEFAULT_SAMPLE_DIR)))
    generate_orders(output_dir=sample_dir)
