from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta
from decimal import Decimal

SEED = 15
BATCH_1_ORDERS = 1150
BATCH_2_ORDERS = 450
BATCH_1_CUSTOMERS = 220
NEW_CUSTOMERS = 30
CUSTOMER_UPDATES = 24
ORDER_UPDATES = 25
STALE_DUPLICATES = 8
FIRST_ORDER_DATE = datetime(2026, 1, 1)
ORDER_WINDOW_DAYS = 105
BATCH_SPLIT_DATE = datetime(2026, 3, 15)

CATEGORIES = ("Electronics", "Home", "Fashion", "Books", "Sports")
CUSTOMER_FIELDS = ["customer_id", "name", "email", "city", "created_at", "updated_at"]
ORDER_FIELDS = ["order_id", "customer_id", "order_date", "status", "updated_at"]
ITEM_FIELDS = ["order_id", "product_id", "category", "quantity", "unit_price"]

PRODUCTS = []
for index in range(40):
    category = CATEGORIES[index % len(CATEGORIES)]
    price = Decimal("9.90") + Decimal(index) * Decimal("3.25")
    PRODUCTS.append((f"P{index + 1:03d}", category, price.quantize(Decimal("0.01"))))


class DeterministicRandom:
    def __init__(self, seed: int) -> None:
        self.state = seed

    def next(self) -> int:
        self.state = (self.state * 1103515245 + 12345) % (2**31)
        return self.state

    def below(self, upper: int) -> int:
        return self.next() % upper

    def choice(self, values):
        return values[self.below(len(values))]


def _csv(rows: list[list[str]], fields: list[str]) -> bytes:
    lines = [",".join(fields)]
    for row in rows:
        escaped = []
        for value in row:
            text = str(value)
            if any(ch in text for ch in [",", '"', "\n"]):
                text = '"' + text.replace('"', '""') + '"'
            escaped.append(text)
        lines.append(",".join(escaped))
    return ("\n".join(lines) + "\n").encode("utf-8")


def _iso(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%S")


def generate_raw_batches() -> dict[str, dict]:
    rng = DeterministicRandom(SEED)

    customers = []
    for number in range(1, BATCH_1_CUSTOMERS + 1):
        created = FIRST_ORDER_DATE - timedelta(days=rng.below(180) + 1)
        updated = created + timedelta(days=rng.below(14))
        customers.append({
            "customer_id": f"C{number:04d}",
            "name": f"Customer {number:04d}",
            "email": f"customer{number:04d}@example.test",
            "city": rng.choice(("Jakarta", "Bandung", "Yogyakarta", "Surabaya", "Medan")),
            "created_at": _iso(created),
            "updated_at": _iso(updated),
        })

    new_customers = []
    for number in range(BATCH_1_CUSTOMERS + 1, BATCH_1_CUSTOMERS + NEW_CUSTOMERS + 1):
        created = BATCH_SPLIT_DATE + timedelta(days=rng.below(20))
        updated = created + timedelta(hours=rng.below(48))
        new_customers.append({
            "customer_id": f"C{number:04d}",
            "name": f"Customer {number:04d}",
            "email": f"customer{number:04d}@example.test",
            "city": rng.choice(("Jakarta", "Bandung", "Yogyakarta", "Surabaya", "Medan")),
            "created_at": _iso(created),
            "updated_at": _iso(updated),
        })

    all_customers = customers + new_customers
    customer_updates = []
    for customer in customers[:CUSTOMER_UPDATES]:
        updated = datetime.fromisoformat(customer["updated_at"]) + timedelta(days=60)
        customer_updates.append({
            **customer,
            "city": "Denpasar",
            "updated_at": _iso(updated),
        })

    statuses = ("pending", "paid", "shipped", "completed", "cancelled")
    base_orders = []
    total_orders = BATCH_1_ORDERS + BATCH_2_ORDERS
    for number in range(1, total_orders + 1):
        offset = rng.below(ORDER_WINDOW_DAYS)
        order_day = FIRST_ORDER_DATE + timedelta(days=offset)
        status = rng.choice(statuses)
        updated_at = order_day + timedelta(hours=rng.below(72) + 1)
        customer = all_customers[rng.below(len(all_customers))]
        base_orders.append({
            "order_id": f"O{number:07d}",
            "customer_id": customer["customer_id"],
            "order_date": order_day.strftime("%Y-%m-%d"),
            "status": status,
            "updated_at": _iso(updated_at),
            "batch": 1 if order_day < BATCH_SPLIT_DATE else 2,
        })

    batch1_orders = []
    batch2_orders = []
    for order in base_orders:
        row = {key: order[key] for key in ORDER_FIELDS}
        (batch1_orders if order["batch"] == 1 else batch2_orders).append(row)

    batch1_order_ids = [o["order_id"] for o in base_orders if o["batch"] == 1]
    for order_id in batch1_order_ids[:ORDER_UPDATES]:
        original = next(o for o in batch1_orders if o["order_id"] == order_id)
        updated = {
            **original,
            "status": "completed" if original["status"] != "cancelled" else "paid",
            "updated_at": _iso(datetime.fromisoformat(original["updated_at"]) + timedelta(days=20)),
        }
        batch2_orders.append(updated)
    for order_id in batch1_order_ids[ORDER_UPDATES:ORDER_UPDATES + STALE_DUPLICATES]:
        original = next(o for o in batch1_orders if o["order_id"] == order_id)
        batch2_orders.append({**original, "status": "cancelled", "updated_at": "2020-01-01T00:00:00"})
    for duplicate in range(10):
        batch1_orders.append(dict(batch1_orders[duplicate]))
    batch1_orders.extend([
        {"order_id": "", "customer_id": "C0001", "order_date": "2026-01-05", "status": "paid", "updated_at": "2026-01-05T01:00:00"},
        {"order_id": "", "customer_id": "C0002", "order_date": "2026-01-06", "status": "paid", "updated_at": "2026-01-06T01:00:00"},
        {"order_id": "O9000001", "customer_id": "C9999", "order_date": "2026-01-07", "status": "paid", "updated_at": "2026-01-07T01:00:00"},
        {"order_id": "O9000002", "customer_id": "C9999", "order_date": "2026-01-08", "status": "paid", "updated_at": "2026-01-08T01:00:00"},
        {"order_id": "O9000003", "customer_id": "C0003", "order_date": "2026-01-09", "status": "unknown", "updated_at": "2026-01-09T01:00:00"},
    ])
    batch2_orders.extend([
        {"order_id": "O9000004", "customer_id": "C9999", "order_date": "2026-04-01", "status": "paid", "updated_at": "2026-04-01T01:00:00"},
        {"order_id": "O9000005", "customer_id": "C0004", "order_date": "2026-04-02", "status": "refunded", "updated_at": "2026-04-02T01:00:00"},
    ])

    batch1_items = []
    batch2_items = []
    for order in base_orders:
        item_count = 2 + rng.below(2)
        chosen_products = []
        for _ in range(item_count):
            product = PRODUCTS[rng.below(len(PRODUCTS))]
            if product[0] not in chosen_products:
                chosen_products.append(product[0])
                row = {
                    "order_id": order["order_id"],
                    "product_id": product[0],
                    "category": product[1],
                    "quantity": str(1 + rng.below(5)),
                    "unit_price": f"{product[2]:.2f}",
                }
                (batch1_items if order["batch"] == 1 else batch2_items).append(row)
    for duplicate in range(12):
        batch1_items.append(dict(batch1_items[duplicate]))
    for duplicate in range(6):
        batch2_items.append(dict(batch2_items[duplicate]))
    dirty_items = [
        {"order_id": "", "product_id": "P001", "category": "Electronics", "quantity": "1", "unit_price": "12.90"},
        {"order_id": "O9000100", "product_id": "P002", "category": "Home", "quantity": "0", "unit_price": "16.15"},
        {"order_id": "O9000101", "product_id": "P003", "category": "Fashion", "quantity": "-2", "unit_price": "19.40"},
        {"order_id": "O9000102", "product_id": "P004", "category": "Books", "quantity": "1", "unit_price": "-1.00"},
        {"order_id": "O0000001", "product_id": "P005", "category": "Sports", "quantity": "2", "unit_price": "22.90"},
    ]
    batch1_items.extend(dirty_items[:3])
    batch2_items.extend(dirty_items[3:])
    batch2_items.append({"order_id": "", "product_id": "P006", "category": "Electronics", "quantity": "1", "unit_price": "25.15"})

    def rows_for(records: list[dict], fields: list[str]) -> list[list[str]]:
        return [[str(record[field]) for field in fields] for record in records]

    batch1_customer_rows = rows_for(customers, CUSTOMER_FIELDS)
    batch1_customer_rows.append(list(batch1_customer_rows[0]))
    batch2_customer_rows = rows_for(customer_updates + new_customers, CUSTOMER_FIELDS)

    files = {}
    for batch, customers_rows, orders_rows, items_rows in (
        (1, batch1_customer_rows, rows_for(batch1_orders, ORDER_FIELDS), rows_for(batch1_items, ITEM_FIELDS)),
        (2, batch2_customer_rows, rows_for(batch2_orders, ORDER_FIELDS), rows_for(batch2_items, ITEM_FIELDS)),
    ):
        files[f"raw/batch={batch}/customers.csv"] = _csv(customers_rows, CUSTOMER_FIELDS)
        files[f"raw/batch={batch}/orders.csv"] = _csv(orders_rows, ORDER_FIELDS)
        files[f"raw/batch={batch}/order_items.csv"] = _csv(items_rows, ITEM_FIELDS)

    manifest = {
        "seed": SEED,
        "batches": [1, 2],
        "files": [
            {
                "path": path,
                "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            }
            for path, payload in sorted(files.items())
        ],
        "row_counts": {},
    }
    for path, payload in sorted(files.items()):
        manifest["row_counts"][path] = max(0, len(payload.decode("utf-8").splitlines()) - 1)
    files["raw/manifest.json"] = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")
    return {"batch1": files, "manifest": manifest}
