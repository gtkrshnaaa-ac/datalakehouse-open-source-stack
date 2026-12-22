from __future__ import annotations

import csv
import io
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

from lakehouse.settings import REVENUE_STATUSES, VALID_ORDER_STATUSES


def _dec(value: str) -> Decimal:
    return Decimal(value).quantize(Decimal("0.01"))


def _parse_ts(value: str):
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def parse_bucket_rows(objects: list[tuple[str, bytes]]) -> dict[str, list[dict]]:
    result = {"customers": [], "orders": [], "order_items": []}
    for key, payload in sorted(objects, key=lambda item: item[0]):
        if not key.endswith(".csv"):
            continue
        batch = 1 if "batch=1" in key else 2
        kind = key.rsplit("/", 1)[-1].removesuffix(".csv")
        reader = csv.DictReader(io.StringIO(payload.decode("utf-8")))
        for row in reader:
            row["_source_file"] = key
            row["_batch_id"] = batch
            result[kind].append(row)
    return result


def compute_reference(raw: dict[str, list[dict]]) -> dict:
    customers = {}
    for row in raw["customers"]:
        customer_id = (row.get("customer_id") or "").strip()
        if not customer_id:
            continue
        rank = (row.get("updated_at", ""), row.get("created_at", ""), row.get("name", ""))
        current = customers.get(customer_id)
        if current is None or rank > current["_rank"]:
            customers[customer_id] = {
                "customer_id": customer_id,
                "name": row.get("name", ""),
                "email": row.get("email", ""),
                "city": row.get("city", ""),
                "created_at": _parse_ts(row.get("created_at", "")),
                "updated_at": _parse_ts(row.get("updated_at", "")),
                "_rank": rank,
            }

    order_rows_by_key = defaultdict(list)
    for row in raw["orders"]:
        order_id = (row.get("order_id") or "").strip()
        order_rows_by_key[order_id].append(row)

    rejected_orders = []
    valid_orders = {}
    for order_id, rows in sorted(order_rows_by_key.items()):
        if not order_id:
            for _ in rows:
                rejected_orders.append({"order_id": order_id, "reason": "missing_order_id"})
            continue
        rows_sorted = sorted(rows, key=lambda r: (r.get("updated_at", ""), r.get("status", "")), reverse=True)
        row = rows_sorted[0]
        reason = None
        if row.get("customer_id", "").strip() not in customers:
            reason = "unknown_customer"
        elif row.get("status", "").strip() not in VALID_ORDER_STATUSES:
            reason = "invalid_status"
        else:
            try:
                parsed_date = date.fromisoformat(row.get("order_date", ""))
            except ValueError:
                parsed_date = None
            if parsed_date is None:
                reason = "invalid_order_date"
        if reason:
            rejected_orders.append({"order_id": order_id, "reason": reason})
            continue
        valid_orders[order_id] = {
            "order_id": order_id,
            "customer_id": row["customer_id"].strip(),
            "order_date": parsed_date.strftime("%Y-%m-%d"),
            "status": row["status"].strip(),
            "updated_at": _parse_ts(row.get("updated_at", "")),
        }

    item_groups = defaultdict(list)
    for row in raw["order_items"]:
        key = ((row.get("order_id") or "").strip(), (row.get("product_id") or "").strip())
        item_groups[key].append(row)

    rejected_items = []
    valid_items = {}
    for (order_id, product_id), rows in sorted(item_groups.items()):
        if not order_id or not product_id:
            for _ in rows:
                rejected_items.append({"order_id": order_id, "product_id": product_id, "reason": "missing_key"})
            continue
        row = sorted(rows, key=lambda r: (r.get("category", ""), r.get("quantity", ""), r.get("unit_price", "")))[0]
        reason = None
        if order_id not in valid_orders:
            reason = "unknown_order"
        else:
            try:
                quantity = int(row.get("quantity", ""))
                unit_price = _dec(row.get("unit_price", ""))
            except (ValueError, InvalidOperation):
                quantity = None
                unit_price = None
                reason = "invalid_number"
            if reason is None and quantity <= 0:
                reason = "invalid_quantity"
            elif reason is None and unit_price < 0:
                reason = "invalid_unit_price"
        if reason:
            rejected_items.append({"order_id": order_id, "product_id": product_id, "reason": reason})
            continue
        valid_items[(order_id, product_id)] = {
            "order_id": order_id,
            "product_id": product_id,
            "category": row["category"].strip(),
            "quantity": quantity,
            "unit_price": unit_price,
        }

    revenue = defaultdict(lambda: {"gross_revenue": Decimal("0.00"), "units_sold": 0, "orders": set()})
    customer_stats = {cid: {"lifetime_value": Decimal("0.00"), "orders": set(), "last_order_date": None}
                      for cid in customers}
    for item in valid_items.values():
        order = valid_orders[item["order_id"]]
        if order["status"] not in REVENUE_STATUSES:
            continue
        amount = item["unit_price"] * item["quantity"]
        bucket = revenue[(order["order_date"], item["category"])]
        bucket["gross_revenue"] += amount
        bucket["units_sold"] += item["quantity"]
        bucket["orders"].add(order["order_id"])
        stats = customer_stats[order["customer_id"]]
        stats["lifetime_value"] += amount
        stats["orders"].add(order["order_id"])
        if stats["last_order_date"] is None or order["order_date"] > stats["last_order_date"]:
            stats["last_order_date"] = order["order_date"]

    daily_revenue = {
        f"{day}|{category}": {
            "order_date": day,
            "category": category,
            "gross_revenue": values["gross_revenue"].quantize(Decimal("0.01")),
            "units_sold": values["units_sold"],
            "order_count": len(values["orders"]),
        }
        for (day, category), values in revenue.items()
    }
    customer_ltv = {
        customer_id: {
            "customer_id": customer_id,
            "customer_name": customers[customer_id]["name"],
            "city": customers[customer_id]["city"],
            "lifetime_value": stats["lifetime_value"].quantize(Decimal("0.01")),
            "order_count": len(stats["orders"]),
            "last_order_date": stats["last_order_date"],
        }
        for customer_id, stats in customer_stats.items()
    }

    return {
        "raw_row_counts": {
            "customers_raw": len(raw["customers"]),
            "orders_raw": len(raw["orders"]),
            "order_items_raw": len(raw["order_items"]),
        },
        "silver": {
            "customers": len(customers),
            "orders": len(valid_orders),
            "order_items": len(valid_items),
            "orders_rejected": len(rejected_orders),
            "order_items_rejected": len(rejected_items),
        },
        "gold": {
            "daily_category_revenue_rows": len(daily_revenue),
            "customer_lifetime_value_rows": len(customer_ltv),
            "gross_revenue_total": sum(v["gross_revenue"] for v in daily_revenue.values()).quantize(Decimal("0.01")),
            "units_sold_total": sum(v["units_sold"] for v in daily_revenue.values()),
        },
        "daily_revenue": daily_revenue,
        "customer_ltv": customer_ltv,
        "rejected_orders": rejected_orders,
        "rejected_order_items": rejected_items,
        "valid_orders": valid_orders,
    }
