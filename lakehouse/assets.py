from __future__ import annotations

from dagster import MaterializeResult, MetadataValue, asset

from lakehouse.curate import curate_silver
from lakehouse.ingest import publish_raw_landing, write_bronze
from lakehouse.marts import build_gold
from lakehouse.trino_client import scalar


@asset(group_name="landing")
def raw_landing() -> MaterializeResult:
    result = publish_raw_landing()
    return MaterializeResult(
        metadata={
            "row_counts": MetadataValue.json(result["row_counts"]),
            "file_count": result["file_count"],
            "object_count": result["object_count"],
            "seed": result["manifest"]["seed"],
        }
    )


@asset(group_name="bronze", deps=[raw_landing])
def bronze_tables() -> MaterializeResult:
    counts = write_bronze()
    return MaterializeResult(metadata={"row_counts": MetadataValue.json(counts)})


@asset(group_name="silver", deps=[bronze_tables])
def silver_tables() -> MaterializeResult:
    counts = curate_silver()
    return MaterializeResult(metadata={"row_counts": MetadataValue.json(counts)})


@asset(group_name="gold", deps=[silver_tables])
def gold_tables() -> MaterializeResult:
    counts = build_gold()
    return MaterializeResult(metadata={"row_counts": MetadataValue.json(counts)})


@asset(group_name="audit", deps=[gold_tables])
def lakehouse_audit() -> MaterializeResult:
    orders = scalar("SELECT count(*) FROM lakehouse.silver.orders")
    revenue = scalar("SELECT count(*) FROM lakehouse.gold.daily_category_revenue")
    total = scalar("SELECT sum(gross_revenue) FROM lakehouse.gold.daily_category_revenue")
    return MaterializeResult(
        metadata={
            "silver_orders": orders,
            "gold_revenue_rows": revenue,
            "gold_gross_revenue_total": str(total),
        }
    )
