from __future__ import annotations

import hashlib
import json
import sys
from decimal import Decimal
from pathlib import Path

from lakehouse import nessie_client
from lakehouse.reference import compute_reference, parse_bucket_rows
from lakehouse.settings import settings
from lakehouse.storage import list_buckets, list_objects, s3_client
from lakehouse.trino_client import run_query, scalar

EVIDENCE_DIR = Path(settings.evidence_dir)


def load_evidence(name: str) -> dict:
    return json.loads((EVIDENCE_DIR / name).read_text())


def as_decimal(value) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"))


def trino_rows(sql: str) -> list[dict]:
    return run_query(sql)["rows"]


class Checker:
    def __init__(self) -> None:
        self.results: list[dict] = []

    def check(self, name: str, passed: bool, detail: str = "") -> None:
        self.results.append({"name": name, "passed": bool(passed), "detail": detail})
        status = "PASS" if passed else "FAIL"
        print(f"[{status}] {name}" + (f" - {detail}" if detail else ""))

    def finish(self) -> int:
        total = len(self.results)
        passed = sum(1 for result in self.results if result["passed"])
        report = {
            "total": total,
            "passed": passed,
            "failed": total - passed,
            "all_passed": passed == total,
            "checks": self.results,
        }
        (EVIDENCE_DIR / "verification.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        lines = [
            "# Verification Report",
            "",
            f"- Total checks: {total}",
            f"- Passed: {passed}",
            f"- Failed: {total - passed}",
            f"- Result: {'PASS' if passed == total else 'FAIL'}",
            "",
            "| # | Check | Result | Detail |",
            "| ---: | --- | --- | --- |",
        ]
        for index, result in enumerate(self.results, start=1):
            detail = result["detail"].replace("|", "/").replace("\n", " ")[:240]
            lines.append(
                f"| {index} | {result['name']} | {'PASS' if result['passed'] else 'FAIL'} | {detail} |"
            )
        (EVIDENCE_DIR / "verification.md").write_text("\n".join(lines) + "\n")
        print(f"[{'OK' if passed == total else 'FAIL'}] {passed}/{total} checks passed")
        return 0 if passed == total else 1


def load_raw_objects() -> list[tuple[str, bytes]]:
    client = s3_client()
    objects = []
    for item in list_objects(settings.landing_bucket, "raw/"):
        key = item["key"]
        if key.endswith(".csv"):
            body = client.get_object(Bucket=settings.landing_bucket, Key=key)["Body"].read()
            objects.append((key, body))
    return objects


def main() -> int:
    checker = Checker()
    raw_objects = load_raw_objects()
    reference = compute_reference(parse_bucket_rows(raw_objects))
    storage = load_evidence("storage.json")
    catalog = load_evidence("catalog.json")
    trino_evidence = load_evidence("trino.json")
    versioning = load_evidence("iceberg_versioning.json")
    schema = load_evidence("iceberg_schema_evolution.json")
    metadata_tables = load_evidence("iceberg_metadata_tables.json")
    branch = load_evidence("nessie_branch.json")

    checker.check("SeaweedFS buckets landing and warehouse exist", list_buckets() == ["landing", "warehouse"], str(list_buckets()))
    checker.check("Landing raw files are present", storage["landing_object_count"] >= 7, f"objects={storage['landing_object_count']}")
    checker.check("Warehouse contains Parquet data files", storage["warehouse_extensions"].get(".parquet", 0) > 0, str(storage["warehouse_extensions"]))
    checker.check("Warehouse contains Iceberg metadata JSON", storage["warehouse_extensions"].get(".json", 0) > 0, str(storage["warehouse_extensions"]))
    checker.check("Warehouse contains Iceberg manifests Avro", storage["warehouse_extensions"].get(".avro", 0) > 0, str(storage["warehouse_extensions"]))
    manifest = json.loads(s3_client().get_object(Bucket=settings.landing_bucket, Key="raw/manifest.json")["Body"].read())
    checksum_ok = True
    for entry in manifest["files"]:
        body = s3_client().get_object(Bucket=settings.landing_bucket, Key=entry["path"])["Body"].read()
        if hashlib.sha256(body).hexdigest() != entry["sha256"]:
            checksum_ok = False
    checker.check("Landing files match SHA-256 manifest", checksum_ok, f"files={len(manifest['files'])}")

    bronze_counts = {table: int(scalar(f"SELECT count(*) FROM lakehouse.bronze.{table}")) for table in (
        "customers_raw", "orders_raw", "order_items_raw"
    )}
    checker.check(
        "Bronze row counts equal raw CSV row counts",
        bronze_counts == reference["raw_row_counts"],
        f"actual={bronze_counts} expected={reference['raw_row_counts']}",
    )

    silver_counts = {}
    for table in ("customers", "orders", "order_items", "orders_rejected", "order_items_rejected"):
        silver_counts[table] = int(scalar(f"SELECT count(*) FROM lakehouse.silver.{table}"))
        checker.check(
            f"Silver {table} row count matches independent reference",
            silver_counts[table] == reference["silver"][table],
            f"actual={silver_counts[table]} expected={reference['silver'][table]}",
        )
    duplicate_counts = {
        "customers": int(scalar("SELECT count(*) - count(DISTINCT customer_id) FROM lakehouse.silver.customers")),
        "orders": int(scalar("SELECT count(*) - count(DISTINCT order_id) FROM lakehouse.silver.orders")),
        "order_items": int(scalar("SELECT count(*) - count(DISTINCT order_id || ':' || product_id) FROM lakehouse.silver.order_items")),
    }
    checker.check("Silver business keys are unique", all(v == 0 for v in duplicate_counts.values()), str(duplicate_counts))
    invalid_keys = int(scalar(
        "SELECT (SELECT count(*) FROM lakehouse.silver.orders WHERE order_id IS NULL OR order_id = '') + "
        "(SELECT count(*) FROM lakehouse.silver.order_items WHERE order_id IS NULL OR order_id = '' OR product_id IS NULL OR product_id = '')"
    ))
    checker.check("Silver has no null or empty business keys", invalid_keys == 0, f"invalid={invalid_keys}")
    checker.check(
        "Silver order statuses are valid",
        int(scalar("SELECT count(*) FROM lakehouse.silver.orders WHERE status NOT IN ('pending','paid','shipped','completed','cancelled')")) == 0,
    )

    gold_rows = trino_rows(
        "SELECT order_date, category, gross_revenue, units_sold, order_count "
        "FROM lakehouse.gold.daily_category_revenue"
    )
    actual_daily = {
        f"{row['order_date']}|{row['category']}": {
            "gross_revenue": as_decimal(row["gross_revenue"]),
            "units_sold": int(row["units_sold"]),
            "order_count": int(row["order_count"]),
        }
        for row in gold_rows
    }
    expected_daily = {
        key: {
            "gross_revenue": as_decimal(value["gross_revenue"]),
            "units_sold": value["units_sold"],
            "order_count": value["order_count"],
        }
        for key, value in reference["daily_revenue"].items()
    }
    checker.check(
        "Gold daily category revenue matches independent reference row by row",
        actual_daily == expected_daily,
        f"actual_rows={len(actual_daily)} expected_rows={len(expected_daily)}",
    )
    ltv_rows = trino_rows(
        "SELECT customer_id, customer_name, city, lifetime_value, order_count, last_order_date "
        "FROM lakehouse.gold.customer_lifetime_value"
    )
    actual_ltv = {
        row["customer_id"]: {
            "lifetime_value": as_decimal(row["lifetime_value"]),
            "order_count": int(row["order_count"]),
            "last_order_date": str(row["last_order_date"]) if row["last_order_date"] is not None else None,
        }
        for row in ltv_rows
    }
    expected_ltv = {
        cid: {
            "lifetime_value": as_decimal(value["lifetime_value"]),
            "order_count": value["order_count"],
            "last_order_date": value["last_order_date"],
        }
        for cid, value in reference["customer_ltv"].items()
    }
    checker.check(
        "Gold customer lifetime value matches independent reference row by row",
        actual_ltv == expected_ltv,
        f"actual_rows={len(actual_ltv)} expected_rows={len(expected_ltv)}",
    )
    gold_summary = trino_rows(
        "SELECT sum(gross_revenue) AS revenue, sum(units_sold) AS units FROM lakehouse.gold.daily_category_revenue"
    )[0]
    checker.check(
        "Gold revenue and units totals match reference",
        as_decimal(gold_summary["revenue"]) == as_decimal(reference["gold"]["gross_revenue_total"])
        and int(gold_summary["units"]) == reference["gold"]["units_sold_total"],
        f"actual={gold_summary} expected={reference['gold']['gross_revenue_total']}/{reference['gold']['units_sold_total']}",
    )

    checker.check(
        "Trino UPDATE advances Nessie main commit",
        versioning["baseline_main_hash"] != versioning["updated_main_hash"],
        f"{versioning['baseline_main_hash'][:12]} -> {versioning['updated_main_hash'][:12]}",
    )
    checker.check(
        "Trino UPDATE changed current row note",
        versioning["trino_note_after_update"] == "updated",
        f"actual={versioning['trino_note_after_update']}",
    )
    checker.check(
        "Spark reads Trino-written state from main",
        versioning["spark_note_after_trino_update"] == "updated",
        f"spark={versioning['spark_note_after_trino_update']}",
    )
    checker.check(
        "Historical Nessie branch preserves pre-update value",
        versioning["historical_branch_note"] == "baseline" and versioning["historical_branch_count"] == 1,
        f"branch_note={versioning['historical_branch_note']} branch_count={versioning['historical_branch_count']}",
    )
    checker.check(
        "Nessie reference assignment rolls main back to baseline state",
        versioning["main_note_after_rollback"] == "baseline"
        and versioning["rolled_back_main_ref"].get("hash") == versioning["baseline_main_hash"],
        f"note_after_rollback={versioning['main_note_after_rollback']}",
    )
    checker.check(
        "Schema evolution adds loyalty_tier column while historical branch keeps old schema",
        "loyalty_tier" in schema["after_columns"]
        and "loyalty_tier" not in schema["before_columns"]
        and "loyalty_tier" not in schema["historical_columns"],
        f"before={schema['before_columns']} after={schema['after_columns']} historical={schema['historical_columns']}",
    )
    checker.check(
        "Schema evolution updated new column for C0001 and left other rows null",
        schema["current_loyalty_tier"] == "gold"
        and schema["row_counts"]["total"] == reference["silver"]["customers"]
        and schema["row_counts"]["populated_loyalty_tier"] == 1,
        str(schema["row_counts"]),
    )
    checker.check(
        "Historical branch row count matches pre-evolution table",
        schema["historical_count"] == reference["silver"]["customers"],
        f"historical_count={schema['historical_count']}",
    )
    checker.check(
        "Spark version is 3.5.10",
        str(versioning.get("spark_version", "")).startswith("3.5.10"),
        str(versioning.get("spark_version")),
    )
    checker.check(
        "Trino version is 484",
        str(trino_evidence.get("server_version", "")) == "484",
        str(trino_evidence.get("server_version")),
    )

    live_snapshots = trino_rows(
        'SELECT snapshot_id FROM lakehouse.gold."daily_category_revenue$snapshots"'
    )
    live_files = trino_rows(
        'SELECT file_path FROM lakehouse.gold."daily_category_revenue$files"'
    )
    live_partitions = trino_rows(
        'SELECT partition FROM lakehouse.gold."daily_category_revenue$partitions"'
    )
    checker.check("Iceberg snapshots metadata table is populated", len(live_snapshots) > 0 and len(metadata_tables["snapshots"]) > 0, f"snapshots={len(live_snapshots)}")
    checker.check(
        "Iceberg files metadata table lists Parquet files under s3://warehouse",
        len(live_files) > 0 and all(str(row["file_path"]).startswith("s3://warehouse/") and str(row["file_path"]).endswith(".parquet") for row in live_files),
        f"files={len(live_files)}",
    )
    distinct_months = sorted({
        str(row["order_date"])[:7] for row in trino_rows(
            "SELECT DISTINCT order_date FROM lakehouse.gold.daily_category_revenue"
        )
    })
    checker.check(
        "Gold table hidden partitioning creates one partition per active month",
        len(live_partitions) == len(distinct_months) and len(live_partitions) > 0,
        f"partitions={len(live_partitions)} months={distinct_months}",
    )
    month_filter_rows = trino_rows(
        "SELECT count(*) AS rows, sum(gross_revenue) AS revenue "
        "FROM lakehouse.gold.daily_category_revenue "
        "WHERE order_date >= DATE '2026-01-01' AND order_date < DATE '2026-02-01'"
    )[0]
    expected_month = {
        "rows": sum(1 for key in reference["daily_revenue"] if key.startswith("2026-01-")),
        "revenue": sum(
            value["gross_revenue"] for key, value in reference["daily_revenue"].items() if key.startswith("2026-01-")
        ),
    }
    checker.check(
        "Partition-filtered revenue query matches reference",
        int(month_filter_rows["rows"]) == expected_month["rows"]
        and as_decimal(month_filter_rows["revenue"]) == as_decimal(expected_month["revenue"]),
        f"actual={month_filter_rows} expected={expected_month}",
    )

    checker.check(
        "Nessie branch isolated write from main",
        branch["main_count_before_branch_write"] == 1
        and branch["branch_count_after_branch_write"] == 2
        and branch["main_count_while_branch_exists"] == 1,
        f"main_before={branch['main_count_before_branch_write']} branch={branch['branch_count_after_branch_write']} main_while={branch['main_count_while_branch_exists']}",
    )
    checker.check(
        "Nessie merge makes branch write visible on main",
        branch["main_count_after_merge"] == 2
        and len(branch["main_rows_after_merge"]) == 2
        and int(scalar("SELECT count(*) FROM lakehouse.sandbox.branch_demo")) == 2,
        f"main_after={branch['main_count_after_merge']}",
    )
    refs = {ref["name"]: ref for ref in nessie_client.list_references()}
    checker.check(
        "Nessie references include main and feature branch",
        "main" in refs and branch["branch"] in refs,
        str(sorted(refs)),
    )
    checker.check(
        "Nessie main hash advanced after merge",
        refs.get("main", {}).get("hash") != branch["main_hash_before"],
        f"before={branch['main_hash_before'][:12]} after={refs.get('main', {}).get('hash', '')[:12]}",
    )
    checker.check(
        "Nessie Iceberg REST config exposes warehouse",
        catalog["config"].get("defaultBranch") == "main"
        and catalog["config"].get("actualApiVersion") == 2,
        f"specVersion={catalog['config'].get('specVersion')}",
    )

    expected_tables = {
        "bronze": {"customers_raw", "orders_raw", "order_items_raw"},
        "silver": {"customers", "orders", "order_items", "orders_rejected", "order_items_rejected"},
        "gold": {"daily_category_revenue", "customer_lifetime_value"},
    }
    catalog_tables = {}
    for row in trino_rows(
        "SELECT table_schema, table_name FROM lakehouse.information_schema.tables "
        "WHERE table_schema IN ('bronze','silver','gold')"
    ):
        catalog_tables.setdefault(row["table_schema"], set()).add(row["table_name"])
    checker.check(
        "Catalog lists expected bronze, silver, and gold tables",
        all(expected_tables[ns].issubset(catalog_tables.get(ns, set())) for ns in expected_tables),
        str({ns: sorted(v) for ns, v in catalog_tables.items()}),
    )

    return checker.finish()


if __name__ == "__main__":
    sys.exit(main())
