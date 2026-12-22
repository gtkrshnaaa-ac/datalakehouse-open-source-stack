from __future__ import annotations

import json
import urllib.request
from pathlib import Path

from lakehouse import nessie_client
from lakehouse.spark_session import get_spark
from lakehouse.settings import settings
from lakehouse.storage import list_buckets, list_objects
from lakehouse.trino_client import run_query, scalar

EVIDENCE_DIR = Path(settings.evidence_dir)


def write_evidence(name: str, payload: dict) -> None:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    (EVIDENCE_DIR / name).write_text(json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n")


def http_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def reset_branch(name: str, source: str = "main") -> dict:
    existing = {ref["name"] for ref in nessie_client.list_references()}
    if name in existing:
        nessie_client.delete_branch(name)
    return nessie_client.create_branch(name, source)


def collect_storage_evidence() -> dict:
    landing = list_objects(settings.landing_bucket)
    warehouse = list_objects(settings.warehouse_bucket)
    extensions = {}
    for item in warehouse:
        suffix = Path(item["key"]).suffix or "no_extension"
        extensions[suffix] = extensions.get(suffix, 0) + 1
    payload = {
        "buckets": list_buckets(),
        "landing_object_count": len(landing),
        "landing_sample_keys": [item["key"] for item in landing[:12]],
        "warehouse_object_count": len(warehouse),
        "warehouse_total_bytes": sum(item["size"] for item in warehouse),
        "warehouse_extensions": extensions,
        "warehouse_sample_keys": [item["key"] for item in warehouse[:12]],
    }
    write_evidence("storage.json", payload)
    return payload


def collect_catalog_evidence() -> dict:
    config = http_json(f"{settings.nessie_uri}/api/v2/config")
    payload = {
        "config": config,
        "references": nessie_client.list_references(),
        "main_history": nessie_client.commit_log("main", limit=20),
        "trino_show_tables": run_query(
            "SELECT table_schema, table_name FROM lakehouse.information_schema.tables "
            "WHERE table_schema IN ('bronze','silver','gold','sandbox') "
            "ORDER BY table_schema, table_name"
        )["rows"],
    }
    write_evidence("catalog.json", payload)
    return payload


def collect_trino_evidence() -> dict:
    queries = {
        "silver_counts": "SELECT 'customers' AS entity, count(*) AS rows FROM lakehouse.silver.customers "
                         "UNION ALL SELECT 'orders', count(*) FROM lakehouse.silver.orders "
                         "UNION ALL SELECT 'order_items', count(*) FROM lakehouse.silver.order_items "
                         "UNION ALL SELECT 'orders_rejected', count(*) FROM lakehouse.silver.orders_rejected "
                         "UNION ALL SELECT 'order_items_rejected', count(*) FROM lakehouse.silver.order_items_rejected",
        "gold_summary": "SELECT count(*) AS rows, sum(gross_revenue) AS gross_revenue, "
                        "sum(units_sold) AS units_sold FROM lakehouse.gold.daily_category_revenue",
        "gold_sample": "SELECT * FROM lakehouse.gold.daily_category_revenue ORDER BY order_date, category LIMIT 5",
        "customer_ltv_summary": "SELECT count(*) AS rows, sum(lifetime_value) AS lifetime_value, "
                                "sum(order_count) AS order_count FROM lakehouse.gold.customer_lifetime_value",
    }
    results = {}
    for name, sql in queries.items():
        results[name] = run_query(sql)["rows"]
    info = http_json(f"{settings.trino_url}/v1/info")
    node_version = info.get("nodeVersion")
    if isinstance(node_version, dict):
        node_version = node_version.get("version")
    results["server_version"] = node_version
    write_evidence("trino.json", results)
    return results


def run_versioning_and_rollback() -> dict:
    main_spark = get_spark("main")
    main_spark.sql("DROP TABLE IF EXISTS lakehouse.sandbox.version_demo")
    main_spark.sql(
        "CREATE TABLE lakehouse.sandbox.version_demo (id INT, note STRING) USING iceberg"
    )
    main_spark.sql("INSERT INTO lakehouse.sandbox.version_demo VALUES (1, 'baseline')")
    baseline_hash = nessie_client.get_reference("main")["hash"]
    history_branch = reset_branch("history-baseline", "main")

    run_query("UPDATE lakehouse.sandbox.version_demo SET note = 'updated' WHERE id = 1")
    updated_hash = nessie_client.get_reference("main")["hash"]
    trino_note_after_update = scalar(
        "SELECT note FROM lakehouse.sandbox.version_demo WHERE id = 1"
    )
    spark_note_after_update = get_spark("main").sql(
        "SELECT note FROM lakehouse.sandbox.version_demo WHERE id = 1"
    ).collect()[0][0]
    historical_branch_spark = get_spark(history_branch["name"])
    historical_note = historical_branch_spark.sql(
        "SELECT note FROM lakehouse.sandbox.version_demo WHERE id = 1"
    ).collect()[0][0]
    historical_count = historical_branch_spark.table("lakehouse.sandbox.version_demo").count()

    rolled_back_ref = nessie_client.assign_branch("main", baseline_hash, updated_hash)
    main_note_after_rollback = scalar(
        "SELECT note FROM lakehouse.sandbox.version_demo WHERE id = 1"
    )
    payload = {
        "table": "lakehouse.sandbox.version_demo",
        "history_branch": history_branch["name"],
        "baseline_main_hash": baseline_hash,
        "updated_main_hash": updated_hash,
        "rolled_back_main_ref": rolled_back_ref,
        "trino_note_after_update": trino_note_after_update,
        "spark_note_after_trino_update": spark_note_after_update,
        "historical_branch_note": historical_note,
        "historical_branch_count": historical_count,
        "main_note_after_rollback": main_note_after_rollback,
        "spark_version": get_spark("main").version,
    }
    write_evidence("iceberg_versioning.json", payload)
    return payload


def run_schema_evolution() -> dict:
    main_spark = get_spark("main")
    main_spark.sql("DROP TABLE IF EXISTS lakehouse.sandbox.customers_schema_evolution")
    main_spark.sql(
        "CREATE TABLE lakehouse.sandbox.customers_schema_evolution USING iceberg AS "
        "SELECT customer_id, name, city, created_at, updated_at FROM lakehouse.silver.customers"
    )
    baseline_hash = nessie_client.get_reference("main")["hash"]
    history_branch = reset_branch("history-schema-evolution", "main")
    before_columns = main_spark.table("lakehouse.sandbox.customers_schema_evolution").columns
    main_spark.sql(
        "ALTER TABLE lakehouse.sandbox.customers_schema_evolution ADD COLUMN loyalty_tier STRING"
    )
    after_columns = main_spark.table("lakehouse.sandbox.customers_schema_evolution").columns
    main_spark.sql(
        "UPDATE lakehouse.sandbox.customers_schema_evolution SET loyalty_tier = 'gold' "
        "WHERE customer_id = 'C0001'"
    )
    current_row = main_spark.sql(
        "SELECT customer_id, loyalty_tier FROM lakehouse.sandbox.customers_schema_evolution "
        "WHERE customer_id = 'C0001'"
    ).collect()[0].asDict()
    null_count = main_spark.sql(
        "SELECT count(*) AS total, count(loyalty_tier) AS populated "
        "FROM lakehouse.sandbox.customers_schema_evolution"
    ).collect()[0].asDict()
    historical_spark = get_spark(history_branch["name"])
    historical_columns = historical_spark.table("lakehouse.sandbox.customers_schema_evolution").columns
    historical_count = historical_spark.table("lakehouse.sandbox.customers_schema_evolution").count()
    payload = {
        "table": "lakehouse.sandbox.customers_schema_evolution",
        "history_branch": history_branch["name"],
        "baseline_main_hash": baseline_hash,
        "before_columns": before_columns,
        "after_columns": after_columns,
        "added_column": "loyalty_tier",
        "updated_customer": "C0001",
        "current_loyalty_tier": current_row.get("loyalty_tier"),
        "row_counts": {
            "total": null_count.get("total"),
            "populated_loyalty_tier": null_count.get("populated"),
        },
        "historical_columns": historical_columns,
        "historical_count": historical_count,
    }
    write_evidence("iceberg_schema_evolution.json", payload)
    return payload


def run_branch_merge() -> dict:
    branch = "feature-price-correction"
    main_spark = get_spark("main")
    main_spark.sql("DROP TABLE IF EXISTS lakehouse.sandbox.branch_demo")
    main_spark.sql(
        "CREATE TABLE lakehouse.sandbox.branch_demo (id INT, note STRING) USING iceberg"
    )
    main_spark.sql("INSERT INTO lakehouse.sandbox.branch_demo VALUES (1, 'main baseline')")
    main_before_ref = nessie_client.get_reference("main")
    created = reset_branch(branch, "main")
    main_count_before = scalar("SELECT count(*) FROM lakehouse.sandbox.branch_demo")

    branch_spark = get_spark(branch)
    branch_spark.sql("INSERT INTO lakehouse.sandbox.branch_demo VALUES (2, 'branch only')")
    branch_count = branch_spark.table("lakehouse.sandbox.branch_demo").count()
    main_count_while_branched = scalar("SELECT count(*) FROM lakehouse.sandbox.branch_demo")

    branch_ref_before_merge = nessie_client.get_reference(branch)
    merge_result = nessie_client.merge_branch(branch, "main", "merge feature-price-correction into main")
    main_count_after_merge = scalar("SELECT count(*) FROM lakehouse.sandbox.branch_demo")
    main_rows_after_merge = run_query(
        "SELECT id, note FROM lakehouse.sandbox.branch_demo ORDER BY id"
    )["rows"]
    payload = {
        "branch": branch,
        "main_hash_before": main_before_ref["hash"],
        "branch_created": created,
        "branch_hash_before_merge": branch_ref_before_merge["hash"],
        "main_count_before_branch_write": main_count_before,
        "branch_count_after_branch_write": branch_count,
        "main_count_while_branch_exists": main_count_while_branched,
        "merge_result": merge_result,
        "main_count_after_merge": main_count_after_merge,
        "main_rows_after_merge": main_rows_after_merge,
        "references_after_merge": nessie_client.list_references(),
        "main_history_after_merge": nessie_client.commit_log("main", limit=10),
    }
    write_evidence("nessie_branch.json", payload)
    return payload


def collect_metadata_tables() -> dict:
    queries = {
        "snapshots": 'SELECT snapshot_id, operation, committed_at FROM lakehouse.gold."daily_category_revenue$snapshots" ORDER BY committed_at DESC LIMIT 5',
        "files": 'SELECT file_path, file_format, record_count, file_size_in_bytes FROM lakehouse.gold."daily_category_revenue$files" ORDER BY file_path LIMIT 5',
        "partitions": 'SELECT partition, record_count, file_count FROM lakehouse.gold."daily_category_revenue$partitions" ORDER BY partition',
        "manifests": 'SELECT path, length, added_data_files_count, existing_data_files_count FROM lakehouse.gold."daily_category_revenue$manifests" LIMIT 5',
    }
    results = {}
    for name, sql in queries.items():
        results[name] = run_query(sql)["rows"]
    write_evidence("iceberg_metadata_tables.json", results)
    return results


def main() -> None:
    collect_storage_evidence()
    collect_catalog_evidence()
    collect_trino_evidence()
    run_versioning_and_rollback()
    run_schema_evolution()
    collect_metadata_tables()
    run_branch_merge()
    print("[OK] evidence collected under", EVIDENCE_DIR)


if __name__ == "__main__":
    main()
