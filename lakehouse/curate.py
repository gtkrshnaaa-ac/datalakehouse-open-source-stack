from __future__ import annotations

from lakehouse.spark_session import get_spark, split_statements

VALID_STATUS_SQL = "'pending','paid','shipped','completed','cancelled'"

CURATION_SQL = f"""
CREATE OR REPLACE TEMP VIEW customers_latest AS
SELECT customer_id, name, email, city,
       CAST(created_at AS TIMESTAMP) AS created_at,
       CAST(updated_at AS TIMESTAMP) AS updated_at
FROM (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY customer_id
               ORDER BY updated_at DESC, created_at DESC, name DESC
           ) AS row_rank
    FROM lakehouse.bronze.customers_raw
    WHERE customer_id IS NOT NULL AND trim(customer_id) <> ''
) ranked
WHERE row_rank = 1;

CREATE TABLE IF NOT EXISTS lakehouse.silver.customers (
    customer_id STRING,
    name STRING,
    email STRING,
    city STRING,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
) USING iceberg TBLPROPERTIES ('format-version'='2');

MERGE INTO lakehouse.silver.customers AS target
USING customers_latest AS source
ON target.customer_id = source.customer_id
WHEN MATCHED AND source.updated_at > target.updated_at THEN UPDATE SET
    name = source.name,
    email = source.email,
    city = source.city,
    created_at = source.created_at,
    updated_at = source.updated_at
WHEN NOT MATCHED THEN INSERT (
    customer_id, name, email, city, created_at, updated_at
) VALUES (
    source.customer_id, source.name, source.email, source.city,
    source.created_at, source.updated_at
);

CREATE OR REPLACE TEMP VIEW orders_ranked AS
SELECT *,
       ROW_NUMBER() OVER (
           PARTITION BY order_id
           ORDER BY updated_at DESC, status DESC
       ) AS row_rank
FROM lakehouse.bronze.orders_raw
WHERE order_id IS NOT NULL AND trim(order_id) <> '';

CREATE OR REPLACE TEMP VIEW orders_dedup AS
SELECT * FROM orders_ranked WHERE row_rank = 1;

CREATE OR REPLACE TABLE lakehouse.silver.orders_rejected
USING iceberg TBLPROPERTIES ('format-version'='2') AS
SELECT order_id, customer_id, reason, updated_at AS raw_updated_at, _batch_id
FROM (
    SELECT order_id, customer_id, updated_at, _batch_id, 'missing_order_id' AS reason
    FROM lakehouse.bronze.orders_raw
    WHERE order_id IS NULL OR trim(order_id) = ''
    UNION ALL
    SELECT order_id, customer_id, updated_at, _batch_id,
           CASE
               WHEN customer_id IS NULL OR trim(customer_id) NOT IN (
                   SELECT customer_id FROM customers_latest
               ) THEN 'unknown_customer'
               WHEN status IS NULL OR status NOT IN ({VALID_STATUS_SQL}) THEN 'invalid_status'
               WHEN TO_DATE(order_date) IS NULL THEN 'invalid_order_date'
           END AS reason
    FROM orders_dedup
) rejected
WHERE reason IS NOT NULL;

CREATE OR REPLACE TEMP VIEW orders_clean AS
SELECT order_id, customer_id, TO_DATE(order_date) AS order_date,
       status, CAST(updated_at AS TIMESTAMP) AS updated_at
FROM orders_dedup
WHERE customer_id IN (SELECT customer_id FROM customers_latest)
  AND status IN ({VALID_STATUS_SQL})
  AND TO_DATE(order_date) IS NOT NULL;

CREATE TABLE IF NOT EXISTS lakehouse.silver.orders (
    order_id STRING,
    customer_id STRING,
    order_date DATE,
    status STRING,
    updated_at TIMESTAMP
) USING iceberg TBLPROPERTIES ('format-version'='2');

MERGE INTO lakehouse.silver.orders AS target
USING orders_clean AS source
ON target.order_id = source.order_id
WHEN MATCHED AND source.updated_at > target.updated_at THEN UPDATE SET
    customer_id = source.customer_id,
    order_date = source.order_date,
    status = source.status,
    updated_at = source.updated_at
WHEN NOT MATCHED THEN INSERT (
    order_id, customer_id, order_date, status, updated_at
) VALUES (
    source.order_id, source.customer_id, source.order_date,
    source.status, source.updated_at
);

CREATE OR REPLACE TEMP VIEW items_dedup AS
SELECT * FROM (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY order_id, product_id
               ORDER BY category ASC, quantity ASC, unit_price ASC
           ) AS row_rank
    FROM lakehouse.bronze.order_items_raw
    WHERE order_id IS NOT NULL AND trim(order_id) <> ''
      AND product_id IS NOT NULL AND trim(product_id) <> ''
) ranked_items
WHERE row_rank = 1;

CREATE OR REPLACE TABLE lakehouse.silver.order_items_rejected
USING iceberg TBLPROPERTIES ('format-version'='2') AS
SELECT order_id, product_id, reason, _batch_id
FROM (
    SELECT order_id, product_id, _batch_id, 'missing_key' AS reason
    FROM lakehouse.bronze.order_items_raw
    WHERE order_id IS NULL OR trim(order_id) = ''
       OR product_id IS NULL OR trim(product_id) = ''
    UNION ALL
    SELECT order_id, product_id, _batch_id,
           CASE
               WHEN order_id NOT IN (SELECT order_id FROM orders_clean) THEN 'unknown_order'
               WHEN TRY_CAST(quantity AS BIGINT) IS NULL
                 OR TRY_CAST(unit_price AS DECIMAL(10,2)) IS NULL THEN 'invalid_number'
               WHEN TRY_CAST(quantity AS BIGINT) <= 0 THEN 'invalid_quantity'
               WHEN TRY_CAST(unit_price AS DECIMAL(10,2)) < 0 THEN 'invalid_unit_price'
               WHEN category IS NULL OR trim(category) = '' THEN 'missing_category'
           END AS reason
    FROM items_dedup
) rejected_items
WHERE reason IS NOT NULL;

CREATE OR REPLACE TABLE lakehouse.silver.order_items
USING iceberg TBLPROPERTIES ('format-version'='2') AS
SELECT oi.order_id, oi.product_id, trim(oi.category) AS category,
       CAST(oi.quantity AS BIGINT) AS quantity,
       CAST(oi.unit_price AS DECIMAL(10,2)) AS unit_price
FROM items_dedup oi
JOIN (SELECT DISTINCT order_id FROM orders_clean) valid_orders
  ON oi.order_id = valid_orders.order_id
WHERE oi.category IS NOT NULL AND trim(oi.category) <> ''
  AND TRY_CAST(oi.quantity AS BIGINT) IS NOT NULL
  AND TRY_CAST(oi.quantity AS BIGINT) > 0
  AND TRY_CAST(oi.unit_price AS DECIMAL(10,2)) IS NOT NULL
  AND TRY_CAST(oi.unit_price AS DECIMAL(10,2)) >= 0
"""


def curate_silver() -> dict:
    spark = get_spark()
    for statement in split_statements(CURATION_SQL):
        spark.sql(statement)
    counts = {}
    for table in ("customers", "orders", "order_items", "orders_rejected", "order_items_rejected"):
        counts[table] = spark.table(f"lakehouse.silver.{table}").count()
    return counts
