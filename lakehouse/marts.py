from __future__ import annotations

from lakehouse.spark_session import get_spark, split_statements

GOLD_SQL = """
CREATE OR REPLACE TABLE lakehouse.gold.daily_category_revenue
USING iceberg
PARTITIONED BY (month(order_date))
TBLPROPERTIES ('format-version'='2')
AS
SELECT
    o.order_date,
    oi.category,
    CAST(SUM(oi.quantity * oi.unit_price) AS DECIMAL(18,2)) AS gross_revenue,
    CAST(SUM(oi.quantity) AS BIGINT) AS units_sold,
    CAST(COUNT(DISTINCT o.order_id) AS BIGINT) AS order_count
FROM lakehouse.silver.orders o
JOIN lakehouse.silver.order_items oi ON o.order_id = oi.order_id
WHERE o.status IN ('paid', 'shipped', 'completed')
GROUP BY o.order_date, oi.category;

CREATE OR REPLACE TABLE lakehouse.gold.customer_lifetime_value
USING iceberg
TBLPROPERTIES ('format-version'='2')
AS
WITH qualifying AS (
    SELECT o.customer_id, o.order_id, o.order_date,
           oi.quantity * oi.unit_price AS amount
    FROM lakehouse.silver.orders o
    JOIN lakehouse.silver.order_items oi ON o.order_id = oi.order_id
    WHERE o.status IN ('paid', 'shipped', 'completed')
),
aggregated AS (
    SELECT customer_id,
           SUM(amount) AS lifetime_value,
           COUNT(DISTINCT order_id) AS order_count,
           MAX(order_date) AS last_order_date
    FROM qualifying
    GROUP BY customer_id
)
SELECT
    c.customer_id,
    c.name AS customer_name,
    c.city,
    CAST(COALESCE(a.lifetime_value, 0) AS DECIMAL(18,2)) AS lifetime_value,
    CAST(COALESCE(a.order_count, 0) AS BIGINT) AS order_count,
    a.last_order_date
FROM lakehouse.silver.customers c
LEFT JOIN aggregated a ON c.customer_id = a.customer_id
"""


def build_gold() -> dict:
    spark = get_spark()
    for statement in split_statements(GOLD_SQL):
        spark.sql(statement)
    revenue = spark.table("lakehouse.gold.daily_category_revenue")
    ltv = spark.table("lakehouse.gold.customer_lifetime_value")
    return {
        "daily_category_revenue_rows": revenue.count(),
        "customer_lifetime_value_rows": ltv.count(),
    }
