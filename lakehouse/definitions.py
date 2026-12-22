from dagster import Definitions

from lakehouse.assets import (
    bronze_tables,
    gold_tables,
    lakehouse_audit,
    raw_landing,
    silver_tables,
)

defs = Definitions(
    assets=[
        raw_landing,
        bronze_tables,
        silver_tables,
        gold_tables,
        lakehouse_audit,
    ]
)
