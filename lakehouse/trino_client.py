from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from lakehouse.settings import settings


class TrinoError(RuntimeError):
    pass


def run_query(sql: str, user: str = "dlh15", timeout: float = 120.0) -> dict[str, Any]:
    base = settings.trino_url
    request = urllib.request.Request(
        f"{base}/v1/statement",
        data=sql.encode("utf-8"),
        headers={
            "X-Trino-User": user,
            "X-Trino-Source": "dlh15-evidence",
            "X-Trino-Catalog": settings.catalog_name,
        },
        method="POST",
    )
    columns: list[str] = []
    rows: list[list[Any]] = []
    deadline = time.time() + timeout
    response = json.loads(urllib.request.urlopen(request, timeout=30).read().decode("utf-8"))
    while True:
        if response.get("error"):
            raise TrinoError(json.dumps(response["error"]))
        if response.get("columns") and not columns:
            columns = [column["name"] for column in response["columns"]]
        rows.extend(response.get("data", []))
        next_uri = response.get("nextUri")
        if not next_uri:
            return {
                "columns": columns,
                "rows": [dict(zip(columns, row)) for row in rows],
                "raw_rows": rows,
                "stats": response.get("stats", {}),
            }
        if time.time() > deadline:
            raise TrinoError(f"Trino query timed out after {timeout}s: {sql[:120]}")
        request = urllib.request.Request(
            next_uri,
            headers={"X-Trino-User": user, "X-Trino-Source": "dlh15-evidence"},
        )
        try:
            response = json.loads(urllib.request.urlopen(request, timeout=30).read().decode("utf-8"))
        except urllib.error.URLError as exc:
            raise TrinoError(f"Trino polling failed: {exc}") from exc


def scalar(sql: str) -> Any:
    result = run_query(sql)
    if not result["rows"]:
        return None
    return result["rows"][0][result["columns"][0]]
