from __future__ import annotations

from lakehouse.storage import ensure_buckets, list_buckets, list_objects
from lakehouse.settings import settings


def main() -> None:
    created = ensure_buckets()
    buckets = list_buckets()
    print(f"created_buckets={created}")
    print(f"buckets={buckets}")
    for bucket in (settings.landing_bucket, settings.warehouse_bucket):
        if bucket not in buckets:
            raise SystemExit(f"bucket missing after bootstrap: {bucket}")
    print(f"landing_objects={len(list_objects(settings.landing_bucket))}")


if __name__ == "__main__":
    main()
