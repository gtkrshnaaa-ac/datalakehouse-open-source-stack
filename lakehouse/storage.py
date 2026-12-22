from __future__ import annotations

import hashlib
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from lakehouse.settings import settings


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        region_name=settings.s3_region,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_buckets() -> list[str]:
    client = s3_client()
    created = []
    for bucket in (settings.landing_bucket, settings.warehouse_bucket):
        try:
            client.head_bucket(Bucket=bucket)
        except ClientError:
            client.create_bucket(Bucket=bucket)
            created.append(bucket)
    return created


def put_bytes(bucket: str, key: str, payload: bytes) -> str:
    digest = hashlib.sha256(payload).hexdigest()
    s3_client().put_object(Bucket=bucket, Key=key, Body=payload)
    return digest


def list_objects(bucket: str, prefix: str = "") -> list[dict]:
    paginator = s3_client().get_paginator("list_objects_v2")
    objects = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            objects.append({
                "key": item["Key"],
                "size": item["Size"],
                "etag": item["ETag"].strip('"'),
            })
    return sorted(objects, key=lambda item: item["key"])


def download_prefix(bucket: str, prefix: str, destination: str) -> list[Path]:
    target = Path(destination)
    target.mkdir(parents=True, exist_ok=True)
    client = s3_client()
    paths = []
    for item in list_objects(bucket, prefix):
        local = target / item["key"]
        local.parent.mkdir(parents=True, exist_ok=True)
        client.download_file(bucket, item["key"], str(local))
        paths.append(local)
    return paths


def list_buckets() -> list[str]:
    return sorted(bucket["Name"] for bucket in s3_client().list_buckets().get("Buckets", []))
