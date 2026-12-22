FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONUNBUFFERED=1

RUN mkdir -p /opt/lakehouse/jars /opt/dagster/home /workspace \
    && python3 - <<'PY'
import hashlib
import pathlib
import urllib.request

artifacts = {
    "iceberg-spark-runtime-3.5_2.12-1.12.0.jar": (
        "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.12.0/iceberg-spark-runtime-3.5_2.12-1.12.0.jar",
        "8dd8c90e54ed1a20f2461309d047a255ee56382eb7c0a46162b27a4936fd86dc",
    ),
    "iceberg-aws-bundle-1.12.0.jar": (
        "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar",
        "dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957",
    ),
}

target = pathlib.Path("/opt/lakehouse/jars")
for name, (url, expected) in artifacts.items():
    destination = target / name
    with urllib.request.urlopen(url, timeout=120) as response:
        payload = response.read()
    actual = hashlib.sha256(payload).hexdigest()
    if actual != expected:
        raise SystemExit(f"checksum mismatch for {name}: {actual} != {expected}")
    destination.write_bytes(payload)
    print(f"verified {name} sha256={actual}")
PY

COPY docker/pipeline/requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt \
    && (getent group 1000 || groupadd -g 1000 lakehouse) \
    && (getent passwd 1000 || useradd -u 1000 -g 1000 -d /opt/dagster/home -s /bin/bash -M lakehouse) \
    && chown -R 1000:1000 /opt/dagster/home /workspace \
    && chmod -R a+rX /opt/lakehouse/jars

USER 1000:1000

ENV DAGSTER_HOME=/opt/dagster/home \
    HOME=/opt/dagster/home \
    PYTHONPATH=/workspace:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    SPARK_LOCAL_IP=127.0.0.1

WORKDIR /workspace
