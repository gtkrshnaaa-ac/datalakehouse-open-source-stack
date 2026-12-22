# Third-Party Notices

This repository orchestrates the following third-party open-source software.
All selected runtime components are licensed under Apache License 2.0.

| Component | Version | License | Upstream |
| --- | --- | --- | --- |
| SeaweedFS | 4.59 | Apache-2.0 | https://github.com/seaweedfs/seaweedfs |
| Apache Iceberg | 1.12.0 | Apache-2.0 | https://github.com/apache/iceberg |
| Project Nessie | 0.110.2 | Apache-2.0 | https://github.com/projectnessie/nessie |
| Apache Spark | 3.5.10 | Apache-2.0 | https://github.com/apache/spark |
| Trino | 484 | Apache-2.0 | https://github.com/trinodb/trino |
| Dagster | 1.13.29 | Apache-2.0 | https://github.com/dagster-io/dagster |
| Playwright | 1.65.2 | Apache-2.0 | https://github.com/microsoft/playwright |

Python dependencies installed inside the pipeline image retain their respective
licenses. Container images are pulled from their official registries and pinned
by version tag. Iceberg Spark runtime and AWS bundle JARs are downloaded from
Maven Central and verified by SHA-256 in the pipeline Dockerfile.

Apache, Apache Spark, Apache Iceberg, and Apache Nessie are trademarks of the
Apache Software Foundation. Trino is a trademark of the Trino project.
