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
| Playwright-core | 1.65.2 | Apache-2.0 | https://github.com/microsoft/playwright |
| boto3 and botocore | 1.45.6 | Apache-2.0 | https://github.com/boto/boto3 |
| Chromium (Alpine package) | 159.0.8154.58 | BSD-3-Clause and third-party licenses | https://www.chromium.org/ |
| Node.js runtime image | 24 | MIT | https://github.com/nodejs/node |

Python dependencies installed inside the pipeline image retain their respective
licenses. Container images are pulled from their official registries and pinned
by version tag. Iceberg Spark runtime and AWS bundle JARs are downloaded from
Maven Central and verified by SHA-256 in the pipeline Dockerfile.

Apache Spark and Apache Iceberg are trademarks of the Apache Software
Foundation. Project Nessie, Trino, SeaweedFS, Dagster, Playwright, and other
names are trademarks of their respective projects.
