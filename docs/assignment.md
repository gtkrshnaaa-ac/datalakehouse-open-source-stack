# Assignment Context and Answer Mapping

## Original Prompt

> jika ditugaskan untuk membuat data lakehouse, software apa yang akan digunakan?
> 1. Software harus free/open source
> 2. Boleh 1 software saja mencakup semua komponen data lakehouse, atau lebih dari 1 software. jika lebih dari 1, harus paham keterkaitan antar software tersebut. jika hanya 1, maka harus paham apa saja komponen di software tersebut yang membentuk data lakehouse

## English Translation

If assigned to build a data lakehouse, which software would be used?

1. The software must be free and open source.
2. A single software may cover every data lakehouse component, or more than one software may be used. If more than one is used, the relationships among the software must be understood. If only one is used, the components inside that software that form the data lakehouse must be understood.

## Answer Mapping

| Prompt requirement | Where it is answered | Evidence |
| --- | --- | --- |
| Free/open-source software | README section 1 and 3.1, PRD section 5 | All six selected components are Apache-2.0; THIRD_PARTY_NOTICES.md |
| Either one software or multiple software with relationships | README sections 2 and 3 | Single-software candidates rejected in section 2; six-component relationship map and protocol contracts in sections 3.1 and 3.8 |
| Understanding each software component and function | README sections 3.2 through 3.7 | Six deep dives covering internal components, functions, mechanisms, strengths, weaknesses, and alternatives |
| Working proof of work | README section 5, docs/evidence/ | 38/38 verification checks, 10/10 browser screenshots, raw JSON evidence |
| Reproducible implementation | README section 9, docs/operations.md | Docker Compose stack, deploy.sh, redeploy.sh, test.sh, clean.sh |

## Short Answer

Use a composable open-source lakehouse: SeaweedFS for S3-compatible object storage, Apache Iceberg for the open table format, Project Nessie for the Iceberg REST Catalog and Git-like versioning, Apache Spark for batch ETL, Trino for interactive SQL and multi-engine proof, and Dagster for asset orchestration. No single open-source project covers all six layers with production maturity while keeping storage, table format, and compute independent.
