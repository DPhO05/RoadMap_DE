# CV Text: Job Market Data Platform

Full write-up and diagrams: [README](README.md).

## Full Version

### Job Market Data Platform: AWS Lakehouse, Fabric Mapping and Agentic RAG

**Data Engineer, personal design project** | December 2026 | Implementation not started

A planned lakehouse and warehouse for public job postings, with market analytics for analysts and an agentic RAG layer for job seekers. Most sources have no change log, so the design focuses on change detection (CDC) and ETL writes that are safe to rerun (idempotency).

**Data Platform (AWS)**

- Designed a medallion pipeline: raw pages on S3, Bronze and Silver as Iceberg tables built with Glue PySpark, and Gold in Redshift Serverless without personal-data columns.
- Designed Step Functions as one crawl run per source and one daily ETL run, so a failing site does not block other crawls.

**CDC and Idempotency**

- Designed snapshot-based and hash-based CDC. A posting closes only after two complete snapshots in a row without it, or a 404.
- Modelled Silver as SCD Type 2 with one MERGE on job key and current-version flag that skips late data, so far checked only in DuckDB.
- Designed a load ledger and one write key per layer, so retries and backfills of one raw run add no downstream rows.
- Planned each Gold load as one Redshift transaction, so data and ledger commit or roll back together.

**Microsoft Fabric Mapping (documentation review, not run)**

- Reviewed the design against Microsoft Fabric on fit, cost and permissions, and kept AWS as the main platform.
- Mapped SCD Type 2 to Delta MERGE in a Lakehouse, and the Gold load to one T-SQL transaction in Fabric Warehouse.
- Designed a check for SQL analytics endpoint lag: refresh the metadata, then compare row counts with the Silver ledger before commit.
- Mapped reader column permissions to OneLake security, and listed which roles and engines it does not cover.

**Serving Layer: Agentic RAG**

- Designed one orchestrator that calls three specialist agents as tools, for job search, CV matching and market questions, with a step limit and read-only tools.
- Designed retrieval that merges semantic search with exact skill match by reciprocal rank fusion, for Vietnamese and English postings.
- Designed numeric answers from predefined SQL templates on Gold, and a verifier that checks cited postings and digits by code before an answer is returned.
- Designed the search index as a load ledger target: upsert by job key, delete on close, and a daily count check.
- Planned an evaluation set with recall at 10 against keyword search, and a single-agent baseline that the multi-agent version has to beat.

**Quality, Security and Operations**

- Planned quarantine for bad rows and run checks that stop the pipeline before Gold.
- Designed one IAM role per workload, with Lake Formation column permissions for readers.
- Planned AWS CDK deployed from GitHub Actions without stored keys, with CloudWatch and SNS alerts.

**Technologies:** Amazon S3, Apache Iceberg, AWS Glue (PySpark), Amazon Redshift Serverless, AWS Step Functions, AWS Lambda, AWS Lake Formation, Amazon Bedrock (Knowledge Bases, Guardrails), S3 Vectors, AWS CDK, Python, SQL. Mapped: Microsoft Fabric (Lakehouse, Delta Lake, Warehouse, OneLake security), T-SQL.

## Short Version (One-Page CV)

**Job Market Data Platform** (personal design project, implementation not started) | December 2026

- Designed an AWS medallion lakehouse for public job postings: S3, Iceberg on Glue PySpark and Redshift Serverless, orchestrated by Step Functions.
- Designed snapshot-based and hash-based CDC with SCD Type 2, and idempotent loads with a run ledger that commits with Gold data in one transaction.
- Reviewed the design against Microsoft Fabric and mapped three tasks: Delta MERGE for SCD Type 2, a transactional Gold load in Warehouse, and OneLake security.
- Designed an agentic RAG serving layer: one orchestrator, three specialist agents, hybrid retrieval, SQL-based numbers and a code verifier.
- **Tech:** S3, Iceberg, Glue (PySpark), Redshift Serverless, Step Functions, Lambda, Lake Formation, Bedrock, S3 Vectors, CDK, Python, SQL; mapped to Fabric Lakehouse and Warehouse
