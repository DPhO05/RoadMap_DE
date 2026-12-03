# Job Market Data Platform on AWS

**Role:** AWS Data Engineer (personal project)

**Status:** High-level design, draft v0.6 (3 December 2026). No pipeline code has been written and the AWS region is not chosen yet. Source terms and access from AWS are still to be checked.

![Job Market Data Platform HLD](job_market_hld.png)

*The diagram also shows the AI job-matching agent. This page covers the data engineering part.*

## Overview

A planned AWS lakehouse and warehouse to collect job postings from public sources for market analytics. Most sources have no change log, so the design focuses on detecting changes (CDC) and making ETL writes safe to rerun (idempotency).

## Responsibilities

### Architecture

- Designed a medallion pipeline: raw pages on S3, Bronze and Silver as Iceberg tables built with Glue PySpark, and Gold in Redshift Serverless.
- Planned to keep raw pages unchanged, so a parser fix can be replayed without crawling the sites again.
- Planned for Redshift to read non-personal Silver columns in place, so Gold holds no personal data.

### Ingestion and Orchestration

- Designed a Lambda crawler for public job pages and APIs that stores responses as fetched and leaves parsing to Glue.
- Planned collection rules: respect `robots.txt`, at most 1 request per second per domain. LinkedIn data would come from a public Kaggle dataset.
- Designed Step Functions as one crawl run per source and one daily ETL run. A failing site does not block other crawls, and ETL reads only raw runs with a manifest.

### Change Data Capture (CDC)

- Designed change detection by snapshots and content hashes: a new job key is an insert, and a changed hash of the business columns is an update.
- Planned to close a posting only after it is missing from two complete snapshots in a row, or its page returns 404. Time-filtered APIs need a full comparison instead.
- Modelled Silver as SCD Type 2 with one MERGE that closes the old version and inserts the new one, so far checked only in DuckDB. A posting that reappears opens a new version.
- Designed a fetch-time check so late data is skipped, not merged, and planned catch-up runs oldest first.
- Planned Gold loads that merge only the postings changed by runs not loaded yet.
- Designed a rebuild path for parser fixes: recompute one source from Bronze, replace it in one commit, then reload it in Gold.

### Idempotency

- Designed for at-least-once execution with idempotent writes, so retries, duplicate schedules and backfills of one raw run add no downstream rows.
- Designed a load ledger that records which run reached which layer. Each ETL job picks its input from the ledger and writes to it last.
- Defined one write key per layer, such as source, URL and fetch time in Bronze.
- Planned deterministic reruns: the run timestamp comes from the workflow, hashes are null-safe, and each batch is deduplicated before MERGE.
- Planned each Gold load as one Redshift transaction, so data and ledger commit or roll back together.

### Data Quality and Serving

- Planned Bronze row counts checked against each crawl, quality rules that stop the whole run before Gold, and quarantine for bad rows.
- Designed SQL access through Redshift for Gold and Athena for non-personal Silver columns, plus a scheduled email report.

### Security and Operations

- Designed access with one IAM role per workload, Lake Formation table and column permissions for readers, KMS encryption, and source API keys in Secrets Manager.
- Planned infrastructure with AWS CDK, deployed from GitHub Actions without stored AWS keys.
- Planned monitoring with CloudWatch alarms, EventBridge rules for failures, SNS alerts and AWS Budgets.

## Technologies

- **Data platform:** S3, Apache Iceberg, Glue (PySpark, Data Catalog, Data Quality), Redshift Serverless, Athena
- **Orchestration and compute:** Step Functions, EventBridge Scheduler, Lambda
- **Security:** Lake Formation, IAM, KMS, Secrets Manager
- **Operations:** CDK, GitHub Actions, CloudWatch, SNS, Budgets
- **Languages:** Python, SQL
