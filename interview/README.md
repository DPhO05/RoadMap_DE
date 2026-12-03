# Job Market Data Platform on AWS

**Role:** AWS Data Engineer (personal project)

**Status:** High-level design, draft v0.6 (3 December 2026). No pipeline code has been written and the AWS region is not chosen yet.

![Job Market Data Platform HLD](job_market_hld.png)

*The diagram also shows the AI job-matching agent. This page covers the data engineering part.*

## Overview

An AWS lakehouse and warehouse that collects job postings from public sources for market analytics. Most sources have no change log, so the design focuses on detecting changes (CDC) and making every step safe to rerun (idempotency).

## Responsibilities

### Architecture

- Designed a medallion pipeline: raw pages on S3, Bronze and Silver as Iceberg tables built with Glue PySpark, and Gold in Redshift Serverless.
- Split Step Functions into one crawl run per source and one daily ETL run, so a failing site does not block the others.
- Planned a polite Lambda crawler that respects `robots.txt` and sends at most 1 request per second per domain.

### Change Data Capture (CDC)

- Designed change detection by snapshots and content hashes: a new key is an insert, and a changed hash is an update.
- Planned to close a posting only after two complete snapshots without it, or a 404.
- Modelled Silver as SCD Type 2 with one Iceberg MERGE, where late data never replaces newer rows.
- Planned Gold loads that merge only the postings changed since the last load.

### Idempotency

- Designed every step to be safe to run again, so retries and repeated backfills add no duplicates.
- Defined a load ledger of finished runs, written last, and one write key per layer.
- Planned each Gold load as one Redshift transaction, so data and ledger commit or roll back together.
- Kept raw pages unchanged, so later layers can be rebuilt without crawling again.

### Quality, Security and Operations

- Planned count checks against each crawl, quality rules that stop the run before Gold, and quarantine for bad rows.
- Designed access with one IAM role per workload, Lake Formation column permissions and no personal data in Gold.
- Defined infrastructure with AWS CDK, deployed from GitHub Actions without stored keys, with CloudWatch and SNS alerts.

## Technologies

Amazon S3, Apache Iceberg, AWS Glue (PySpark), Amazon Redshift Serverless, Amazon Athena, AWS Step Functions, Amazon EventBridge, AWS Lambda, AWS Lake Formation, AWS IAM, AWS Secrets Manager, AWS CDK, GitHub Actions, Python, SQL
