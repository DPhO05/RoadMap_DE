# Job Market Data Platform (Personal Project: Proposal & Solution Architecture)

**Role:** AWS Data Engineer (solo project)

**Status:** High-level design, draft v0.5 (2 December 2026), with the change-detection and load-safety design added on 3 December 2026. The AWS region and the detailed implementation are not chosen yet, and no pipeline code has been written.

![Job Market Data Platform HLD](job_market_hld.png)

*This page covers the data engineering part of the diagram: crawl, lakehouse, warehouse, governance and operations.*

## Overview

Designed an AWS lakehouse and warehouse that collects job postings from several public sources for job-market analytics. Most sources offer no change log, so the design centres on detecting changes and making every step safe to run again. Personal data stays out of the analytics layer.

## Responsibilities

### Data Platform Architecture

- Designed a medallion architecture with four layers: raw pages on Amazon S3, Bronze and Silver as Apache Iceberg tables on S3, and Gold in Amazon Redshift Serverless.
- Kept raw pages immutable, so a parser fix can be replayed from Raw without crawling the sites again.
- Let Redshift read Silver in place instead of copying it, so Gold holds only analytics tables and summaries with no personal data.
- Placed only Redshift inside a VPC with no NAT gateway, which avoids the hourly NAT cost.

### Ingestion and Orchestration

- Designed an AWS Lambda crawler that fetches public job pages and stores them unchanged, keeping fetching separate from parsing.
- Planned lawful and polite collection: the crawler respects `robots.txt` and sends at most 1 request per second per domain. LinkedIn data comes from a public Kaggle dataset instead of crawling.
- Split orchestration into two AWS Step Functions state machines: one crawl run per source, and one daily ETL run that reads only raw runs with a complete manifest. Amazon EventBridge Scheduler starts both runs and a scheduled report.
- Defined AWS Glue PySpark jobs that load Raw into Bronze, then parse, clean, standardise and mask personal data into Silver with change history.

### Change Data Capture (CDC)

- Designed snapshot-based and hash-based CDC for sources without a database log. A new job key is an insert, and a changed SHA-256 hash of the business columns is an update.
- Defined a safe delete rule: a posting closes only after it is missing from two consecutive complete snapshots, or its page returns 404. One partial crawl cannot close postings by mistake.
- Modelled Silver as SCD Type 2 with a single Iceberg MERGE that closes the old version and inserts the new one. A posting that reappears after closing opens a new version, even with the same content.
- Added a fetch-time check to every change, close and reopen, so late or replayed data cannot replace newer rows.
- Planned catch-up runs in order, oldest first, so an outage does not lose the versions seen in between.
- Designed incremental Gold loads: Redshift reads only the Silver rows from runs not yet loaded, merges them into Gold, and rewrites the skill bridge for changed postings.
- Designed a rebuild path for parser fixes and old backfills: recompute one source from Bronze, replace it in one Iceberg commit, then reload that source in Gold.

### Idempotency and Recovery

- Designed for at-least-once execution with idempotent writes, so a retry, a duplicate schedule or a repeated backfill creates no duplicate rows or versions.
- Defined a load ledger that records which run reached which layer. Each job picks its input from the ledger and records the result last.
- Defined one write key per layer: source, date and run in Raw; source, URL and fetch time in Bronze; job key and content hash in Silver; job key in the Gold fact table.
- Planned deterministic reruns: the run timestamp comes from the workflow input, hashes are null-safe, and each batch is deduplicated by key and staged once before MERGE.
- Planned each Gold load as one Redshift Data API transaction, so data and ledger commit or roll back together. A client token per step prevents a repeated submission.
- Planned materialized view refresh as a separate step after that commit, so a failed refresh can be rerun alone.

### Data Quality

- Planned reconciliation of Bronze row counts with crawl manifests before Silver starts.
- Designed AWS Glue Data Quality rules per source that stop the run before Gold, and a quarantine table for rejected rows.
- Planned a duplicate-key check after each Gold load, because Redshift does not enforce primary keys.

### Serving

- Designed SQL access for analysts through Redshift for Gold and Amazon Athena for ad-hoc queries on non-personal Silver columns.
- Added a scheduled Lambda report that reads Gold and emails a summary through Amazon SNS.

### Security and Governance

- Defined the access model with one IAM role per workload and least privilege, plus AWS Lake Formation table and column permissions with personal-data columns tagged.
- Centralised table definitions in the AWS Glue Data Catalog and encrypted stored data with AWS KMS keys.

### Operations and DevOps

- Defined all infrastructure as code with AWS CDK on AWS CloudFormation, deployed from GitHub Actions with short-lived credentials and no stored keys.
- Planned monitoring with Amazon CloudWatch logs, metrics and alarms, EventBridge rules for job and workflow failures, SNS email alerts and AWS Budgets cost alerts.

## Technologies Used

- **Data Platform:** Amazon S3, Apache Iceberg, AWS Glue (PySpark ETL, Data Catalog, Data Quality), Amazon Redshift Serverless, Redshift Data API, Amazon Athena
- **Orchestration and Compute:** AWS Step Functions, Amazon EventBridge Scheduler, AWS Lambda
- **Security and Governance:** AWS Lake Formation, AWS IAM, AWS KMS, Amazon VPC
- **Operations:** Amazon CloudWatch, Amazon EventBridge, Amazon SNS, AWS Budgets
- **Infrastructure as Code:** AWS CDK, AWS CloudFormation, GitHub Actions
- **Languages:** Python, SQL
