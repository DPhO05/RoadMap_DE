# Job Market Data Platform on AWS and Microsoft Fabric

**Role:** Data Engineer (personal design project) | December 2026

**Status:** Design only, nothing has run on AWS or Fabric. The Silver MERGE and Gold load rules were checked in DuckDB with fake data.

## Overview

A planned data platform that collects job postings from public sources. Analysts would follow market trends in Power BI, and job seekers would search jobs or match a CV through an agentic RAG layer. Most sources have no change log, so the design centres on change detection (CDC) and loads that are safe to rerun (idempotency). AWS keeps the crawl, the raw files and the job seeker agent. Microsoft Fabric takes Bronze to Gold, ETL orchestration and analyst reporting.

## Responsibilities

### Ingestion (AWS)

- Designed a Lambda crawler with one Step Functions run per source, so a failing site does not block the others.
- Designed raw storage on S3 as versioned files, with a manifest written last for each run.
- Planned a OneLake S3 shortcut, so Fabric reads raw files in place without a copy and without a stored AWS access key.

### Lakehouse and Warehouse (Microsoft Fabric)

- Designed Bronze and Silver as Delta tables in a Lakehouse, loaded by Spark notebooks.
- Designed Gold in a Fabric Warehouse, chosen over a Lakehouse because it supports multi-table transactions.
- Designed a daily Fabric pipeline that checks manifests, runs the notebooks, refreshes the SQL analytics endpoint and loads Gold, with the oldest pending run first.
- Planned quality checks in the notebooks, a quarantine table for bad rows, and a stop before Gold when a run check fails.

### Change Data Capture (CDC)

- Designed change detection by snapshots and content hashes. A posting closes only after two complete snapshots in a row without it, or a 404.
- Modelled Silver as SCD Type 2 on Delta. The MERGE matches on job key and the current-version flag, never on the hash, because a posting can return to an earlier text.
- Designed a fetch-time check that skips late data, and a new version when a closed posting appears again.

### Idempotency

- Designed at-least-once execution with idempotent writes and a load ledger per layer, written last.
- Designed the Gold load as one T-SQL transaction: facts and ledger commit or roll back together.
- Planned a refresh of the SQL analytics endpoint and a row-count check against the Silver ledger before commit, because the endpoint can lag behind Delta.
- Designed recovery from the ledger: a run that misses Gold is loaded the next day.
- Designed a check that detects overlapping runs before Gold. It does not prevent them; the repair is a rebuild from Bronze.

### Serving

- Designed a Direct Lake semantic model and Power BI reports on Gold.
- Designed an agentic RAG layer on AWS: one orchestrator, three agents used as tools, and a verifier that checks cited postings and numbers by code.
- Designed a daily export to S3, so the agent could keep answering while the Fabric capacity is paused.

### Security, Cost and Delivery

- Planned OneLake security column roles on Silver and SQL permissions on Gold for analysts.
- Designed cross-cloud access with an Entra service principal, a read-only IAM role and identity federation.
- Estimated an F2 capacity from list prices at 158 USD a month for 12 hours a day, and 321 USD always on.
- Planned CDK for AWS, and Git integration, fabric-cicd and a variable library for Fabric, from GitHub Actions.

## Technologies

- **Microsoft Fabric:** OneLake, Lakehouse, Delta Lake, Spark notebooks, Warehouse, SQL analytics endpoint, Data Factory pipelines, Direct Lake, Power BI, OneLake security, fabric-cicd
- **AWS:** S3, Lambda, Step Functions, EventBridge Scheduler, Athena, Bedrock, S3 Vectors, IAM, CloudWatch, CDK
- **Languages:** Python (PySpark), SQL, T-SQL
