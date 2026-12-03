# Multi-Chain Retail Data Platform on Databricks

**Role:** Data Engineer (personal project that extends a team course project)

**Status:** Design draft v0.3 (3 December 2026). The retail group is a business scenario, not a client. Only the order pipeline, landing to Gold, has run, on Databricks Free Edition with a replayed public dataset (Olist, about 99,000 orders). The Databricks code is not published.

![Multi-Chain Retail Data Platform HLD, end to end](retail_hld.png)

![Multi-Chain Retail Data Platform HLD, page 2](retail_hld_ml_agents.png)

*The diagrams also show AI agents. This page does not cover them.*

## Overview

A design for a Databricks lakehouse on AWS that brings the sales, order and stock data of several store chains into one model, and adds public prices crawled from store sites. The design focuses on change data capture (CDC) and on rerunnable loads.

## Responsibilities

### Architecture (one order source prototyped, multi-chain designed)

- Designed a medallion lakehouse on Delta tables in Unity Catalog: Bronze keeps row versions as delivered, Silver is one conformed model, and Gold is dimensional.
- Designed store and product master data with SKU matching: barcode first, then brand and name. A steward reviews unsure matches.
- Ported the team pipeline to Databricks: 9 Bronze tables, normalised Silver tables with quarantine, and 35 Gold tables.

### Ingestion (file route prototyped, the rest designed)

- Chose one route per source type: Lakeflow Connect for databases, S3 and Auto Loader for files, and a Fargate crawler for public store sites.
- Outlined onboarding by configuration, with one registry entry per chain and source.
- Planned polite crawling: respect `robots.txt`, limit the request rate, collect no personal data.

### Change Data Capture (designed; polling prototyped)

- Designed capture of inserts, updates and deletes through Lakeflow Connect. In Silver, AUTO CDC would order late rows by a sequence column and apply deletes.
- Prototyped polling instead: the team's extract reads by an `updated_at` watermark that moves only after the manifest is written. It cannot see deletes or intermediate versions.
- Kept landed row versions in Bronze. Silver picks the newest per key by source update time, then load time, with no tie-break.
- Tested one rewritten file in a probe: Auto Loader loaded it again. In the pipeline, Silver then keeps the newest row per key.

### Idempotency (prototyped)

- Built an upload that copies data files first, the manifest last, and checks file sizes. A second run copied nothing. The schedule is still paused.
- Used Auto Loader checkpoints to track loaded files. A dev Bronze rerun added 0 rows.
- Rebuilt each Silver and Gold table with one overwrite, and replaced quarantine rows per target table, so a retry replaces rows.
- Built a Lakeflow Job with a file arrival trigger, one retry per build task and one concurrent run.

### Data Quality (prototyped for one source)

- Built checks of manifest row counts against Bronze, and Bronze key counts against Silver plus quarantine. A gap fails the job after Gold is written.
- The last recorded dev run passed 235 of 235: 195 batch counts, 5 key counts, 35 Gold not-empty checks.
- Compared counts and key hashes with the same code run locally: Bronze matched 9 of 9 checks, Silver 17 of 17 (reviews within 100 rows), quarantine 9 of 9.

### Serving and Forecasting (designed)

- Designed metric views and dashboards where row filters limit each viewer to their chain, region or store.
- Designed demand forecasting with MLflow: a new model must beat a seasonal baseline in a backtest, and a person approves it.

### Security and Operations (bundle prototyped, the rest designed)

- Designed one service principal per workload, with row filters and column masks per chain.
- Defined the job as code in a Declarative Automation Bundle with dev and prod targets in one workspace. Planned GitHub Actions with an approval before production.
- Planned recovery by replay from landing, SQL alerts and budgets.

## Technologies

- **Prototyped:** Databricks, Unity Catalog, Delta Lake, Apache Spark, Auto Loader, Lakeflow Jobs, Declarative Automation Bundles, SQL warehouse, Apache Airflow, MinIO
- **Designed:** Lakeflow Connect, Lakeflow pipelines, metric views, AI/BI dashboards, MLflow, Amazon S3, AWS Fargate, Amazon EventBridge Scheduler, GitHub Actions
- **Languages:** Python, SQL
