# Multi-Chain Retail Data Platform on Databricks (Personal Project: Proposal & Solution Architecture)

**Role:** Data Engineer and Solution Designer, Databricks (solo project that extends a team course project)

**Status:** Design draft v0.2 (2 December 2026). The retail group is a business scenario, not a client. Prototyped: the order pipeline from landing files to Gold, which has run on Databricks Free Edition with a replayed public order dataset (Olist). Designed only: multi-chain integration, the crawler, access policies, dashboards, forecasting models, agents and CI/CD. The Databricks code is not published.

![Multi-Chain Retail Data Platform HLD, end to end](retail_hld.png)

![Multi-Chain Retail Data Platform HLD, ML and agents](retail_hld_ml_agents.png)

## Overview

Designed a lakehouse on Databricks for a retail group that runs several store chains and wants to manage them in one system. Each chain keeps its own point-of-sale, order and inventory systems, so the platform integrates their data into one model with shared store and product master data. Public product pages and prices are also crawled from many store sites, so the group can compare prices and assortment.

End users read analytics dashboards scoped to their role, from group executives to store managers. On the same data, AI agents write period reports and support analysis, and a machine-learning branch forecasts demand and trends so the business can plan stock and promotions.

The target is a paid Databricks workspace on AWS. The prototype replays about 99,000 public orders from 2016 to 2018 as one chain, so it proves the pipeline pattern and not the multi-chain parts.

## Responsibilities

### Data Platform Architecture (prototyped for one order source, multi-chain designed)

- Designed a medallion architecture on Delta tables in Unity Catalog. Bronze keeps every delivered row version per chain and source, Silver holds one conformed model for all chains, and Gold holds a dimensional model.
- Planned metric views on Gold, so revenue, units and stock cover have one definition for dashboards, Genie and agents.
- Designed store and product master data with SKU matching: barcode first, then brand and name. A data steward reviews uncertain matches.
- Planned unit and currency normalisation in Silver, with the chain and store kept on every row.
- Prototyped the pattern for one order source: 9 Bronze tables, normalised Silver tables with a quarantine table, and 35 Gold tables.

### Ingestion and Crawl (file route prototyped, the rest designed)

- Chose an ingestion route per source type. Chain databases use change data capture through Lakeflow Connect. Exports, supplier files and calendar files land on Amazon S3 and load through Auto Loader. Public store sites use a crawler.
- Designed onboarding by configuration: one source registry entry names the chain, route, mapping, schedule and owner, and the job runs once per entry.
- Designed the crawler as an AWS Fargate task that Amazon EventBridge Scheduler starts per store site. It tries an official API first, then schema.org Product JSON-LD, then page selectors.
- Planned lawful and polite collection: respect `robots.txt`, limit the request rate per site, and never log in, bypass anti-bot measures or collect personal data such as reviewer names.
- Kept raw files immutable in the landing zone, so a parser fix or a backfill replays from landing without asking the source again.
- Prototyped the file route with a local landing bucket and a Unity Catalog volume. Each batch writes its manifest last, Auto Loader loads each file once, and a rerun added 0 rows. The upload schedule is still paused.

### Orchestration and Data Quality (prototyped, per-source rules designed)

- Built a Lakeflow Job with a file arrival trigger: Bronze, Silver, Gold, then reconciliation checks, with retries and at most one concurrent run.
- Built checks that compare manifest row counts with Bronze, then Bronze keys with Silver plus quarantine, and fail the job on a gap. The last recorded dev run passed 235 of 235 checks.
- Compared the Databricks tables with a local reference stack. Bronze matched 9 of 9 comparisons, Silver 17 of 17 and quarantine 9 of 9.
- Designed quality rules per source, with rejected rows quarantined by rule and source. Late rows, duplicates and deletes are resolved in Silver by change order.

### Serving and Analytics (designed)

- Designed AI/BI dashboards for executives, regional managers, category managers and store managers. Each viewer sees only the rows of their chain, region or store.
- Planned Genie for questions in plain language over the metric views, and one SQL warehouse as the read point for analysts and BI tools.
- Decided against a custom API, because dashboards, Genie and the SQL warehouse cover the stated users.

### Machine Learning (designed)

- Designed a forecasting branch for demand and trends with MLflow Tracking, Models in Unity Catalog and champion and challenger aliases.
- Defined the promotion gate: a new model must beat the current model and a seasonal naive baseline in a rolling backtest, and a person approves the alias move.
- Planned time series feature tables with point-in-time joins, so no future data leaks into training.
- Planned batch scoring that writes forecasts to Gold with the model version on every row. Scoring falls back to the baseline when the current model fails its checks.
- Planned drift and accuracy monitoring with data profiling. A drift alert or the schedule starts retraining, and planners see each forecast next to actual sales.
- Stated the limit: the Olist history can train and backtest a category forecast only, and crawled prices are not joined to it product by product.

### AI Agents (designed)

- Designed a report-writing agent that drafts period summaries for each role. Every number comes from read-only Unity Catalog functions over the metric views.
- Designed a planning assistant that turns forecasts and stock into reorder and promotion proposals, and a triage agent that groups quarantined rows by cause and drafts the incident note.
- Kept numbers, joins and thresholds in code, so the LLM only writes wording. The same rule is coded in a local proof of concept that explains dashboard charts. Its live LLM checks are not finished.
- Required human approval: agents write drafts with a pending status, and a review app records who approved or rejected each one. No agent changes business data or sends anything before approval.
- Planned MLflow Tracing and scorers on a fixed question set before each release, with the LLM endpoint behind Unity Gateway guardrails and rate limits.

### Security and Governance (designed)

- Defined one catalog per environment, groups from the identity provider, and one service principal per workload with least privilege.
- Planned row filters and column masks per chain through attribute-based policies. Personal data is tagged, masked, and kept out of Gold and the agents.
- Planned Unity Catalog lineage and audit logs, so a dashboard number can be traced back to its source file.

### Operations and DevOps (bundle prototyped, the rest designed)

- Defined the job as code with a Declarative Automation Bundle. The dev and prod targets exist, and a staging target is designed.
- Planned CI/CD with GitHub Actions: tests and bundle validation on each pull request, short-lived credentials, and an approval before a production deploy.
- Planned monitoring with job notifications, SQL alerts on check results, anomaly detection for late or shrinking tables, and budgets with usage tagged per workload.
- Planned recovery by replay from the landing zone and Delta table history. Cross-region disaster recovery is not designed yet.

## Technologies Used

- **Data Platform (prototyped):** Databricks, Unity Catalog, Delta Lake, Apache Spark, Auto Loader, Databricks SQL warehouse
- **Data Platform (designed):** Lakeflow pipelines, Lakeflow Connect, Unity Catalog metric views
- **Ingestion and Crawl (designed):** Amazon S3, AWS Fargate, Amazon EventBridge Scheduler
- **Prototype stand-ins (prototyped):** MySQL, Apache Airflow, MinIO, Databricks Files API
- **Orchestration and DevOps (prototyped):** Lakeflow Jobs, Declarative Automation Bundles, pytest
- **Orchestration and DevOps (designed):** GitHub Actions
- **Serving (designed):** AI/BI dashboards, Genie, Databricks Apps
- **Machine Learning (designed):** MLflow Tracking, Models in Unity Catalog, Databricks Feature Store, data profiling
- **AI (designed):** Agent Bricks, Unity Catalog functions, Unity Gateway, MLflow Tracing and scorers
- **Security and Operations (designed):** attribute-based access control, row filters and column masks, system tables, budgets
