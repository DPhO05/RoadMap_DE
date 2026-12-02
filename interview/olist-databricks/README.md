# Retail Product Trend Platform on Databricks (Personal Project: Proposal & Solution Architecture)

**Role:** Data Engineer, Databricks (solo extension of a team course project on the Olist dataset)

**Status:** The order pipeline on Databricks is built and has run on Free Edition. The retail crawl, the MLflow models and the trend agent are designed (draft v0.1, 2 December 2026) and have no code yet. The Databricks code is not published.

![Retail Product Trend Platform HLD](olist_databricks_hld.png)

## Overview

Designed a Databricks lakehouse that combines product data crawled from retail platforms with the Olist order history. It forecasts category demand and scores which products are rising, then lets category managers ask an AI agent about those results.

The Olist part replays about 99,000 orders from 2016 to 2018 through a MySQL source, so the pipeline receives new and changed rows as a live shop would.

## Responsibilities

### Data Platform Architecture (built for orders)

- Built a medallion architecture on Delta tables in Unity Catalog: 9 Bronze tables, normalised Silver tables with a quarantine table, and 35 Gold tables (8 for the market, 27 for sellers).
- Kept one Spark codebase for two targets, a local Apache Iceberg stack and Databricks, and compared them with a parity tool. Bronze matched 9 of 9 comparisons, Silver 17 of 17 and quarantine 9 of 9. Reviews have a documented tolerance.
- Used Auto Loader with checkpoints for Bronze, so a rerun added 0 rows.
- Adapted the code to serverless limits found in a probe phase: no `cache()`, no `input_file_name()`, and different ANSI defaults.

### Retail Crawl and Ingestion (crawl designed, upload built)

- Designed a crawler that takes each retail source through the safest route first: an official API, then schema.org Product JSON-LD, then page selectors.
- Planned lawful and polite collection: respect `robots.txt`, limit the request rate per domain, and never log in, bypass anti-bot measures or collect personal data such as reviewer names.
- Kept raw files unchanged in a landing zone, so a parser fix can be replayed without crawling again. A page layout change then stops one source, not the whole run.
- Placed the crawler outside Databricks, because Free Edition only allows outbound access to a limited set of trusted domains.
- Built the Airflow upload that copies new batches to a Unity Catalog volume. It writes the manifest last, so the Databricks job starts only after all data has arrived. The schedule is still paused.
- Stored prices, ratings, review counts and ranks as dated snapshots, so changes over time can be measured. This history is the planned signal for rising products, because retail pages rarely show units sold.

### Machine Learning with MLflow (designed)

- Designed two models. The first forecasts weekly demand per category from the Olist order history. The second scores product trend from crawled snapshots, using changes in review count, rank and price.
- Stated the limit: Olist covers Brazil from 2016 to 2018 and crawled data covers today, so the two are not joined product by product. Olist serves to train and backtest the category model.
- Defined evaluation as a rolling backtest by time against a seasonal naive baseline, with point-in-time features so no future data leaks into training.
- Planned MLflow Tracking for runs and metrics, Models in Unity Catalog for versions, and an alias that moves only when the new model beats the current one.
- Planned daily batch scoring that writes forecasts to Gold with the model version on every row, and data profiling of inputs and predictions for drift.

### Trend Agent (designed)

- Designed an agent that answers questions such as "Which categories are rising this month?" through fixed, read-only Unity Catalog functions.
- Code computes every number and the LLM only writes the explanation. The same rule is already coded in a local proof of concept that explains dashboard charts.
- Planned MLflow tracing and scorers on a fixed question set, so answers can be checked before each release.
- Limited the agent to Gold tables, so it cannot read raw pages.

### Orchestration and Quality (built for orders)

- Built a Lakeflow Job with a file arrival trigger on the manifest folder: DDL, Bronze, Silver, Gold, then reconciliation checks, with retries and at most one concurrent run.
- Built a check stage that compares manifest row counts with Bronze, then Bronze keys with Silver plus quarantine, and fails the job on a gap. The last recorded dev run passed 235 of 235 checks.
- Planned a second job for monthly training and daily scoring.

### Operations and DevOps

- Defined the job as code with a Declarative Automation Bundle that has dev and prod targets.
- Configured retries and a failure email. Planned CI/CD with short-lived credentials.

## Technologies Used

- **Data Platform (built):** Databricks Free Edition, Unity Catalog, Delta Lake, Apache Spark, Auto Loader, Databricks SQL warehouse
- **Ingestion (built, crawler designed):** MySQL, Apache Airflow, MinIO, Databricks Files API
- **Orchestration and DevOps (built):** Lakeflow Jobs, Declarative Automation Bundles, pytest
- **Machine Learning (designed):** MLflow Tracking, Models in Unity Catalog, Databricks Feature Store, data profiling
- **AI (designed):** Agent Bricks, Unity Catalog functions, MLflow tracing and scorers
- **Serving:** notebooks and Streamlit through the SQL warehouse, with an optional Power BI source that has not been refreshed yet
