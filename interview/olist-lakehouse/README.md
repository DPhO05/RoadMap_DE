# Olist E-Commerce Data Platform (Team Course Project: Iceberg Lakehouse)

**Role:** Data Engineer, lakehouse pipeline and reliability (team course project)

**Status:** Runs end to end in Docker Compose on one machine (November 2026). It is not a production deployment. The main pipeline is on a pushed branch that is not merged. Items marked *local branch* are finished and checked on my machine, but not merged. Change data capture is designed only.

![Olist E-Commerce Data Platform architecture](olist_lakehouse_hld.png)

## Overview

A batch data platform on Olist, a public Brazilian e-commerce dataset with about 99,000 orders. A simulator replays the orders into MySQL like a live shop. Airflow moves new and changed rows to a landing zone, and Spark builds Bronze, Silver and Gold as Apache Iceberg tables.

Managers read a Power BI report and sellers use a Streamlit dashboard, both on ClickHouse. Data analysts query Silver and Gold through Trino in notebooks.

I worked on the lakehouse pipeline: Bronze loading, Silver and quarantine, the ETL schedule, safe serving loads, access control and backup. Teammates built most of the simulator, the ingest and reconcile jobs, the Gold models and the reports.

## Responsibilities

### Lakehouse Pipeline

- Reworked Bronze into an append-only layer that keeps every delivered row version and every reference snapshot. A rerun with no new files adds 0 rows.
- Fixed Bronze so that it reloads a batch that an ingest retry rewrote, by comparing the file modification time as well as the path.
- Rebuilt Silver as 9 entity tables in third normal form on natural keys, with the newest version per key. Surrogate keys and report shapes moved to Gold.
- Integrated the seller branch into the pipeline, and gave the market branch (8 tables) and the seller branch (27 tables) separate namespaces, because one branch's setup script dropped a table of the other.

### Data Quality

- Built a quarantine table that keeps each rejected row with its rule, reason and original payload. Rules cover null keys, missing parents, unreadable purchase times and the order timeline.
- Verified the counts across layers on one run: 80,546 orders in Bronze equal 79,939 in Silver plus 607 in quarantine, and the same 79,939 reach Gold and ClickHouse.
- Made the choice between reviews that share one id repeatable, with a tie breaker on the order id (*local branch*).
- Moved the empty-table check before the write, so a bad input keeps the last good Silver orders and Gold tables (*local branch*).

### Orchestration

- Built the hourly Airflow DAG that runs Bronze, Silver, both Gold branches and the ClickHouse loads, in 4 to 6 minutes per run.
- Skipped runs when there is no new landing manifest, and saved the processed manifest only after both branches succeed, so a failed run is repeated in full.
- Limited Spark to one stage at a time through a pool with one slot, because the worker has little memory.
- Moved Airflow into its own stack, separate from the source (*local branch*).

### Serving

- Changed the ClickHouse load to fill staging tables and swap them in after every load succeeds. Before that, one failed insert left the dashboards reading empty tables.
- Rejected a date filter in overwrite mode, because it replaced whole Bronze tables with one date range.

### Security and Recovery (local branch)

- Replaced the shared MinIO root key with one least-privilege user per engine. A script runs 40 permission checks, and all pass.
- Limited the ETL database user to read access on 9 named tables.
- Bound lakehouse ports to loopback and closed unused ones.
- Built backup for the Iceberg catalog and the bucket, with a check that every catalog pointer has its metadata file.
- Ran a restore drill on an isolated stack. All 83 catalog tables came back, and row counts of five sample tables matched the live ones.

### Change Data Capture (designed)

- Designed log-based capture with Debezium and Kafka to replace polling by update time, which cannot see deleted rows or late commits.
- Planned Bronze to keep every change event, and Silver to apply deletes in binlog order.

### Known Limits

- One machine with one node per service, so there is no high availability.
- Silver and Gold are rebuilt in full on every run, and no Iceberg maintenance job runs yet.
- Each table commits on its own. There is no single publish step across tables.
- Airflow starts Spark through the Docker socket, which is acceptable for local use only.

## Technologies Used

- **Storage and table format:** MinIO, Apache Iceberg, Iceberg REST catalog on PostgreSQL, Parquet
- **Processing and query:** Apache Spark (PySpark), Trino
- **Orchestration:** Apache Airflow
- **Source:** MySQL, Python order simulator
- **Serving:** ClickHouse, Power BI, Streamlit, Jupyter
- **Operations:** Docker Compose, Git
- **Designed only:** Debezium, Apache Kafka
