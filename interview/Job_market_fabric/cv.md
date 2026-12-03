# Job Market Data Platform on AWS and Microsoft Fabric

**Role:** Data Engineer and AI Engineer (personal design project) | December 2026

**Status:** Design only, nothing has run on AWS or Fabric. The Silver MERGE and Gold load rules were checked in DuckDB with fake data.

## Overview

A planned platform that collects job postings from public sources, keeps their change history, and serves two groups: analysts through Power BI, and job seekers through an agentic RAG assistant. AWS keeps the crawl, the raw files and the assistant. Microsoft Fabric takes Bronze to Gold, ETL orchestration and reporting.

## Responsibilities

### Data Platform

- Designed a crawler with one run per source, and raw files on S3 with a manifest written last.
- Planned a OneLake S3 shortcut, so Fabric reads raw files in place without a copy.
- Designed Bronze and Silver as Delta tables in a Lakehouse, and Gold in a Fabric Warehouse for multi-table transactions.
- Designed a daily Fabric pipeline and a Direct Lake semantic model for Power BI.

### CDC and Idempotency

- Designed change detection by snapshots and content hashes. A posting closes only after two complete snapshots in a row without it, or a 404.
- Modelled Silver as SCD Type 2. The MERGE matches on job key and the current-version flag, never on the hash, and skips late data.
- Designed idempotent writes with a load ledger per layer, so a retry of one raw run adds no downstream rows when runs do not overlap.
- Designed the Gold load as one transaction for facts and ledger, after a row-count check against Silver.

### Serving: Agentic RAG (designed)

- **Orchestration.** Designed a stateful flow: a router classifies the question, and an orchestrator with a step limit calls three specialist agents as tools.
- **Agentic retrieval.** Designed query rewriting, hybrid search merged by reciprocal rank fusion, and graded results with at most two corrective retries.
- **Grounding.** Numbers come from predefined SQL templates on a copy of Gold, and code computes the CV match score. A verifier checks citations and digits, redoes once, then falls back to a plain result list.
- **Human in the loop.** The flow pauses to clarify a question, confirm extracted CV skills, or approve loosening a filter the user set.
- **Interrupt and resume.** Each pause saves an expiring checkpoint with masked skills, not CV text. A resume replays only the paused step, so earlier steps do not run again.
- **Safety and evaluation.** Read-only tools against indirect prompt injection, and a planned test set on which the multi-agent version has to beat a single agent.
- **Tech (planned):** LangGraph for the state graph, interrupts and checkpoints, LangChain for model and tool integrations, on Lambda with Bedrock, S3 Vectors, Athena and DynamoDB.

### Security, Cost and Delivery

- Planned column permissions for analysts and no stored AWS keys.
- Estimated an F2 capacity from list prices at 158 USD a month for 12 hours a day, and 321 USD always on.
- Planned CDK for AWS and fabric-cicd for Fabric, from GitHub Actions.

## Technologies

- **Microsoft Fabric:** OneLake, Lakehouse, Delta Lake, Spark notebooks, Warehouse, pipelines, Direct Lake, Power BI
- **AWS:** S3, Lambda, Step Functions, DynamoDB, Bedrock, CDK
- **Languages:** Python (PySpark), SQL, T-SQL
