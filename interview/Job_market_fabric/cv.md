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

- **Orchestration.** Designed a stateful agent flow: a router classifies the question, and an orchestrator with a step limit calls three specialist agents as tools.
- **Agentic retrieval.** Designed query rewriting into filters and a search text, hybrid retrieval (semantic search plus exact skill match) merged by reciprocal rank fusion, and grading of the results. Weak results trigger at most two corrective retries.
- **Grounded numbers.** Market questions fill parameters of predefined SQL templates, so figures come from a copy of Gold and not from the model.
- **CV matching.** Skills are extracted into a fixed schema, code computes the score, and the model writes only the explanation.
- **Human in the loop.** Designed three points where a person decides: clarify an unclear question, confirm or edit the extracted skills, and approve loosening a filter the user set.
- **Interrupt and resume.** At each point the flow saves a checkpoint, stops, and continues from the answer. Steps before an interrupt are read-only, so a resume can replay them safely. Checkpoints would expire and hold masked skills, not CV text.
- **Verification loop.** A verifier checks by code that cited postings are open and that digits appear in tool results. The first failure triggers a redo, the second returns a plain result list.
- **Safety.** Posting text is untrusted input (indirect prompt injection): tools are read-only, and it must not add tools or steps.
- **Index freshness.** A numbered daily export updates the index: upsert by job key, delete on close, and a count against Gold.
- **Evaluation.** Planned a labelled set with recall at 10 against keyword search, router and tool-choice accuracy, injection tests, and traces of steps, tokens and latency. The multi-agent version has to beat a single-agent baseline.
- **Tech:** Lambda, Bedrock, S3 Vectors and Athena.

### Security, Cost and Delivery

- Planned column permissions for analysts and no stored AWS keys.
- Estimated an F2 capacity from list prices at 158 USD a month for 12 hours a day, and 321 USD always on.
- Planned CDK for AWS and fabric-cicd for Fabric, from GitHub Actions.

## Technologies

- **Microsoft Fabric:** OneLake, Lakehouse, Delta Lake, Spark notebooks, Warehouse, pipelines, Direct Lake, Power BI
- **AWS:** S3, Lambda, Step Functions, Bedrock, CDK
- **Languages:** Python (PySpark), SQL, T-SQL
