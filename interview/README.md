# Job Market Data Platform: AWS Lakehouse, Fabric Mapping and Agentic RAG

**Role:** Data Engineer (personal project)

**Status:** High-level design, draft v0.7 (3 December 2026). No pipeline or agent code has been written. The main design is on AWS, and the AWS region is not chosen yet. The Microsoft Fabric part comes from a documentation review and has not run. Source terms and access from AWS are still to be checked.

![Job Market Data Platform HLD, end to end](job_market_hld.png)

## Overview

A planned lakehouse and warehouse for job postings from public sources. Analysts would query market data. Job seekers would search jobs, match a CV or ask a market question through an agentic RAG layer. Most sources have no change log, so the pipeline is designed around change detection (CDC) and ETL writes that are safe to rerun (idempotency).

## Data Pipeline (AWS, designed)

- Designed a medallion pipeline: raw pages on S3, Bronze and Silver as Iceberg tables built with Glue PySpark, and Gold in Redshift Serverless with no personal-data columns.
- Designed a Lambda crawler, with one Step Functions crawl run per source and one daily ETL run that reads only raw runs with a manifest.
- Planned collection rules: respect `robots.txt`, at most 1 request per second per domain. LinkedIn data would come from a public Kaggle dataset.

### Change Data Capture (CDC)

- Designed change detection by snapshots and content hashes. A posting closes only after two complete snapshots in a row without it, or a 404. Time-filtered APIs need a full comparison instead.
- Modelled Silver as SCD Type 2 with one MERGE, so far checked only in DuckDB. It matches on job key and the current-version flag, never on the hash, because a posting can return to an earlier text.
- Designed a fetch-time check so late data is skipped, and planned catch-up runs oldest first.

### Idempotency

- Designed at-least-once execution with idempotent writes, so retries and backfills of one raw run add no downstream rows.
- Designed a load ledger of runs per layer, written last. Gold keeps its own ledger in Redshift, committed in the same transaction as the data.
- Planned rows that fail quality rules to go to quarantine, and failed run checks to stop the run before Gold.

## Microsoft Fabric Mapping (reviewed, not run)

Reviewed the same design against Microsoft Fabric. The result: keep the pipeline on AWS and map three tasks to Fabric: SCD Type 2, the Gold load, and reader access.

![Three tasks mapped to Microsoft Fabric](job_market_fabric.png)

- **SCD Type 2 with Delta MERGE.** Mapped the Silver rules to Delta tables in a Fabric Lakehouse with the same match condition and late-data check.
- **Gold load in Fabric Warehouse.** Mapped facts and ledger to one T-SQL transaction. Warehouse uses snapshot isolation with conflicts at table level, so a run that loses a conflict rolls back both, and the design adds a retry with backoff.
- **Endpoint lag in the Gold load.** Warehouse would read Silver through the SQL analytics endpoint, which can lag behind Delta. The design would refresh the metadata and compare row counts with the Silver ledger before commit.
- **Reader access with OneLake security.** Mapped Silver column permissions to OneLake roles for viewers, with the SQL analytics endpoint in user identity mode and the default reader role removed. Workspace Admin, Member and Contributor are not restricted, and Gold in Warehouse would need its own SQL permissions.
- **Analyst questions, an option.** If Gold were also loaded into Warehouse on a paid capacity, a Fabric data agent could serve internal analysts. It is read-only, uses the caller's permissions, supports English only, and returns at most 25 rows. It is not planned for job seekers or CVs.
- **Why not all of it.** An F2 capacity that is always on is estimated at 321 USD a month from public prices in Southeast Asia, and a paused capacity rejects queries. Polite crawling would also pay for waiting time.

## Serving Layer: Agentic RAG (designed)

![Agentic RAG serving layer](job_market_serving.png)

### Agents and tools

- **Router:** a small classification step. If it is unsure, it asks the user.
- **Job search agent:** turns a question into filters and a search text, retrieves, grades the results, and retries at most twice with looser filters.
- **CV match agent:** extracts skills into a fixed schema in memory, calls the job search agent, and scores by code. The model writes only the explanation.
- **Market analyst agent:** fills parameters of predefined SQL templates. Numbers come from Gold, never from vector search or from the model.
- **Verifier:** would check by code that cited postings exist and are open in Gold, and that numbers written as digits appear in a tool result. A grounding check comes last. Numbers in words can still pass.

Agents would run as tools of one orchestrator with a step limit, not as a free group chat. Anthropic reports about 15 times the tokens of a chat for its multi-agent system, so agents are split only where tools or permissions differ. A single agent is the planned baseline, and the split stays only if it scores better on the same set.

### Retrieval

- Designed one document per open posting, with a multilingual embedding for Vietnamese and English text. Retrieval quality in Vietnamese is not tested.
- Planned two retrieval legs: semantic search in S3 Vectors, and exact skill match in Gold. Reciprocal rank fusion merges them, because Bedrock Knowledge Bases on S3 Vectors is semantic only.
- Designed the index as one more ledger target: upsert by job key, delete on close, and a daily count of open postings against indexed documents.

### Safety, privacy and evaluation

- Designed to treat posting text as untrusted input: tools are read-only, posting text must not add tools or steps, and the orchestrator has no write access.
- Planned to keep a CV in memory for one request, mask the names and contacts found in it before model calls, and keep CV text out of logs and traces. The Guardrails tier that supports Vietnamese uses cross-Region inference, so CV text could leave the Region, and the data law is not checked. Until then only own or fake CVs would be used.
- Planned an evaluation set of 30 to 50 labelled CV and job pairs, with recall at 10 against a keyword baseline, SQL answers against known results, and injection test postings.

## Security and Operations (planned)

- Designed one IAM role per workload, Lake Formation column permissions for readers, KMS encryption, and API keys in Secrets Manager.
- Planned AWS CDK deployed from GitHub Actions without stored AWS keys, with CloudWatch alarms, SNS alerts and AWS Budgets.

## Technologies

- **Designed on AWS:** S3, Apache Iceberg, Glue (PySpark), Redshift Serverless, Athena, Step Functions, EventBridge Scheduler, Lambda, Lake Formation, Bedrock (models, Knowledge Bases, Guardrails), S3 Vectors, CDK
- **Mapped to Fabric:** Lakehouse, Delta Lake, Warehouse, SQL analytics endpoint, OneLake security, Fabric data agent, T-SQL
- **Languages:** Python, SQL
