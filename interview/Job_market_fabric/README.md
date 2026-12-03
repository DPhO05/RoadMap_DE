# Job Market Data Platform: AWS and Microsoft Fabric (Hybrid Variant)

**Status:** Hybrid draft v0.3 (3 December 2026). Design only, not implemented: no pipeline code, and nothing has run on AWS or Fabric. The Silver MERGE and Gold load rules were checked in DuckDB with fake data; the Delta and T-SQL versions have not run. The agent's three pauses, resume, expiry and saved state were checked in LangGraph on a laptop with fake data and no LLM, and the DynamoDB checkpoint rules only against a local mock; sign-in and loosening of agent-added filters were not checked. Source terms are still to be checked.

**Variant:** An alternative to the all-AWS design in [../README.md](../README.md), which stays the cheaper choice at an estimated 19 to 24 USD a month. Why not stay on AWS: this variant costs more; it moves Bronze to Gold to Fabric, keeps the same rules, and gives analysts Power BI.

![Job Market Data Platform HLD, solution approach](job_market_fabric_approach.png)

## Overview

A planned data platform for job postings from public sources: Power BI trends for analysts, and an agentic RAG layer where job seekers search jobs, match a CV or ask a market question. Most sources have no change log, so the design centres on change detection (CDC) and ETL writes that are safe to rerun (idempotency).

## Architecture

- **Kept on AWS:** Designed a Lambda crawler with one Step Functions crawl run per source. Raw pages are kept on S3 as versioned files that the design never edits, manifest written last.
- **Moved to Fabric:** Bronze to Gold, ETL orchestration and analyst serving.
- **Two handoffs:** Planned a read-only OneLake S3 shortcut for raw files, and a daily export (Gold extract, plus job documents from Silver) that a Lambda export puller copies back to S3.
- Planned collection rules: respect `robots.txt`, at most 1 request per second per domain.

The diagram shows the approach. The detailed diagram, with 12 numbered steps, is in [detail_fabric.md](detail_fabric.md) (Vietnamese).

## What Fabric Does and Why

- **OneLake S3 shortcut for raw files.** Chosen over Copy job: the shortcut can use an Entra service principal with an IAM role, the copy connector takes an access key only.
- **Lakehouse for Bronze and Silver.** Delta tables written by Spark notebooks. Fabric engines read Delta directly, and the planned Spark logic needs no Glue-only features.
- **Warehouse for Gold.** Chosen over Lakehouse for multi-table transactions, so facts and ledger commit together.
- **Fabric pipeline for ETL.** One schedule; the first notebook checks S3 manifests. A second trigger after the first run has finished finds no pending run. Overlapping runs are detected by a check, not prevented.
- **Direct Lake semantic model and Power BI for analysts.** Direct Lake on SQL is planned because Gold access is SQL GRANT, although on OneLake is the recommended option for new models.
- **Fabric data agent, an option.** English only, at most 25 rows, paid capacity, no CV files. The job seeker agent stays custom on AWS.
- **Cost from list prices.** F2, the smallest provisioned capacity: an estimated 321.20 USD a month always on (2 CU x 0.22 USD x 730 h), or 158.40 USD for 12 hours a day over 30 days.
- Warehouse compute and Power BI licences are not priced.

## CDC and Idempotency

- Designed change detection by snapshots and content hashes. A posting closes only after two complete snapshots in a row without it, or a 404.
- Modelled Silver as SCD Type 2: version changes in one Delta MERGE, closes in one UPDATE. The MERGE matches on job key and the current-version flag, never on the hash, because a posting can return to an earlier text.
- Designed a fetch-time check so late data is skipped, and planned catch-up runs oldest first.
- Designed at-least-once execution with idempotent writes and a load ledger per layer, written last. A retry of one raw run adds no downstream rows when runs do not overlap.
- Gold would load the runs in the Silver ledger that are missing from its own, so a failed load is picked up the next day. Facts and ledger commit in one transaction.
- Warehouse would read Silver through the SQL analytics endpoint, which can lag behind Delta, so the design refreshes it and compares row counts with the Silver ledger before commit.

## Serving: Agentic RAG

- **Orchestration.** Designed a stateful flow, planned in LangGraph: a router classifies the question, and an orchestrator with a step limit calls three agents as tools.
- **Agentic retrieval.** Designed query rewriting, hybrid search merged by reciprocal rank fusion, and graded results with at most two corrective retries.
- **Grounding.** Numbers come from predefined SQL templates and the CV match score from code. A verifier checks cited postings and digits by code, redoes once, then falls back to a plain result list.
- **Human in the loop.** The flow pauses for the user at three points: to clarify a question, to confirm extracted CV skills, and to approve loosening a filter the user set. A filter the agent added itself is loosened without asking.
- **Interrupt and resume.** Each pause is its own step, so a resume replays only that step and does not extract the skills again. The reply must match the pause it answers, come from the same signed-in user and arrive before the pause expires. Each reply first takes a claim with a lease, by a conditional write, and only then reads the saved state. So two replies cannot resume the same pause, and a stale reply runs nothing and gets the current question or result back.
- **Saved state.** A checkpoint holds the masked question, masked skills, filters and job keys. CV text is passed beside the saved state, not in it, because LangGraph saves the whole state. If the router has to clarify first, the CV is sent again with the reply. Checkpoints are planned in one DynamoDB table: written only when the flow pauses, fails or finishes, valid for 30 minutes, and deleted once the answer is sent.
- The agent would read a serving copy of Gold on S3 through Athena and search job documents in Bedrock Knowledge Bases on S3 Vectors, so it could keep answering while the Fabric capacity is paused and rejects queries.
- The Guardrails tier that supports Vietnamese uses cross-Region inference, and the data law is not checked, so only own or fake CVs would be used.

## Security and Operations

- Planned analysts as workspace Viewers: OneLake security column roles on Silver (endpoint in user identity mode, default reader role removed) and SQL permissions on Gold. Workspace Admin, Member and Contributor are not restricted.
- Designed cross-cloud access without stored AWS keys: Fabric would assume a read-only IAM role as an Entra service principal, and the export puller would use IAM outbound identity federation.
- The service principal keeps one client secret, in the Fabric connection, with a copy in Key Vault for rotation.
- Notebooks would run as the workspace identity. Stored procedure, Lookup and Copy activities need an organizational account, so a user or service account would own those connections; its secret handling is not checked.
- Planned CDK for AWS, and Git integration, fabric-cicd and a variable library for Fabric (dev and prod workspaces), from GitHub Actions, plus a CloudWatch alarm when no fresh export arrives.

## Technologies

- **Designed on AWS:** S3, Lambda, Step Functions, EventBridge Scheduler, Athena, DynamoDB, Bedrock (models, Knowledge Bases, Guardrails), S3 Vectors, IAM, KMS, Secrets Manager, CloudWatch, CDK
- **Planned for the agent:** LangGraph (state graph, interrupts, checkpoints), LangChain (model and tool integrations)
- **Designed on Microsoft Fabric:** OneLake shortcuts, Lakehouse, Delta Lake, Spark notebooks, Warehouse, SQL analytics endpoint, pipelines, Direct Lake, Power BI, OneLake security, fabric-cicd
- **Languages:** Python, SQL, T-SQL

## CV bullets

- Designed a hybrid AWS and Microsoft Fabric lakehouse for job postings: crawl and raw files on AWS, Delta Bronze and Silver in a Lakehouse, Gold in a Fabric Warehouse.
- Designed snapshot-based and hash-based CDC with SCD Type 2 on Delta; the MERGE and load rules were checked in DuckDB with fake data.
- Designed idempotent loads with a run ledger: Gold facts and ledger commit in one Warehouse transaction after a row-count check.
- Planned a Fabric pipeline that picks pending raw runs oldest first, and a Direct Lake semantic model with Power BI reports.
- Designed cross-cloud access through a read-only OneLake S3 shortcut and identity federation.
- Designed an agentic RAG layer on a serving copy of Gold, with human-in-the-loop pauses, resumable checkpoints without CV text, and a code verifier.
