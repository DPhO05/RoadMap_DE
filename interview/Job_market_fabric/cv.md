# Job Market Data Platform on AWS and Microsoft Fabric

**Role:** AI & Data Engineer (personal design project)

**Team Size:** Solo

**Status:** Design stage. The Silver and Gold load rules and the agent's pause and resume were checked locally with fake data. Nothing has run on Fabric or AWS.

**Overview:** A planned platform that collects job postings from public sources. Analysts follow market trends in Power BI, and job seekers search jobs, match a CV or ask market questions through an agentic RAG layer. Most sources have no change log, so the design centres on change detection (CDC) and loads that are safe to rerun. AWS keeps the crawl, the raw files and the agent; Microsoft Fabric takes Bronze to Gold, ETL orchestration and reporting.

## Responsibilities

### Ingestion (AWS)

- Designed a Lambda crawler with one Step Functions run per source, and raw files on S3 with a manifest written last.
- Designed a OneLake S3 shortcut, so Fabric reads raw files in place without a copy or a stored AWS access key.

### Lakehouse and Warehouse (Microsoft Fabric)

- Designed Bronze and Silver as Delta tables in a Lakehouse, loaded by Spark notebooks with quality checks, a quarantine table and a stop before Gold when a run check fails.
- Designed Gold in a Fabric Warehouse for multi-table transactions: facts, a posting-to-skill bridge and the load ledger commit together.
- Designed a daily Fabric pipeline that checks manifests, runs the notebooks, refreshes the SQL analytics endpoint and loads Gold, oldest pending run first.

### CDC and Idempotency

- Designed change detection by snapshots and content hashes. A posting closes only after two complete snapshots without it, or a 404.
- Modelled Silver as SCD Type 2 on Delta. The MERGE matches job key and the current-version flag, never the hash, because a posting can return to an earlier text.
- Designed a load ledger per layer, so a rerun of the same raw run adds no rows.

### Semantic Model and Metrics

- Designed a Direct Lake semantic model on Gold with a date table and DAX measures such as open postings, salary disclosure rate and demand by skill.
- Designed one metric catalog: each metric has a definition, a business owner, an approval status and a matching SQL template. The agent answers only with approved metrics.
- Designed a daily notebook check that evaluates each DAX measure through semantic link and compares it with its SQL template, so dashboard and agent numbers cannot drift apart unnoticed.

### Serving: Agentic RAG with LangGraph

- **Graph.** A router, a clarify step, an orchestrator with a step limit, three specialist agents as tools (job search, CV match, market questions) and a code verifier.
- **Text-to-SQL on the semantic layer.** The market agent writes no free SQL. It returns a structured choice of approved metric, dimensions and filters; code validates it against the metric catalog and fills a parameterised SQL template on a read-only copy of Gold in Athena.
- **Ambiguity and human in the loop.** The graph pauses with an interrupt when a term fits more than one metric or the period is missing, to confirm extracted CV skills, or to approve loosening a filter the user set. Each pause saves an expiring DynamoDB checkpoint with masked skills, never CV text.
- **Retrieval.** Query rewriting, hybrid search (meaning search plus exact skill match) merged by reciprocal rank fusion, and at most two corrective retries.
- **Determinism.** Temperature 0 and fixed output schemas. Numbers come from SQL results and code computes the CV match score; a verifier checks citations and digits, then falls back to a plain result list.
- **Model per node and model swap.** A small Bedrock model routes and grades, a larger one plans and writes. Every node calls the Bedrock Converse API with its model ID in config, and a new model replaces the old one only after passing the same test set.

### Guardrails and Evaluation

- **Guardrails.** Gold has no personal columns, OneLake security hides them in Silver, and agent tools are read-only. Bedrock Guardrails mask personal data, and tool results are treated as data, not instructions.
- **Evaluation.** A golden set with expected results: recall@10 against keyword search, exact numbers for market questions, and correct pauses for unclear ones. It gates every prompt or model change, and the multi-agent flow must beat a single agent.
- Compared the Fabric data agent and kept the job seeker agent custom, because the data agent is English only and returns at most 25 rows.

## Technologies Used

- **Microsoft Fabric:** OneLake, Lakehouse, Delta Lake, Spark notebooks, Warehouse, pipelines, Direct Lake, Power BI, semantic link, OneLake security
- **AWS:** S3, Lambda, Step Functions, Athena, DynamoDB, Bedrock (Converse API, Guardrails), S3 Vectors, CDK
- **AI:** LangGraph, LangChain
- **Languages:** Python (PySpark), SQL, T-SQL, DAX
