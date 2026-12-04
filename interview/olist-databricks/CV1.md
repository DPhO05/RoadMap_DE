**Role:** Data & AI Engineer (personal design project)

**Team Size:** Solo

**Status:** Designed end to end. The order pipeline is prototyped on Databricks Free Edition with a public retail dataset; the analytics agent and the forecasting branch are designed, not built.

**Overview:** Designed a Databricks Lakehouse for a retail group that wants to manage several store chains in one system. It integrates each chain's point-of-sale, order and inventory data under shared store and product master data, and adds public product pages and prices crawled from many store sites to compare prices and assortment.

End users, from executives to store managers, get dashboards scoped to their role. An analytics agent answers business questions in plain language by generating SQL over governed metric views, and a machine-learning branch forecasts demand to plan stock and promotions.

## Responsibilities

### Data Platform Architecture

- Designed a medallion architecture on Delta tables in Unity Catalog. Bronze keeps every delivered row version per chain and source; Silver holds one conformed model for all chains, and Gold holds a dimensional model.
- Prototyped the order pipeline on Databricks: Auto Loader into Bronze, Silver with a quarantine table, and Gold, run as a Lakeflow Job with 235 reconciliation checks.
- Designed store and product master data with SKU matching: barcode first, then brand and name. A data steward reviews uncertain matches.
- Planned unit and currency normalization in Silver, with the chain and store kept on every row.

### Semantic Layer and Metadata

- Designed Unity Catalog metric views on Gold as the single semantic layer, so revenue, units and stock cover have one definition for dashboards, Genie and the agent.
- Each metric carries a business owner, a definition, synonyms and an approval tag. The agent may query approved metrics only.

### Analytics Agent: Text-to-SQL with LangGraph

- Designed a LangGraph state graph with six nodes: route, clarify, plan, generate SQL, validate and answer.
- **Ambiguity:** the plan node maps the user's terms to metrics and dimensions through metric synonyms. When a term fits more than one metric or the period is missing, the graph pauses with an interrupt and asks the user.
- **SQL validation:** before execution, code parses the SQL with sqlglot, allows only SELECT on approved metric views, adds a row limit and a timeout, then runs EXPLAIN. A failed check goes back to the generator once, then the agent asks a clarifying question.
- **Model per node:** a small, fast model for routing and the answer text, a stronger model for planning and SQL. Validation and number formatting are plain code. Each node's model is picked by evaluation score, latency and cost.
- **Deterministic output:** temperature 0, structured outputs with a fixed schema, numbers copied from the query result by code, and frequent questions served by parameterised SQL templates.

### Guardrails, Evaluation and Model Swap

- **Guardrails:** the agent runs as a service principal that can read Gold metric views only. Unity Catalog column masks hide customer data, and row filters limit each user to their own stores. Questions are screened for personal data and prompt injection, and out-of-scope questions are refused.
- **Evaluation:** a golden set of business questions with expected results, scored by execution accuracy (result sets compared, not SQL text), plus clarification and refusal cases. It runs as a regression gate on every prompt or model change.
- **Prompts and tracing:** bilingual Vietnamese and English prompt templates, versioned in Git. Every run is traced in Arize Phoenix with its prompt version and model.
- **Model swap:** every node calls models through one OpenAI-compatible API, with the model name set in config per node. A new model replaces the old one only after it passes the same golden set.

## Technologies Used

- **Data platform:** Databricks, Unity Catalog, Delta Lake, Apache Spark, Auto Loader, Lakeflow Jobs, metric views, AI/BI dashboards, Genie
- **AI:** LangGraph, LangChain, OpenAI-compatible model APIs (Moonshot Kimi, GPT), sqlglot
- **Observability and evaluation:** Arize Phoenix
- **Development:** Python, SQL, Git
