# AI Text-to-SQL Agent: Interview Answers

These are high-level answers to common questions about AI agents that answer business questions from governed data. Each answer works like a small problem-solving exercise, and each one is backed by the design in [Job Market Data Platform on AWS and Microsoft Fabric](Job_market_fabric/cv.md).

That project is a solo design. The Silver and Gold load rules and the agent's pause and resume were checked locally with fake data. Nothing has run on Fabric or AWS, so the answers say "I designed" unless a check ran.

Every answer follows the same shape:

- **What they want to know:** the real question behind the words.
- **Say this first:** two or three sentences that answer it directly.
- **General approach:** the points that cover the whole problem on any platform.
- **From my project:** where the job market design shows that approach.
- **Trap:** the mistake that loses the interviewer's trust.

## 1. Introduction and ownership

### 1.1 "Please introduce yourself."

**What they want to know:** whether your experience matches this role, in about 90 seconds.

**Say this first:** "I am an AI and data engineer. My latest project is a design for a job market data platform. AWS collects job postings, Microsoft Fabric runs the lakehouse and reporting, and a LangGraph agent answers job seekers from approved metrics."

**General approach:**

- **Now:** your role and the problems you like to solve, in one sentence.
- **Proof:** one or two projects, one sentence each, with a clear line between built and designed.
- **How you work:** you measure before you claim, and you put governance in the data layer, not in the prompt.
- **Why this role:** connect your work to their stack and their problem.

**From my project:**

- **Data side:** Bronze and Silver as Delta tables in a Lakehouse, Gold in a Fabric Warehouse, and a daily Fabric pipeline.
- **Main problem solved:** most sources have no change log, so the design centres on change detection and loads that are safe to rerun.
- **AI side:** analysts use Power BI, and job seekers search jobs, match a CV or ask market questions through the agent.
- **Status:** design stage, with local checks of the load rules and the agent's pauses.

**Trap:** reading the CV line by line. Pick the two points that match their job.

### 1.2 "Which part did you personally design and implement?"

**What they want to know:** what you owned, and whether you are honest about it.

**Say this first:** "It is a solo design project, so I designed every layer. What I actually ran is smaller: the Silver and Gold load rules and the agent's pause and resume, checked locally with fake data. Nothing has run on Fabric or AWS yet."

**General approach:**

- **Map the system:** ingestion, transformation, semantic layer, agent, guardrails, evaluation and deployment.
- **Status per layer:** designed, built, run or measured. Never mix these words.
- **Decisions you owned:** for each one, the problem, the options, your choice and the result.

**From my project, four decisions I can defend:**

- **Change detection:** snapshots and content hashes. A posting closes only after two complete snapshots without it, or a 404. Only complete snapshots count, so a partial crawl cannot close a live job.
- **Gold in a Warehouse:** facts, the posting-to-skill bridge and the load ledger commit in one transaction.
- **No free SQL:** the market agent picks an approved metric, dimensions and filters. Code builds the query from a template.
- **Privacy in saved state:** agent checkpoints keep masked skills, never CV text.

**Trap:** saying "we built" when you mean "I designed". Interviewers ask one follow-up question to check this.

## 2. Model and semantic layer

### 2.1 "Which model did you use, and how did you connect it to the semantic model?"

**What they want to know:** whether you pick models with evidence, and how you stop the model from guessing business meaning.

**Say this first:** "Each step gets the cheapest model that passes the test set. In my design a small Bedrock model routes and grades, and a larger one plans and writes. The link to the semantic model is a shared metric catalog, so Power BI and the agent use the same approved definitions."

**General approach:**

- **Model per task:** small and fast for routing and wording, stronger for planning and query building, none for validation.
- **Selection criteria:** test-set score, latency, cost per answer, tool calling, structured output, context size, language support and data location.
- **Access:** one model interface, with the model name in configuration, not in code.
- **Semantic integration:** give the agent compact metadata (metric names, definitions, dimensions, valid filters), not the whole schema.
- **One definition:** dashboards and the agent read the same metric definitions, and a check catches drift.

**From my project:**

- **Models:** every node calls the Bedrock Converse API, with its model ID in configuration.
- **Semantic model:** Direct Lake on Gold, with a date table and DAX measures such as open postings, salary disclosure rate and demand by skill.
- **Metric catalog:** each metric has a definition, a business owner, an approval status and a matching SQL template.
- **Drift check:** a daily notebook evaluates each DAX measure through semantic link and compares it with its SQL template.
- **Why the agent reads a copy:** the agent queries a read-only copy of Gold in Athena. It keeps answering when the Fabric capacity is paused, and shows the data date.

**Trap:** naming a model brand as the answer. The interviewer wants the selection method.

### 2.2 "Which metadata and metrics do you use? Are the metrics approved by business owners?"

**What they want to know:** whether you govern meaning, not only data.

**Say this first:** "Yes. Every metric in my catalog has a definition, a business owner, an approval status and a matching SQL template. The agent answers only with approved metrics."

**General approach:**

- **Technical metadata:** tables, columns, types, keys, relationships and data freshness.
- **Business metadata:** definitions, synonyms, units, grain, allowed dimensions and default filters.
- **Governance metadata:** owner, approval status, version, lineage and sensitivity labels.
- **Usage metadata:** example questions and verified queries.
- **Not approved yet:** the agent says the metric is not available and does not guess.
- **Change process:** a new metric version needs owner sign-off and a full test-set run.

**From my project:**

- **Catalog fields:** definition, business owner, approval status and SQL template for each metric.
- **Validation:** code checks the agent's choice of metric, dimensions and filters against the catalog before any query runs.
- **Same numbers everywhere:** the daily DAX and SQL comparison means a dashboard and an agent answer cannot drift apart unnoticed.

**Trap:** describing metadata only as table and column names. The business layer is what makes answers correct.

## 3. Workflow, nodes and model choice

### 3.1 "How did you use a custom LangGraph text-to-SQL workflow? Which tools? How did you handle ambiguity and validate the SQL?"

**What they want to know:** whether the flow is controlled, and how you catch wrong queries before users see them.

**Say this first:** "The graph has a router, a clarify step, an orchestrator with a step limit, three specialist agents as tools and a code verifier. For market questions the model never writes SQL. It picks an approved metric, dimensions and filters, and code builds the query from a template."

**General approach:**

- **Tools:** metadata lookup, catalog search, a read-only query runner, a validator and a clarification step that pauses the graph.
- **Detecting ambiguity:** a term fits more than one metric, the period is missing, an entity is unknown, or two filters conflict.
- **Handling ambiguity:** ask with concrete options instead of guessing, save the state, and continue from the same point.
- **Validating free SQL, when it exists:** parse it, allow only SELECT on approved objects, add a row limit and timeout, run EXPLAIN, then check the result.
- **Safer still:** replace free SQL with a structured choice and a parameterised template.
- **Numbers:** code copies numbers from the result. The model never types a number itself.

**From my project:**

- **Pauses:** the graph stops with an interrupt when a term fits more than one metric or the period is missing. It also stops to confirm skills taken from a CV, and before loosening a filter the user set.
- **Saved state:** each pause writes an expiring DynamoDB checkpoint with masked skills.
- **Validation:** code validates the structured choice against the metric catalog, then fills a parameterised SQL template on the read-only Gold copy.
- **Retrieval for job search:** query rewriting, hybrid search merged by reciprocal rank fusion, and at most two corrective retries.
- **Verifier:** checks citations and digits, then falls back to a plain result list.
- **Checked:** the three pauses, resume, expiry and saved state ran in LangGraph on a laptop, with fake data and no model.

**Trap:** saying the model "checks its own SQL". Validation must be code.

### 3.2 "How did you design the nodes? How many are there, and which model runs each one?"

**What they want to know:** your design principle, not a number.

**Say this first:** "One node has one job with a typed input and output. My graph has seven parts: router, clarify, orchestrator, three specialist agents and a verifier. Only the language steps use a model."

**General approach:**

- **Node count follows responsibilities:** usually five to seven. Adding nodes adds latency, cost and failure points.
- **No model where code works:** validation, query running and scoring are plain code.
- **Per-node evaluation:** each node has its own test cases, so a weak node can be swapped alone.
- **Loop guard:** a step limit and a retry limit.

**From my project:**

- **Small model:** routing and grading.
- **Larger model:** planning and writing the answer.
- **Code only:** the verifier, the CV match score and the SQL templates.
- **Specialist agents as tools:** job search, CV match and market questions, called by the orchestrator within a step limit.

**Trap:** adding nodes to look advanced.

### 3.3 "Why did you choose those models, when newer ones exist? Was it your decision or your manager's?"

**What they want to know:** how you make technical decisions under real constraints.

**Say this first:** "Model choice is a decision with constraints, not only quality. In my design the models come from Amazon Bedrock, because the agent runs on AWS beside its data copy. The exact model per node is picked by the test set, not by brand."

**General approach:**

- **Quality:** the score on the team's own questions, not public benchmarks.
- **Constraints:** approved vendor contracts, data location, availability on the client's cloud, language support and rate limits.
- **Process:** shortlist, evaluate, decide with stakeholders, record why, and review on a fixed schedule.
- **Ownership:** say plainly who made the final call and what evidence supported it.

**From my project:**

- **One interface:** the Converse API lets one node change vendor or version without code changes.
- **Managed controls:** Bedrock Guardrails mask personal data on the same platform.
- **Who decided:** it is a solo project, so the choice is mine. In a team, I would bring the test-set results to the people who own the decision.

**Trap:** blaming a manager, or claiming the newest model is always better.

## 4. Guardrails and sensitive data

### 4.1 "How do you design guardrails so the AI cannot read customer or sensitive data?"

**What they want to know:** whether security is built into the data and identity layers, or only written in a prompt.

**Say this first:** "I design it so the agent cannot reach personal data at all, instead of asking it not to look. In my project Gold has no personal columns, OneLake security hides them in Silver, and the agent reads a copy without them."

**General approach:**

- **Data minimisation:** the layer the agent reads has no personal columns. Masks and row-level security cover the rest.
- **Identity:** a shared service account sees what the account can see, not what the user can see. Scope it tightly, or run queries as the user.
- **Tools:** read-only access, an allow-list of objects, row limits and timeouts.
- **Input checks:** detect personal data and prompt injection. Treat tool results as data, never as instructions.
- **Output checks:** redact, verify numbers and citations, and refuse out-of-scope questions.
- **Vendor:** where data is processed, how long it is kept, and whether it trains the model.
- **Audit and tests:** log every question, query and decision, and keep leak and injection cases in the test set.

**From my project:**

- **Data layer:** no personal columns in Gold, and OneLake security on Silver.
- **Agent tools:** read-only, on a copy of Gold that has no personal data.
- **Model layer:** Bedrock Guardrails mask personal data, and tool results are treated as data, not instructions.
- **Saved state:** checkpoints hold masked skills and never the CV text.

**Trap:** "The system prompt tells the model not to show personal data." That is not a control.

## 5. Evaluation, model change and determinism

### 5.1 "You report high accuracy. How did you evaluate it? Would you redesign with the latest models?"

**What they want to know:** whether your accuracy number is real, and how you would improve it.

**Say this first:** "I do not quote an accuracy number, because the agent is designed but not built. I can show how it is measured: a fixed test set gates every prompt or model change, and a new model goes through that gate instead of a redesign."

**General approach:**

- **Definition:** execution accuracy, meaning the result sets match. Two different SQL texts can both be correct.
- **Test set:** real questions with owner-approved answers, grouped by difficulty and topic.
- **Behaviour cases:** questions that should trigger a clarification, and questions the agent must refuse.
- **Report by group:** one overall number hides weak areas. Report each group, sample size, latency, cost and clarification rate.
- **Improvement:** better metadata, examples and prompts. This is evaluation and tuning, not model training.

**From my project:**

- **Job search:** recall at 10, compared against plain keyword search.
- **Market questions:** exact numbers against expected results.
- **Unclear questions:** the agent must pause at the right point.
- **Architecture check:** the multi-agent flow must beat a single agent, or it is not worth its cost.

**Trap:** quoting a number you cannot explain or have not measured yourself.

### 5.2 "New models come out every six months. How do you design so you only swap the model, without redesigning everything?"

**What they want to know:** whether the architecture treats the model as a replaceable part.

**Say this first:** "The model is a configuration value, not part of the design. Each swap is a qualification run: adapt the prompt, pass the test set, roll out in stages, and keep a rollback."

**General approach:**

- **One interface:** workflow, tools, guardrails and the semantic layer do not know which model runs.
- **Configuration per node:** model ID, parameters and prompt version. Pin exact versions.
- **Contract checks:** tool-call format, structured output, token counts and supported parameters can change, even within one vendor.
- **Test-set gate:** the candidate must match or beat the current model on accuracy, cost and latency.
- **Rollout:** shadow traffic, then a small share of users, with the old model as fallback.
- **When to swap:** vendor retirement dates, a measured gain or a lower cost. Not the calendar alone.

**From my project:**

- **Swap point:** every node calls the Bedrock Converse API with its model ID in configuration.
- **Gate:** a new model replaces the old one only after passing the same test set.
- **Managed agents:** the Fabric data agent's model cannot be changed. That was one reason to keep the job seeker agent custom.

**Trap:** promising that a new model is "just a config change" with no testing.

### 5.3 "For deterministic output, would you still use LangGraph, or would you recommend new tools?"

**What they want to know:** whether you know where determinism really comes from.

**Say this first:** "Yes, I keep LangGraph for the fixed workflow. Determinism does not come from the framework. It comes from limiting what the model decides and moving the rest into code and approved queries."

**General approach:**

- **Fewer model decisions:** approved metrics and parameterised templates for frequent questions.
- **Fixed formats:** structured outputs with a schema at every model step.
- **Model settings:** a low temperature reduces variation but does not guarantee it, and some newer models do not accept the parameter.
- **What LangGraph adds:** an explicit graph, pauses for user input, saved state, retries and step limits.
- **New tools:** the Fabric data agent, Databricks Genie and Snowflake Cortex Analyst answer quickly from governed data, but none promises deterministic output.
- **Combining them:** a Fabric data agent can be one tool inside the graph through its MCP endpoint, while the fixed steps stay in code.
- **Proof:** a regression test set catches changes, including vendor model upgrades.

**From my project:**

- **Fixed output schemas** at every model step.
- **Numbers come from SQL results**, and code computes the CV match score.
- **The verifier** checks citations and digits, then falls back to a plain result list.
- **Fabric data agent:** compared and kept as an option for internal analysts.
- **Why the job seeker agent stays custom:** the data agent supports English only, its model cannot be changed, and chat answers stop at 25 rows on its generally available runtime.

**Trap:** claiming any LLM tool is deterministic. Say what you control and how you test it.

## Fabric data agent facts used above

Checked on Microsoft Learn in December 2026. The core feature is generally available; many related features are still in preview.

- The model cannot be changed: "You can't change the LLM that the Fabric data agent uses."
- It supports English only: "The Fabric data agent doesn't currently support non-English languages."
- Queries run as the asking user: "Fabric data agents access underlying data sources by using the requesting user's identity and permissions."
- Chat answers are capped at 25 rows and 25 columns on the generally available runtime.
- Each published data agent can be called as an MCP server.

Sources:

- https://learn.microsoft.com/en-us/fabric/data-science/concept-data-agent
- https://learn.microsoft.com/en-us/fabric/data-science/data-agent-runtime
- https://learn.microsoft.com/en-us/fabric/data-science/data-agent-mcp-server
