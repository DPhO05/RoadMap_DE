# AI Text-to-SQL Agent: Interview Answers

These are high-level answers to common questions about AI agents that answer business questions from governed data. Each answer works like a small problem-solving exercise, so it fits any platform: Microsoft Fabric, Databricks or a custom stack.

Every answer follows the same shape:

- **What they want to know:** the real question behind the words.
- **Say this first:** two or three sentences that answer it directly.
- **Cover these aspects:** the points that show the full picture.
- **Trap:** the mistake that loses the interviewer's trust.

The same seven aspects come back in most answers: business goal, data and meaning, model, control flow, security, evaluation, and operations and cost.

## 1. Introduction and ownership

### 1.1 "Please introduce yourself."

**What they want to know:** whether your experience matches this role, in about 90 seconds.

**Say this first:** "I am a data and AI engineer. I focus on two things: data pipelines that are safe to rerun, and AI agents that answer from approved business metrics instead of free SQL."

**Cover these aspects:**

- **Now:** your role and the problems you like to solve, in one sentence.
- **Proof:** one or two projects, one sentence each. Say clearly which parts were built and which were designed.
- **How you work:** for example, you measure before you claim, and you put governance in the data layer, not in the prompt.
- **Why this role:** connect your work to their stack and their problem.

**Trap:** reading your CV line by line. Pick the two points that match their job.

### 1.2 "Which part did you personally design and implement?"

**What they want to know:** what you owned, and whether you are honest about it.

**Say this first:** "I will go layer by layer and say for each one whether I designed it, built it, or measured it in a run."

**Cover these aspects:**

- **Map the system:** ingestion, transformation, semantic layer, agent, guardrails, evaluation and deployment.
- **Status per layer:** designed, built, run, or measured. Never mix these words.
- **Two or three decisions you owned:** for each one, the problem, the options, your choice and the result.
- **Example decision:** "The agent may only use metrics from an approved catalog, so it cannot invent a definition of revenue."
- **What others did:** name the parts other people owned, or what is not built yet.

**Trap:** saying "we built" when you mean "I designed". Interviewers ask one follow-up question to check this.

## 2. Model and semantic layer

### 2.1 "Which model did you use, and how did you connect it to the semantic model?"

**What they want to know:** whether you pick models with evidence, and how you stop the model from guessing business meaning.

**Say this first:** "I do not pick one model for the whole agent. Each step gets the cheapest model that passes our test set. The semantic model is the contract: the agent can only use the metrics and dimensions defined there."

**Cover these aspects:**

- **Model per task:** a small, fast model for routing and the final wording. A stronger model for planning and query generation. No model at all for validation and number formatting.
- **Selection criteria:** score on our test set, latency, cost per answer, tool-calling and structured-output support, context size, language support, and where the data is processed.
- **Access:** every step calls models through one gateway. The model name sits in configuration, not in code.
- **Semantic integration:** the agent receives compact metadata: metric names, definitions, synonyms, dimensions and valid filters. It does not receive the whole database schema.
- **Query path:** map the user's words to approved metrics, build the query against the semantic layer or fill a parameterised template, validate it, then run it.
- **One definition:** dashboards and the agent read the same metric definitions. A daily check compares the semantic model's numbers with the agent's query templates.
- **Managed options:** the Fabric data agent and Databricks Genie also read a semantic layer. They are fast to set up, but the Fabric data agent's model cannot be changed.

**Trap:** naming a model brand as the answer. The interviewer wants the selection method.

### 2.2 "Which metadata and metrics do you use? Are the metrics approved by business owners?"

**What they want to know:** whether you govern meaning, not only data.

**Say this first:** "Yes. Each metric has a business owner, a definition, a formula, a grain and an approval status. The agent only answers with approved metrics."

**Cover these aspects:**

- **Technical metadata:** tables, columns, types, keys, relationships and data freshness.
- **Business metadata:** definitions, synonyms, units, grain, allowed dimensions and default filters.
- **Governance metadata:** owner, approval status, version, lineage and sensitivity labels.
- **Usage metadata:** example questions and verified queries that show the agent good answers.
- **Not approved yet:** the agent says the metric is not available and points the user to an analyst. It does not guess.
- **Change process:** a new metric version goes through owner sign-off and the full test set before the agent uses it.

**Trap:** describing metadata only as table and column names. The business layer is what makes answers correct.

## 3. Workflow, nodes and model choice

### 3.1 "How did you use a custom LangGraph text-to-SQL workflow? Which tools? How did you handle ambiguity and validate the SQL?"

**What they want to know:** whether the flow is controlled, and how you catch wrong queries before users see them.

**Say this first:** "The graph has fixed steps: route, clarify, plan, generate, validate, run and answer. Code decides the path. The model only does the language work, and every query passes several checks before it runs."

**Cover these aspects:**

- **Tools:** metadata lookup, metric catalog search, a read-only query runner, a SQL parser for validation, and a clarification step that pauses the graph.
- **Detecting ambiguity:** a term fits more than one metric, the time period is missing, an entity is unknown, or two filters conflict.
- **Handling ambiguity:** ask the user with concrete options instead of guessing. The graph saves its state, waits, and continues from the same point.
- **Learning from it:** log ambiguous questions and add the missing synonyms or examples.
- **Validation layer 1, syntax:** parse the SQL.
- **Validation layer 2, policy:** only SELECT, only approved objects, required filters present, a row limit and a timeout.
- **Validation layer 3, meaning:** the metrics, grain and joins match the plan.
- **Validation layer 4, dry run:** run EXPLAIN before the real query.
- **Validation layer 5, result:** check for empty, very large or out-of-range results.
- **On failure:** retry generation once with the error, then ask a clarifying question.
- **Numbers:** code copies numbers from the result into the answer. The model never types a number itself.

**Trap:** saying the model "checks its own SQL". Validation must be code.

### 3.2 "How did you design the nodes? How many are there, and which model runs each one?"

**What they want to know:** your design principle, not a number.

**Say this first:** "One node has one responsibility with a typed input and output. The number of nodes follows the responsibilities, usually five to seven. A node uses an LLM only when it needs language understanding."

**Cover these aspects:**

- **Typical nodes:** router, clarify, planner, query generator, validator, runner and answer writer.
- **Nodes without a model:** the validator and the runner are plain code.
- **Model per node:** routing and answer writing use a small model. Planning and query generation use the strongest model that passes the test set at an acceptable cost.
- **Per-node evaluation:** each node has its own test cases, so a weak node is visible and can be swapped alone.
- **Guard on the loop:** a step limit and a retry limit, so the agent cannot loop forever.

**Trap:** adding nodes to look advanced. Each extra LLM call adds latency, cost and a new failure point.

### 3.3 "Why did you choose those models, when newer ones exist? Was it your decision or your manager's?"

**What they want to know:** how you make technical decisions under real constraints.

**Say this first:** "Model choice is a decision with constraints, not only quality. We compared candidates on our own test set, then checked cost, latency and what security and procurement had approved."

**Cover these aspects:**

- **Quality:** the score on the team's own questions, not public benchmarks.
- **Constraints:** an approved vendor contract, data residency, availability on the client's cloud, language support and rate limits.
- **Process:** shortlist, evaluate, decide with the stakeholders, write down why, and review again on a fixed schedule.
- **Ownership:** say plainly who made the final call and what evidence you gave them.
- **Not permanent:** the design lets the team swap the model later without a redesign.

**Trap:** blaming a manager, or claiming the newest model is always better. Newer models can change behaviour and cost.

## 4. Guardrails and sensitive data

### 4.1 "How do you design guardrails so the AI cannot read customer or sensitive data?"

**What they want to know:** whether security is built into the data and identity layers, or only written in a prompt.

**Say this first:** "I design it so the agent cannot reach sensitive data at all, instead of asking it not to look. The protection sits in the data layer and in identity. Prompt rules are only the last layer."

**Cover these aspects:**

- **Data minimisation:** the layer the agent reads has no personal columns. Column masks and row-level security cover anything that remains.
- **Identity:** queries run under the asking user's identity, so row-level security applies per user.
- **Identity trap:** a shared service account sees what the account can see, not what the user can see. Use one only with a tightly scoped role.
- **Tools:** read-only access, an allow-list of objects, row limits and timeouts.
- **Input checks:** detect personal data and prompt injection in questions. Treat tool results as data, never as instructions.
- **Output checks:** redact sensitive values, verify numbers and citations, and refuse questions outside the agent's scope.
- **Vendor and model:** where the data is processed, how long it is kept, and whether it is used for training.
- **Audit:** log the question, the generated query, the identity and the decision.
- **Testing:** the test set includes injection and data-leak cases that must be refused.

**Trap:** "The system prompt tells the model not to show personal data." That is not a control.

## 5. Evaluation, model change and determinism

### 5.1 "You report high accuracy. How did you evaluate it? Would you redesign with the latest models?"

**What they want to know:** whether your accuracy number is real, and how you would improve it.

**Say this first:** "Accuracy means the query returns the same result as an answer the business has approved. We measure it on a fixed test set after every change. A new model goes through the same test. It does not trigger a redesign."

**Cover these aspects:**

- **Definition:** execution accuracy, meaning the result sets match. Two different SQL texts can both be correct.
- **Test set:** real user questions with owner-approved answers, grouped by difficulty and topic.
- **Behaviour cases:** questions where the right action is to ask for clarification, and questions the agent must refuse.
- **Report by group:** one overall number can hide a weak area. Report each group, the sample size, latency, cost and the clarification rate.
- **In production:** user feedback, sampled human review and tracing of every run.
- **Improvement:** better metadata, synonyms, verified examples and prompts. This is evaluation and tuning, not model training.
- **Latest model:** run it through the same test set, node by node, and adopt it only where it wins.

**Trap:** quoting a number you cannot explain or have not measured yourself.

### 5.2 "New models come out every six months. How do you design so you only swap the model, without redesigning everything?"

**What they want to know:** whether the architecture treats the model as a replaceable part.

**Say this first:** "The model is a configuration value, not part of the design. Each swap is a qualification run: adapt the prompt, pass the test set, roll out in stages, and keep a rollback."

**Cover these aspects:**

- **Gateway:** every node calls models through one interface. Workflow, tools, guardrails and the semantic layer do not know which model runs.
- **Configuration per role:** model ID, parameters and prompt version for each node. Pin exact model versions.
- **Prompt variants:** keep one prompt version per model where needed. Prompts written for an older model can lower a newer model's quality.
- **Contract checks:** tool-call format, structured output, token counts and supported parameters. Even an upgrade from the same vendor can change parameters or defaults.
- **Test-set gate:** the candidate must match or beat the current model on accuracy, cost and latency.
- **Rollout:** shadow traffic first, then a small share of users, with the old model kept as a fallback. Rollback is a configuration change.
- **When to swap:** vendor retirement dates, a measured quality gain or a cost reduction. Not the calendar alone.
- **Managed agents:** with the Fabric data agent you cannot change its model. You can swap your own orchestration layer, and you rerun the test set whenever the vendor upgrades.

**Trap:** promising that a new model is "just a config change" with no testing.

### 5.3 "For deterministic output, would you still use LangGraph, or would you recommend new tools?"

**What they want to know:** whether you know where determinism really comes from.

**Say this first:** "Yes, I would keep LangGraph for the fixed workflow. Determinism does not come from the framework. It comes from limiting what the model decides and moving the rest into code and approved queries."

**Cover these aspects:**

- **Fewer model decisions:** approved metrics and parameterised query templates for frequent questions.
- **Fixed formats:** structured outputs with a schema at every model step.
- **Numbers from code:** results come from the query and are formatted by code.
- **Repeatable answers:** cache answers by question and data version, so the same question on the same data gives the same answer.
- **Model settings:** use a low temperature where the model supports it. It reduces variation but does not guarantee it, and some newer models do not accept the parameter.
- **What LangGraph adds:** an explicit graph, pauses for user input, saved state, retries and step limits. It controls the flow, not the model's wording.
- **New tools:** the Fabric data agent, Databricks Genie and Snowflake Cortex Analyst give fast, governed question answering. None of them promises deterministic output, and their models are fixed or chosen by the vendor.
- **Combining them:** when the data lives in Fabric, the data agent can be one tool inside the graph through its MCP endpoint. The fixed steps stay in code.
- **Proof:** a regression test set catches changes, including changes caused by vendor model upgrades.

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
