# LLM agents

Fraud analysts ask an agent about decline codes, risk decisions and payment behaviour; it answers from the knowledge base and cites the passages it used. Agents are read-only: they cannot change risk decisions, retry payments, issue refunds or promote models, and they never sit in the payment decision path.

**Status:** the analyst and merchant entry agents and the decline reviewer are defined in the chart; the `coordinator` they replace ran on dev with the `evidence-agent` and `risk-agent` sub-agents, the A2A route and request screening. The dev captures below, which name the coordinator, are historical and do not establish production readiness.

- Chart: [`infra/charts/gateway-llm`](../../infra/charts/gateway-llm): [`agents.yaml`](../../infra/charts/gateway-llm/templates/agents.yaml) (model config, MCP servers, templates, the entry agent, worker pool and its autoscaler), [`a2a.yaml`](../../infra/charts/gateway-llm/templates/a2a.yaml) (the A2A route), [`catalog.yaml`](../../infra/charts/gateway-llm/templates/catalog.yaml) and [`files/catalog.py`](../../infra/charts/gateway-llm/files/catalog.py) (registry, prompt seeds), prompt seeds in [`files/prompts/`](../../infra/charts/gateway-llm/files/prompts).
- Runtime: kagent 1.0.1 with Agent Substrate 1.0.1, installed by the platform; the agent runtime image is [`src/llm/agent_runtime`](../../src/llm/agent_runtime).

## Who does what

| Component | Owns |
|---|---|
| kagent | Defining agents: model config, templates, tools, sub-agents, UI chat, the public A2A endpoint |
| Agent Substrate | Running them: one gVisor actor per conversation, suspended to a snapshot when idle and resumed on any worker; the egress gateway that injects credentials |
| Agent runtime (ours) | kagent's Go ADK runtime plus a Langfuse plugin (each model call's system prompt and A/B variant from Langfuse, linked to the trace) and a policy plugin (tool allow-list, bound arguments, identifier provenance, call limits, review contracts) |
| agentgateway | Every A2A, model and tool call: per-client keys, request/token limits, action/jailbreak screening and PII masking |
| `rag-api` | `search_knowledge` and `get_knowledge_chunk`, discovered through MCP `tools/list` |
| `risk-serving` | `get_risk_features` and `score_payment_risk`, reading Feast and calling Triton |
| `payments` | `get_payment_status` and `get_attempt_risk_inputs` for analysts; a merchant endpoint with `get_payment_status` for the one configured integration |
| [Langfuse](langfuse.md) | Prompt management and agent traces |
| agentregistry | The catalog of agents and MCP servers |

```mermaid
flowchart LR
  client[Analyst, UI or API client] -->|A2A, client key| gw[agentgateway]
  gw -->|/a2a/analyst-assistant, signed token| ctrl[kagent controller]
  ctrl --> actor
  subgraph actor[Substrate actor: one conversation]
    coord[analyst-assistant] -->|transfer| ev[evidence_agent]
    coord -->|transfer| risk[risk_agent]
  end
  actor -->|/v1, injected key| gw
  actor -->|/mcp/knowledge, injected key| gw
  actor -->|/mcp/risk, injected key| gw
  gw --> risktool[risk-serving]
  risktool --> feast[Feast online features]
  risktool --> triton[payment-risk Triton]
  gw -->|screen, /v1/systemone| d3[d3-edge on vLLM]
  gw --> vllm[qwen35-4b on vLLM]
  gw --> rag[rag-api]
  actor -->|prompts and traces, injected key| lf[Langfuse]
```

## Global model config

One kagent `ModelConfig`, `default-model-config`, used by every agent: provider OpenAI, model `qwen35-4b` with the model card's non-thinking sampling, the agents' gateway key, and the gateway's `/v1` route as base URL. Changing the model, the gateway or the key for all agents is one edit. Its sampling settings are the ones every agent uses; kagent's Go runtime takes them only from here.

[`agents.yaml`](../../infra/charts/gateway-llm/templates/agents.yaml) generates this shared base URL and binds the ModelConfig to every template. Dev calls through this gateway returned chat completions and 1024-dimensional embeddings; direct model access from an unapproved pod was reset. The model-version runs match the gateway's chat counts to Langfuse's model calls per window ([Langfuse](langfuse.md#model-versions)).

## Agents

| Agent | Deployed as | Tools | Role |
|---|---|---|---|
| `analyst-assistant` 0.1.0 | kagent `Agent` behind `/a2a/analyst-assistant` | sub-agents `evidence_agent`, `risk_agent` | Entry agent for analysts: hands each question to the specialist that owns it |
| `merchant-assistant` 0.1.0 | kagent `Agent` behind `/a2a/merchant-assistant` | sub-agent `merchant_evidence_agent`, `payments-merchant` MCP server, remote skill `review_decline` | Entry agent for merchants: reads payment status and asks the decline reviewer for a merchant-safe verdict |
| `decline-reviewer` 0.1.0 | kagent `Agent` behind `/a2a/decline-reviewer` | `payments`, `risk` and `knowledge` MCP servers | Re-reads a declined payment and returns only `payment_id`, `reason_code`, `merchant_wording`, `review_outcome` and `retry_advice` |
| `evidence-agent` 0.3.0 | `AgentTemplate`, compiled into the analyst assistant | `knowledge` MCP server | Explains declines, policy and payment behaviour from the knowledge base, citing chunk ids |
| `merchant-evidence-agent` 0.1.0 | `AgentTemplate`, compiled into the merchant assistant | `knowledge-merchant` MCP server | The same from merchant and shared passages only |
| `risk-agent` 0.4.0 | `AgentTemplate`, compiled into the analyst assistant | `payments`, `risk` and `knowledge` MCP servers | Reads recorded attempt inputs and online features, re-scores them with the served fraud model and cites the policy behind a decision; drivers are not attributions |

The specialists are kagent Shared sub-agents: `subAgent` bindings compile their templates into the entry agent's runtime, and the entry agent transfers the conversation to one of them, which answers the user. A conversation is one actor and one trace, with no second network hop. Callers reach agents only through the gateway's `/a2a/<agent>` routes.

Each entry agent's runtime enforces a policy rendered from its chart values (`AGENT_POLICY`): the tools, transfers and remote skills it may use, arguments fixed by deployment (the reviewer's `integration_id` is `merchant.integrationId`, hidden from the model), identifiers that must come from the conversation, call limits per run, and, for the reviewer, an input and an output contract that publish only the validated review. The merchant never sees a score: the payments and knowledge tools it reaches are fixed to its integration and audience by their endpoints (`/merchant/mcp`), not by an argument or header.

### Evidence agent

The `evidence-agent` template references the `knowledge` server without a tool list, so it gets every tool the server lists; kagent discovers them:

![kagent MCP servers: gateway-agents/knowledge with get_knowledge_chunk and search_knowledge](images/agents-mcp-tools.png)

A chat in the kagent UI on dev (2026-10-31): the coordinator transfers to `evidence_agent`, which calls `search_knowledge` through the gateway,

![kagent chat: transfer_to_agent evidence_agent, then search_knowledge with its query](images/agents-chat-tool-call.png)

and answers from the passage it found, citing its chunk id:

![The answer: HIGH_AMOUNT and NEW_ACCOUNT_GEO_MISMATCH, citing risk-policy#rules](images/agents-chat-citations.png)

The kagent UI is published by the platform behind its Dex login:

![The kagent UI redirects to the platform's Dex login](images/agents-ui-dex-login.png)

### Risk agent

`risk-agent` re-scores a payment with the served fraud model through the `risk` MCP server at `/mcp/risk`. Both environments render the same tools and prompt; the evidence below is from dev. The tool takes a `request` object (`integration_id`, `customer_id`, `payment_method_fingerprint`, `amount_minor`, both account-creation timestamps, `shipping_country`, `ip_country`, `item_count`, `has_device`) and sets the scoring time itself, so the result is a what-if re-score, not a stored decision.

- `get_risk_features` returns the three `payment_risk_v2` views (`customer`, `payment_method`, `request_features`), each with a status (`available`, `missing`, `future`, `expired`, `error`, `timeout`) and values only when `available`.
- `score_payment_risk` returns the probability, model version, decline threshold, `at_or_above_decline_threshold`, the view statuses and the drivers. Unavailable views contribute NaN to Triton, and an upstream error returns no score.
- Drivers rank feature gain times distance from the training reference distribution. They are not per-prediction attributions, and a reference from another model version yields none.
- Results carry at most four decimals, because the gateway masks any run of 13 or more digits as a card number.

At 02:12 UTC on 2026-11-05 a dev chat sent the coordinator an analyst question with a customer and fingerprint. It transferred to `risk_agent`, which called both tools with the fingerprint unchanged:

![kagent chat: transfer_to_agent risk_agent, then get_risk_features with the analyst's identifiers](images/risk-chat-transfer.png)

The result is model v5, a score of 0.0006 against the decline threshold 0.8597, `at_or_above_decline_threshold` false, and five drivers led by `customer_snapshot_attempt_count_1h` (34.57% of the ranking) and `amount_minor` (31.92%). The v4 reference had recorded no feature gains because the trainer did not name its features; a dev retrain after the fix registered v5 with gains for 48 of its 50 features.

![The score_payment_risk result: model v5, score, decline threshold, at_or_above_decline_threshold false and the drivers](images/risk-chat-tool-result.png)

![The answer: probability 0.0006, model version 5, decline threshold 0.8597, drivers and the caveat that they are not per-prediction explanations](images/risk-chat-answer.png)

The [Langfuse trace evidence](langfuse.md#traces) records both tools between model calls; the [runtime note](custom-go-adk-runtime.md#evidence-and-limits) shows the retry’s transfer and prompt-version linkage.

Its releases are on [MCP releases](mcp-releases.md) and its scaling on [Scaling](scaling.md). A gateway call listed both tools and scored a dev customer with all five views `available` (748 ms cold, 256 ms warm); authentication results are in the [gateway checks](gateway-and-jev-policy.md#checks-on-dev).

A retry on 2026-11-05 at 06:04 UTC returned score 0.0006 from model v5 against threshold 0.8597, with both stream views correctly marked `expired`. In the same conversation, a later policy question transferred to `evidence_agent`, which retrieved `decline-codes#new-account-geo-mismatch` and `risk-decision#requirements-requirement-rules-baseline-policy` and cited them:

![Retry: risk agent reports the model score and threshold](images/risk-retry-score.png)

![Same conversation: evidence agent retrieves and cites the baseline policy](images/risk-retry-evidence.png)

Pending: answer quality still needs evaluation; the risk answer rendered 347677 minor units as dollars, described expired stream values as uncaptured and explained the policy before retrieving evidence. The first explicit transfer follow-up was rejected by the gateway's request-screening webhook with HTTP 403; a plain policy question succeeded.

Since 0.3.0 the risk agent also has the `knowledge` server, so one answer can carry a score and the policy behind it. At 18:40 UTC on 2026-11-11 a dev chat in the kagent UI sent the coordinator a payment with its identifiers. It transferred to `risk_agent`, which called `get_risk_features` and then the knowledge tools:

![kagent chat: transfer_to_agent risk_agent, then get_risk_features with the payment's identifiers](images/risk-knowledge-chat-transfer.png)

The answer lists the feature values, flags the IP and shipping country mismatch, and cites `fraud-patterns#high-value-fraud` from `get_knowledge_chunk`. It did not call `score_payment_risk`, because dev had no served model that day:

![The answer: feature table, key observations and the cited high-value fraud chunk](images/risk-knowledge-chat-answer.png)

On 2026-11-13 dev served `payment-risk` v1, trained on 2026-08-06..2026-10-29 with test PR-AUC 0.8851. A chat sent the coordinator a customer, a fingerprint and an amount of 30082 minor units. It transferred to `risk_agent`, which called `score_payment_risk` and `search_knowledge`:

![kagent chat: transfer_to_agent risk_agent, then score_payment_risk with the analyst's identifiers](images/risk-score-chat-transfer.png)

The answer reports a score of 0.0658 from model version 1 against the decline threshold 0.7737, lists the drivers, led by the 1-hour and 5-minute stream attempt counts as missing values, with the caveat that they are not attributions, and cites `decline-codes#high-amount`:

![The answer: score 0.0658, threshold 0.7737, drivers and the cited high-amount decline chunk](images/risk-score-chat-answer.png)

## Runtime

Every agent runs the project's [custom Go ADK runtime (novel)](custom-go-adk-runtime.md): kagent's pinned Go entrypoint with a Langfuse prompt plugin and prompt-version trace linkage. That note covers prompt selection, credential delivery, evidence and limits.

## Sandbox, warm start and autoscaling

Agents run on Agent Substrate in the tenant namespace `gateway-agents` (Pod Security `privileged`, outside the mesh, created by the platform):

![kagent agents: gateway-agents/coordinator, Ready, with its template and harness](images/agents-kagent-list.png)

- **Isolation.** Each conversation is its own gVisor actor. Its only way out is Substrate's egress gateway, which carries every connection and injects the credentials.
- **Warm start.** Each agent revision has a golden snapshot. A new conversation is restored from it in about 1 s and its runtime is ready 2 to 7 s later (fresh process start; 4.6 s on average over six cold conversations). Substrate's router waits up to 30 s for a waking conversation, so the first message is accepted: 6 of 6 cold conversations on 2026-10-31. An idle conversation is snapshotted and suspended, taking no worker, and resumes on any worker with its context.
- **Reservation.** kagent books 250m CPU and 256Mi per actor (platform `runtimeDefaults`), plus Substrate's overhead, against a worker's 2Gi limit, so a worker holds several conversations.
- **Autoscaling.** KEDA scales the WorkerPool from 2 to 6 workers; the metric, target and a run are in [Scaling](scaling.md#agent-worker-pool).

## Registry

The release catalog job publishes the MCP servers and every agent from the chart values to agentregistry. Each entry agent's entry names its sub-agents and lists the MCP servers they use; the sub-agents are published too, marked as running inside their entry agent. Prompts are in Langfuse and tools come from the servers.

The two MCP servers, risk scoring and the knowledge base, both at 0.1.0:

![agentregistry: the risk and knowledge MCP servers, 0.1.0](images/agents-registry-servers.png)

The three agents at their current versions, coordinator 0.2.0, evidence agent 0.3.0 and risk agent 0.3.0:

![agentregistry: coordinator 0.2.0, evidenceagent 0.3.0 and riskagent 0.3.0](images/agents-registry-agents.png)

The risk agent's entry lists the `risk` and `knowledge` servers it uses:

![agentregistry: riskagent 0.3.0 with the risk and knowledge MCP servers](images/agents-registry-riskagent.png)

## Known limits

- A new agent session restores from a Substrate snapshot with a 10-second limit. On a dev worker node under heavy load the restore exceeds it and the first message is refused; a new chat usually lands on another node.
- The chat model sometimes answers an evidence question without calling the knowledge tools; the answer then has no citation. A question that asks for the passages makes it search.
- In one of 16 conversations sent four at a time, the first message was refused ("retry after the session becomes available"), and one UI chat lost its stream after the tool result. A retry answered both.
