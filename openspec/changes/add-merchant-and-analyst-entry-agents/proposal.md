## Why

The only entry agent, `coordinator`, serves analysts. Merchants need their own assistant, and they must never see fraud scores, features or drivers, which would teach them to evade the model. Rules such as "never invent a customer id" live only in prompts. Splitting the entry agents by audience and enforcing rules in the runtime and at the tools puts the boundaries where the model cannot talk its way past them.

## What Changes

- **BREAKING:** `coordinator` becomes `analyst-assistant` at `/a2a/analyst-assistant`. `/a2a/coordinator`, its Langfuse prompt and its catalog entry are removed.
- **New `merchant-assistant`** at `/a2a/merchant-assistant`:
  - Local sub-agent `merchant-evidence-agent`, reading merchant-audience knowledge only.
  - Tool `get_payment_status` for the merchant integration.
  - Remote A2A skill `review_decline`, which calls `decline-reviewer` through the gateway.
- **New `decline-reviewer`** at `/a2a/decline-reviewer`. It re-reads the payment, re-scores a risk decline and looks up the reason's merchant wording. It returns only `{payment_id, reason_code, merchant_wording, review_outcome, retry_advice}`; the runtime refuses any other reply.
- **Runtime policy** per agent, rendered from chart values: tool and transfer allow-lists, arguments bound to deployment values and hidden from the model, identifiers that must come from the conversation, per-turn call limits and input and output contracts.
- **Payments read tools** over MCP on a port of its own: `get_payment_status` and the analyst-only `get_attempt_risk_inputs`. A second endpoint serves `get_payment_status` for one configured integration.
- **Audience at the knowledge server:** the endpoint `/merchant/mcp` serves merchant and shared chunks only; the model no longer chooses an audience.

## Non-Goals

- Refunds, disputes and every write tool.
- Merchant sign-in. The merchant integration is deployment configuration.
- Per-caller identity at the gateway: the platform gateway signs every A2A call as one machine principal, so a caller cannot choose or change the integration an agent reads.

## Capabilities

### New Capabilities
- `agent-policy`: per-agent runtime policy.

### Modified Capabilities
- `agent-runtime`: policy plugin, native remote A2A skill, analyst and merchant entry agents.
- `agent-gateway`: payments and merchant MCP routes, A2A routes for all three entry agents.
- `payment-processing`: read-only MCP tools.
- `rag-knowledge-pipeline`: audience fixed by the endpoint.

## Impact

- `src/llm/agent_runtime`, `src/llm/rag_serving`, `src/payment-gateway/payments`.
- `infra/charts/gateway-llm`, `infra/charts/payment-gateway`.
- Langfuse prompts `analyst-assistant-system-prompt`, `merchant-assistant-system-prompt`, `merchant-evidence-agent-system-prompt` and `decline-reviewer-system-prompt` replace `coordinator-system-prompt`; the catalog job seeds them.
