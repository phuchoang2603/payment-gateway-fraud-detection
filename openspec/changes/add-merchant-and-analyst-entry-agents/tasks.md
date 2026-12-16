## 1. Payments read tools

- [x] 1.1 Add the `get_attempt_risk_inputs` application query and the MCP transport with the analyst and merchant endpoints.
- [x] 1.2 Give MCP and gRPC shutdown their own deadlines.
- [x] 1.3 Open port 8001 to the llm-gateway agentgateway identity in `infra/charts/payment-gateway`.

## 2. Knowledge audience

- [x] 2.1 Serve the merchant audience at `/merchant/mcp` and remove the model-supplied audience.

## 3. Runtime policy

- [x] 3.1 Add the policy plugin, executor and bound-argument hiding to `src/llm/agent_runtime`.
- [x] 3.2 Configure remote skills from the policy and list offered tools on model spans.

## 4. Chart

- [x] 4.1 Replace `coordinator` with `analyst-assistant`, `merchant-assistant`, `merchant-evidence-agent` and `decline-reviewer` in `infra/charts/gateway-llm`.
- [x] 4.2 Add the payments and merchant MCP servers, routes, policy environment and gateway egress for the review skill.

## 5. Verify on dev

- [ ] 5.1 A merchant `tools/list` on `/mcp/payments-merchant` shows only `get_payment_status`, and `/mcp/knowledge-merchant` refuses an analyst-only chunk.
- [ ] 5.2 A merchant decline question returns the reason, wording and retry advice without a score.
- [ ] 5.3 Record whether the platform screen refuses the reviewer's model calls.
