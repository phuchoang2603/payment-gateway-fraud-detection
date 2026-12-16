## Context

The platform gateway (`llm-gateway`) authenticates every call with a Kubernetes or Substrate actor JWT and forwards A2A calls to the kagent controller as one machine principal. Entry agents run as Substrate actors; the gateway cannot tell one agent's actor from another's, and the listeners belong to the platform. The agent identity and the merchant integration therefore cannot come from the caller.

## Decisions

### D1. Split by audience; one A2A hop where data crosses the boundary
`analyst-assistant` and `merchant-assistant` keep their specialists as kagent Shared sub-agents. Only `review_decline` crosses a boundary: the merchant side needs a result computed from data it must not see, so it calls `decline-reviewer` over A2A through the gateway.

### D2. The integration is deployment configuration
- The payments service serves `/merchant/mcp`, whose only tool reads one integration fixed by `PAYMENTS_MCP_MERCHANT_INTEGRATION_ID`. No header or argument can name another integration.
- `decline-reviewer` calls the analyst endpoint; its policy overwrites every `integration_id` argument with `merchant.integrationId` and hides the argument from the model.
- Analysts name the integration themselves, and their identifiers must appear in the conversation.

### D3. Audience is the endpoint
`rag-api` serves the full knowledge base at `/mcp` and merchant and shared chunks at `/merchant/mcp`. The gateway route a client uses decides the audience; there is no audience argument or header.

### D4. Policy per runtime
Each Harness carries `AGENT_POLICY`, a JSON document rendered from the agent's values. The runtime enforces it in ADK callbacks: `BeforeModel` offers only allowed tools without bound arguments, `BeforeTool` checks the allow-list, transfers, bound arguments, provenance and limits, and an executor wrapper applies the review input and output contracts so only the validated result is published. Denials are span events and a counter.

### D5. Remote skill through the gateway
The runtime configures kagent's native remote A2A tool from the policy. The call goes to the gateway's `/a2a/decline-reviewer` route with the actor's JWT injected at egress.

## Risks

- The platform screen (Jev) scores the reviewer's bare review request as a jailbreak at about 0.88 and may refuse the reviewer's model calls. If it does, the platform route needs an exemption or the request needs a natural-language frame.
- Any client the platform allows on the tenant listener can call `/a2a/decline-reviewer`. Its output contract keeps the reply merchant-safe and its integration is fixed, so the exposure equals what the merchant assistant already returns.
