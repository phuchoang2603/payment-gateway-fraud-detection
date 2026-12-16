## ADDED Requirements

### Requirement: Payments and merchant MCP routes
The gateway SHALL route:
- `/mcp/payments` to the payments service's analyst MCP endpoint;
- `/mcp/payments-merchant` to its merchant endpoint, which reads one configured integration;
- `/mcp/knowledge-merchant` to the knowledge API's merchant endpoint.

Mesh authorization SHALL admit only the agentgateway identity to the payments MCP port.

#### Scenario: Merchant lists payment tools
- **WHEN** an agent lists tools on `/mcp/payments-merchant`
- **THEN** it receives only `get_payment_status`, without an `integration_id` argument

#### Scenario: Direct call
- **WHEN** a pod other than the gateway calls the payments MCP port
- **THEN** the mesh refuses the connection

### Requirement: Internal review route
The gateway SHALL expose `decline-reviewer` at `/a2a/decline-reviewer` like the other entry agents. Its replies SHALL be limited by the agent's output contract to merchant-safe fields.

#### Scenario: Review through the gateway
- **WHEN** `merchant-assistant` sends a review request to `/a2a/decline-reviewer`
- **THEN** it receives only the merchant-safe review fields

## MODIFIED Requirements

### Requirement: A2A routes for entry agents
The gateway SHALL be the entry point for A2A calls to agents. Each entry agent SHALL have an A2A route at `/a2a/<agent>`, rewritten to kagent's public A2A endpoint for that agent on the kagent controller through an A2A backend, with the same strict API key and per-client rate limit as the other routes. The backend SHALL sign a short-lived token for each call as the gateway's machine principal, with a platform-provided key, and the kagent controller SHALL admit A2A calls only from the gateway. Sub-agents compiled into an entry agent have no route of their own.

#### Scenario: Agent card through the gateway
- **WHEN** a client with a key fetches `/a2a/<agent>/.well-known/agent-card.json`
- **THEN** the card's URLs name the address the client used, not the kagent controller

#### Scenario: Call without a key
- **WHEN** a client sends an A2A message to `/a2a/<agent>/` without a key
- **THEN** the gateway answers 401 and the agent receives nothing

#### Scenario: Agent called
- **WHEN** a client with a key sends a message to `/a2a/analyst-assistant`
- **THEN** the analyst assistant answers and the call appears on its A2A route in the gateway's request metrics
