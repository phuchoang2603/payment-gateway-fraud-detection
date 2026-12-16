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
