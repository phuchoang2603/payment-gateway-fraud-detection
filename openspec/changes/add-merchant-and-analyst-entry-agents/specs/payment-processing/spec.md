## ADDED Requirements

### Requirement: Read-only payment tools for analysts
The payments service SHALL serve read-only MCP tools on a port of its own, separate from its gRPC API. The analyst endpoint SHALL offer `get_payment_status(integration_id, payment_id)` and `get_attempt_risk_inputs(integration_id, payment_id, attempt_id?)`, which rebuilds the risk tools' inputs from the checkout snapshot and the attempt's recorded signals, with the decline source and reason. Each tool SHALL answer only for the integration that owns the payment and change no state.

#### Scenario: Wrong integration
- **WHEN** either tool is called with integration B and integration A's payment id
- **THEN** it reports the payment as not found

#### Scenario: Risk inputs of a declined attempt
- **WHEN** `get_attempt_risk_inputs` is called for a payment whose latest attempt was declined by risk
- **THEN** it returns that attempt's recorded inputs with decline source `risk` and its reason code

### Requirement: Merchant payment status tool
The payments service SHALL serve a merchant MCP endpoint with `get_payment_status(payment_id)` only, for the one integration set in deployment configuration. No header or argument SHALL select another integration.

#### Scenario: Merchant reads its payment
- **WHEN** the merchant endpoint's tool is called with one of the configured integration's payment ids
- **THEN** it returns the payment's status and attempt summaries

#### Scenario: Another integration's payment
- **WHEN** the merchant endpoint is called with another integration's payment id
- **THEN** it reports the payment as not found
