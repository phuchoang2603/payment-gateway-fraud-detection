## MODIFIED Requirements

### Requirement: Agent runtime
Every agent SHALL run one app-built runtime image: kagent's Go ADK entrypoint at the pinned kagent release, with the Langfuse plugin and the policy plugin (see `agent-policy`) added and no other change to kagent's behaviour. Before each model call the Langfuse plugin SHALL read the calling agent's prompt from Langfuse, choose the conversation's A/B variant, put the prompt first in the system instruction, and link the model call's span to the prompt version. The runtime SHALL call remote agent skills through kagent's native remote A2A tool, configured from the policy. The image SHALL be pinned by digest in the Harness.

#### Scenario: Sub-agent model call
- **WHEN** a sub-agent compiled into an entry agent's runtime calls the model
- **THEN** its system prompt is its own Langfuse prompt, not the entry agent's

#### Scenario: Langfuse briefly unreachable
- **WHEN** Langfuse cannot be reached and the runtime has fetched the prompt before
- **THEN** the model call uses the last version fetched

#### Scenario: Remote skill call
- **WHEN** `merchant-assistant` calls its `review_decline` skill
- **THEN** the request goes to `decline-reviewer` through the gateway's A2A route with the actor's JWT injected at egress

## ADDED Requirements

### Requirement: Analyst entry agent
`analyst-assistant` SHALL be an entry agent behind its own gateway A2A route, with `evidence-agent` and `risk-agent` as Shared sub-agents. It SHALL transfer each analyst question to the matching specialist and refuse requests to act. Sub-agents SHALL NOT be deployed as agents of their own.

#### Scenario: Analyst risk question
- **WHEN** an analyst asks `analyst-assistant` for the risk of a payment with its identifiers
- **THEN** it transfers to `risk_agent`, which answers in the same trace

### Requirement: Merchant entry agent
`merchant-assistant` SHALL be an entry agent behind its own gateway A2A route, with `merchant-evidence-agent` as a Shared sub-agent and `get_payment_status` as its own tool. It SHALL call the `review_decline` skill when a merchant asks why a payment was declined, answer only from the review's fields, and refuse requests to act.

#### Scenario: Merchant asks about a decline
- **WHEN** a merchant asks `merchant-assistant` why one of its payments was declined
- **THEN** it reads the payment, calls `review_decline` and answers with the reason, the merchant wording and the retry advice, without any score, feature or driver

#### Scenario: Payment of another integration
- **WHEN** a merchant names a payment that belongs to another integration
- **THEN** `get_payment_status` reports it as not found and no review is requested

### Requirement: Decline reviewer
`decline-reviewer` SHALL be an entry agent behind its own gateway A2A route. It SHALL read the payment and the declined attempt's risk inputs for the configured merchant integration, re-score a risk decline, look up the reason's merchant-facing wording and return only `{payment_id, reason_code, merchant_wording, review_outcome, retry_advice}`. `review_outcome` SHALL be `needs_analyst_review` when a risk decline now re-scores below the decline threshold, and `consistent_with_policy` otherwise.

#### Scenario: Review of a risk decline
- **WHEN** `decline-reviewer` receives a payment id of a risk-declined payment
- **THEN** it answers with exactly those five fields and no score

## REMOVED Requirements

### Requirement: Coordinator entry agent with sub-agents
**Reason**: Replaced by the analyst and merchant entry agents.
**Migration**: Clients call `/a2a/analyst-assistant` instead of `/a2a/coordinator`; the `coordinator` Agent, its Langfuse prompt and its catalog entry are deleted.
