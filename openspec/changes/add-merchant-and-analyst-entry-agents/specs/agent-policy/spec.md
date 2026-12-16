## Purpose

Enforce each agent's rules in the runtime, where the model cannot skip them: what an agent may call, which identifiers it may use, how much it may do per turn and what it may return.

## ADDED Requirements

### Requirement: Policy per agent runtime
Each entry agent's runtime SHALL load one policy from its Harness environment, rendered from chart values. A runtime without a valid policy SHALL NOT start.

#### Scenario: Missing policy
- **WHEN** an entry agent starts without a valid policy
- **THEN** the runtime exits with an error

### Requirement: Tool allow-list
A policy SHALL list the tools, the sub-agent transfers and the remote skills its runtime may use. The model SHALL be offered only those, and any other call SHALL be refused before it leaves the actor and returned to the model as a tool error that names the rule.

#### Scenario: Merchant agent asks for a risk tool
- **WHEN** the model of `merchant-assistant` calls `score_payment_risk`
- **THEN** the call is refused, nothing reaches the gateway, and the model receives the policy error

### Requirement: Arguments bound to deployment values
A policy MAY bind tool arguments to values from deployment configuration. The runtime SHALL overwrite any value the model supplies and SHALL NOT offer a bound argument in the tool's schema.

#### Scenario: Model names another integration
- **WHEN** `decline-reviewer` calls `get_payment_status` with an `integration_id` other than the configured one
- **THEN** the tool runs with the configured integration

### Requirement: Identifier provenance
A policy SHALL name tool arguments that must come from the user. The runtime SHALL refuse a call whose value appears in neither the conversation's user messages nor a result returned earlier in the conversation.

#### Scenario: Invented payment id
- **WHEN** an agent calls `get_payment_status` with a `payment_id` the user never wrote and no tool returned
- **THEN** the call is refused

### Requirement: Per-turn call limits
A policy SHALL set the most tool calls and remote skill calls per run. Calls over a limit SHALL be refused.

#### Scenario: Looping agent
- **WHEN** an agent exceeds its tool-call limit in one run
- **THEN** further calls are refused

### Requirement: Contracts on a reviewing agent
A policy MAY bind an input contract and an output contract, each a JSON schema, the output with a list of forbidden fields. A request that does not validate SHALL be refused before the agent runs. The run SHALL publish only the final answer, and only if it validates and holds no forbidden field; otherwise the caller SHALL receive a fixed contract error. Tool results, sub-agent text and partial output SHALL NOT reach the caller.

#### Scenario: Score in a review
- **WHEN** `decline-reviewer` produces an answer that contains a score
- **THEN** the caller receives the contract error instead

### Requirement: Denials are traced
Every refusal SHALL be recorded as a span event with the rule and the tool and counted by agent and rule.

#### Scenario: Inspect a refused call
- **WHEN** a policy rule refuses a call
- **THEN** the conversation's trace shows the refusal and the rule
