## Purpose

Define the versioned wire contracts for payment identities, checkout snapshots, attempt signals, lifecycle events and fraud labels shared by generators, gateway services and data pipelines.

## Requirements

### Requirement: Integration-scoped identity

Every payment record SHALL carry the owning `integration_id`. Merchant and customer references SHALL pair the gateway-issued identifier with the integration's external seller or buyer identifier. Identifier values SHALL be opaque strings. Synthetic sources SHALL use integration identities dedicated to synthetic data that are never shared with a real integration.

#### Scenario: Same external buyer under two integrations

- **WHEN** two integrations submit the same external buyer identifier
- **THEN** their records carry different `integration_id` values and are distinct customers

#### Scenario: Synthetic data isolation

- **WHEN** synthetic and real records exist in the same store
- **THEN** every synthetic record is selectable by its dedicated synthetic integration identity alone

### Requirement: Immutable checkout snapshot

A checkout snapshot SHALL contain the external order reference, total amount, line items with product category, condition, quantity and unit price, merchant and customer account creation times, and shipping country, region, postal code and an address fingerprint. Amounts SHALL be integer minor units with an ISO 4217 currency code. The snapshot SHALL NOT contain buyer names, emails, street lines or raw payment credentials. A snapshot SHALL NOT change after the payment is created.

#### Scenario: Marketplace session maps to a snapshot

- **WHEN** a marketplace session request with order, buyer, merchant, items and shipping address is converted
- **THEN** every snapshot field is derived from it and personal fields are reduced to the address fingerprint

#### Scenario: Line items disagree with total

- **WHEN** the sum of item quantity times unit price differs from the total amount or currencies differ
- **THEN** the snapshot is invalid

### Requirement: Attempt runtime signals

A payment attempt SHALL record its attempt time, payment-method type and fingerprint, and the device fingerprint, IP country, IP network fingerprint and user-agent family observed by the gateway. Signals that the gateway could not observe SHALL be absent rather than empty or zero. Raw IP addresses and card numbers SHALL NOT appear in the contract.

#### Scenario: Unknown IP geography

- **WHEN** the gateway cannot resolve the IP country
- **THEN** the attempt omits the IP country and remains valid

### Requirement: Payment event envelope

Every payment event SHALL carry a unique `event_id`, the `payment_id` aggregate key, a per-payment `aggregate_version` starting at 1 and increasing by exactly 1, `integration_id`, `occurred_at`, `recorded_at`, a payload `schema_version`, `correlation_id`, and exactly one lifecycle payload. Causation SHALL be implied by `aggregate_version` order rather than carried as a field. Delivery or ingestion times SHALL NOT be part of the envelope.

#### Scenario: Repeated delivery

- **WHEN** a consumer receives an event whose `event_id` it already processed
- **THEN** the event is a duplicate delivery and does not represent a new transition

#### Scenario: Version gap

- **WHEN** a payment history skips or repeats an `aggregate_version` under different event identifiers
- **THEN** the history is invalid

### Requirement: Payment lifecycle transitions
A payment SHALL begin with exactly one `PaymentCreated` event and be `OPEN` until `PaymentSucceeded` or `PaymentExpired`, after which no events SHALL follow. While open, at most one attempt SHALL be active, and a new attempt SHALL start only after the previous one is declined. An attempt SHALL progress `AttemptStarted` → `RiskDecisionRecorded`, then either a `RISK` decline or `ProcessorOperationRequested` followed by `PaymentSucceeded`, a `PROCESSOR` decline or `ProcessorOutcomeUnknown`.

#### Scenario: Retry after risk decline

- **WHEN** an attempt is declined by risk and the payment is still open
- **THEN** a new attempt may start under the same payment

#### Scenario: Processor call after risk decline

- **WHEN** `ProcessorOperationRequested` follows a risk decline for the same attempt
- **THEN** the history is invalid

#### Scenario: Expiry during unknown outcome

- **WHEN** a payment would expire while its attempt has an unknown processor outcome
- **THEN** expiry is not a legal transition until that attempt resolves

#### Scenario: Unknown processor outcome
- **WHEN** an attempt's processor outcome is unknown
- **THEN** it resolves only to `PaymentSucceeded` or `AttemptDeclined` with source `PROCESSOR`, and `PaymentExpired` does not occur while the outcome is outstanding

#### Scenario: Assessment error before a decision
- **WHEN** assessment execution fails before a committed risk decision
- **THEN** the error remains operational workflow state, not a risk outcome or a successful assessment event, recovery retains the active attempt identity, and normal expiry stays possible when no processor outcome is outstanding

#### Scenario: Risk decision content
- **WHEN** `RiskDecisionRecorded` is written
- **THEN** it carries outcome, reason codes and the policy, model and feature versions

### Requirement: Delayed fraud labels
A fraud label SHALL reference `integration_id`, `payment_id` and `attempt_id`, state whether the attempt was fraudulent, record `occurred_at` and `label_available_at`, and identify its source. Labels SHALL be defined in `payments.v1` and delivered on their own stream or files. Chargeback labels SHALL reference only attempts that reached `PaymentSucceeded`, simulation-truth labels with their scenario name SHALL come only from synthetic sources, and labels SHALL NOT appear in decision inputs.

#### Scenario: Label not yet available

- **WHEN** a training cutoff precedes a label's `label_available_at`
- **THEN** that label is not available for training at that cutoff

#### Scenario: Chargeback on declined attempt

- **WHEN** a chargeback label references an attempt that was declined
- **THEN** the label is invalid

### Requirement: Contract versioning
Contracts SHALL live under `contracts/<package>/vN/` with one package per owning boundary: `payments/v1` (shared types, risk assessment, lifecycle events, fraud labels and the Edge-to-Payments service), `fraud/v1`, `vault/v1` and `processor/v1`. One message, `payments.v1.RiskAssessment`, SHALL serve both the fraud RPC response and `RiskDecisionRecorded`. Additive changes SHALL keep field numbers and meaning, changed semantics SHALL need a new version, and package dependencies SHALL be acyclic.

#### Scenario: Field added mid-history

- **WHEN** a new optional field is added to a payload
- **THEN** earlier records remain valid with the field absent

#### Scenario: Protobuf matches the data contract

- **WHEN** a generated historical event row is parsed as `payments.v1.PaymentEvent` protobuf JSON
- **THEN** every field maps to a declared field and no `causation_id` or merchant category exists

### Requirement: Representative contract fixtures

The contracts SHALL retain a small representative set of payment histories encoded as protobuf JSON for Go/Python serialization parity. Compact table-driven Go tests using direct domain commands SHALL cover lifecycle transitions and rejection rules, including expiry, terminal fencing, unknown outcomes, version conflicts, active attempts, external-effect guards and retry.

#### Scenario: Contract serialization parity

- **WHEN** the representative histories are parsed and serialized by Go and Python protobuf bindings
- **THEN** their event payloads and fields are preserved

### Requirement: Self-contained attempt scoring context

New-contract AttemptStarted events SHALL contain immutable merchant/customer references, checkout snapshot and attempt signals sufficient to reconstruct the current Fraud request without PaymentCreated. Context SHALL match committed payment state and preserve optional signal absence. Lifecycle facts SHALL remain separate; labels, oracle fields, computed history features and raw credentials SHALL NOT enter this context.

#### Scenario: Attempt consumed without creation event

- **WHEN** a consumer receives a supported AttemptStarted before PaymentCreated
- **THEN** it can obtain all contracted current-attempt scoring inputs from that event without inventing missing customer, merchant or amount fields

#### Scenario: Snapshot consistency

- **WHEN** an attempt begins on an existing payment
- **THEN** its event context and Fraud request use the same immutable checkout values as committed payment state

### Requirement: Coordinated current event shape

The new attempt context SHALL use a fresh protobuf field number and an explicit new payload schema version with matching typed Parquet and data contracts. Existing field meanings SHALL remain unchanged. Current producers and consumers SHALL adopt the shape together. Unsupported shapes SHALL fail visibly; stored events and published datasets SHALL NOT be rewritten or supported through a new legacy adapter.

#### Scenario: Required context absent

- **WHEN** a record declares the new attempt schema but omits its scoring context
- **THEN** contract validation rejects it even if protobuf decoding succeeds

#### Scenario: Historical record retained

- **WHEN** a prior-contract ledger record or published source still exists after rollout
- **THEN** its original bytes and provenance remain unchanged and it is not silently enriched or selected as a new-contract record

### Requirement: Durable attempt ownership before risk evaluation
Payments SHALL durably claim an attempt before invoking Fraud, record the assessment before approved processor effects, and retain recoverable idempotency. The decision path SHALL NOT wait for Kafka publication or feature-stream processing, and shadow feature retrieval SHALL NOT change healthy rules-only outcomes. Operational errors SHALL stay distinct from declines. Only Payments' committed risk event SHALL make an assessment eligible for historical aggregates.

#### Scenario: Kafka outage during an attempt

- **WHEN** the broker or feature processor is unavailable
- **THEN** rules-only evaluation and durable payment processing remain independent of their recovery

#### Scenario: Crash after durable start

- **WHEN** Payments stops after committing a start but before recording the risk assessment
- **THEN** recovery retains the attempt identity and does not create a second conflicting attempt or duplicate processor effect
