## Purpose

Specify the internal fraud decision RPC, its input validation, the stateless rules baseline and the versions reported with every decision.

## Requirements

### Requirement: Decision RPC
The fraud service SHALL expose `fraud.v1.FraudService/Decide` over internal gRPC. A request SHALL carry the integration, payment and attempt IDs, merchant and customer references, the checkout snapshot and the attempt signals. A response SHALL carry a `payments.v1.RiskAssessment` and the evaluation time; a decline SHALL be a successful response. The request identity and content digest SHALL identify one durable assessment, and operational errors SHALL stay distinguishable from fraud outcomes.

#### Scenario: Rule decline

- **WHEN** a valid request matches a decline rule
- **THEN** the RPC returns OK with outcome `DECLINE` and the matching reason code

#### Scenario: Rules-only versions

- **WHEN** a decision is produced without a model
- **THEN** the response carries policy version `rules-v1` and omits model version, feature-set version and risk score

#### Scenario: Assessment content
- **WHEN** a decision is returned
- **THEN** the assessment carries an `APPROVE` or `DECLINE` outcome, zero or more reason codes and the policy version, plus model version, feature-set version and risk score only when a model or feature set contributed, and exposes the assessment and evidence identity for Payments to commit

### Requirement: Decision input validation

The service SHALL reject with `INVALID_ARGUMENT` a request missing any identifier, the attempt time, the snapshot amount, shipping country, customer account creation time, or payment-method fingerprint, and a request whose snapshot is invalid. Absent optional signals SHALL NOT be replaced by defaults that could match a rule. Error messages SHALL NOT echo request values.

#### Scenario: Missing amount

- **WHEN** a request omits the snapshot amount
- **THEN** the service returns `INVALID_ARGUMENT` rather than treating the amount as zero

#### Scenario: Unsupported currency

- **WHEN** a request uses a currency the active policy does not define thresholds for
- **THEN** the service returns `INVALID_ARGUMENT`

### Requirement: Rules baseline policy

Policy `rules-v1` SHALL support USD and SHALL decline with `HIGH_AMOUNT` when the amount exceeds 2,000.00 USD. It SHALL decline with `NEW_ACCOUNT_GEO_MISMATCH` when the IP country is present and differs from the shipping country, the customer account is younger than 7 days at attempt time, and the amount exceeds 200.00 USD. Otherwise it SHALL approve. All matching reason codes SHALL be returned.

#### Scenario: High-amount boundary

- **WHEN** the amount is exactly 2,000.00 USD with no other rule matching
- **THEN** the outcome is `APPROVE`, and 2,000.01 USD yields `DECLINE` with `HIGH_AMOUNT`

#### Scenario: Account age boundary

- **WHEN** a geo-mismatched attempt above 200.00 USD comes from an account exactly 7 days old
- **THEN** `NEW_ACCOUNT_GEO_MISMATCH` does not match

#### Scenario: IP country absent

- **WHEN** the IP country is absent
- **THEN** `NEW_ACCOUNT_GEO_MISMATCH` does not match

### Requirement: Stateless deterministic decisions
The baseline rules SHALL be deterministic. Assessment SHALL use a durable integration, payment and attempt identity bound to the request content, with fenced ownership and the states NEW, ASSESSING, COMPLETED or ASSESSMENT_ERROR. A completed result and its evidence SHALL be persisted before returning and reused across replicas, retries and response loss. Conflicting content SHALL be rejected and a retryable error SHALL resume under the same identity.

#### Scenario: Repeated request

- **WHEN** the same request is decided twice by different instances with the same policy version
- **THEN** both return the persisted completed result and evidence without another registration or processor authorization

#### Scenario: Worker takeover

- **WHEN** a worker resumes an expired assessment claim
- **THEN** a stale worker cannot overwrite its completed result

#### Scenario: Response lost

- **WHEN** an assessment commits internally but the caller loses the response
- **THEN** the same request returns that result even if online snapshots have since changed

### Requirement: Independent bounded dependency semantics
Historical-feature retrieval SHALL be shadow-only, enabled only where the online feature store runs, with a bounded deadline and a status for each view. Scoring SHALL capture the server decision time before retrieval, send it as `scored_at`, judge TTL and future timestamps against it and persist it as EvaluatedAt; client `attempted_at` SHALL NOT control freshness. A retrieval failure SHALL NOT change the valid rules decision.

#### Scenario: Feast unavailable during shadow rollout

- **WHEN** Feast times out while the rules evaluator remains healthy
- **THEN** the rules result remains valid and evidence records historical features as unavailable

#### Scenario: Assessment execution fails

- **WHEN** the assessment cannot complete durably
- **THEN** it records an operational error and returns no successful fraud decision

#### Scenario: Dormant customer beyond the TTL

- **WHEN** the customer's latest daily row is older than the daily view's TTL at the scoring time
- **THEN** evidence records that view as expired with unknown values, and the rules decision is unchanged

#### Scenario: Stream snapshot already counts the scored attempt

- **WHEN** the stored stream snapshot's event timestamp is after the scored attempt's start
- **THEN** evidence records that view as future and uses none of its values

#### Scenario: Store-and-forward attempt

- **WHEN** client attempted_at is minutes before the server decision time
- **THEN** request features, TTL and future classification use the server time persisted as EvaluatedAt

#### Scenario: Retrieval request
- **WHEN** features are retrieved
- **THEN** one call to the configured model feature service is keyed by the integration, customer and payment-method natural keys with raw request-context fields in the same entities map, Feast computes the model request features, and rules keep their own logic

#### Scenario: View statuses
- **WHEN** a view is read
- **THEN** it is `missing` without a row, `expired` when the scoring time minus its event timestamp exceeds its TTL, `future` when its timestamp is after the scoring time, `timeout` or `error` for failures and malformed responses, and `available` otherwise

#### Scenario: Unknown values and evidence
- **WHEN** a view is not available or holds a null
- **THEN** its values are unknown, never zero, and evidence records the feature service name and each view's status, event timestamp, read time and values, with request features available at the scoring time regardless of stored-view TTLs

#### Scenario: Dependency failure
- **WHEN** a required dependency or the assessment fails
- **THEN** authorization is blocked with an operational error, never a fabricated decline or a silent approval, and future model enforcement requires an explicit compatible missing-feature policy
