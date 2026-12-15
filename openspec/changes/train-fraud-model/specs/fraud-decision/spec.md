## MODIFIED Requirements

### Requirement: Independent bounded dependency semantics
Historical-feature retrieval SHALL have a bounded deadline and a status for each view, and SHALL be enabled only where the online feature store runs. Retrieval itself SHALL NOT change a decision; only the model policy in "Model scoring and its missing-feature policy" may use the retrieved values. Scoring SHALL capture the server decision time before retrieval, send it as `scored_at` and persist it as EvaluatedAt, and client `attempted_at` SHALL NOT control freshness.

#### Scenario: Feast unavailable during shadow rollout
- **WHEN** Feast times out while the rules evaluator remains healthy
- **THEN** the rules result remains valid and evidence records historical features as unavailable

#### Scenario: Assessment execution fails
- **WHEN** the assessment cannot complete durably
- **THEN** it records an operational error and returns no successful fraud decision

#### Scenario: Dormant customer beyond the TTL
- **WHEN** the customer's latest row is older than the `customer` view's TTL at the scoring time
- **THEN** evidence records that view as expired with unknown values, and the rules decision is unchanged

#### Scenario: Stream snapshot already counts the scored attempt
- **WHEN** a view's event timestamp is after the scored attempt's start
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
- **THEN** authorization is blocked with an operational error, never a fabricated decline or a silent approval

## ADDED Requirements

### Requirement: Model scoring and its missing-feature policy
After the feature read, the service SHALL send one feature row to the registered model on Triton within a bounded deadline, and record the model name and version, the call's status, the score, the threshold, whether the score applied and whether it changed the outcome. The call is always enforced. A score SHALL apply only when its status is `available` and the `customer`, `payment_method` and `request_features` views are all `available`; otherwise the rules decision SHALL stand.

#### Scenario: Row and status
- **WHEN** a row is sent
- **THEN** its values follow the feature order the served model was packaged with, read from the model server, a value is NaN when its view is not `available` or holds no number for it, a score from another model version than the order was read for is discarded and the order read again, and the call's status is `available` for an HTTP 200 two-class probability tensor whose fraud class is between 0 and 1 and a numeric version, `timeout` when the deadline passes and `error` otherwise

#### Scenario: Decision policy
- **WHEN** the score applies
- **THEN** a score at or above the threshold on an attempt the rules approve declines it with reason `MODEL_RISK_HIGH` and policy version `rules-v1+model`, the response carries the model version, the feature service as the feature-set version and the score, an applied score never approves an attempt the rules decline, and a decision the score did not apply to carries policy version `rules-v1` and none of those fields

#### Scenario: Replay and deadline
- **WHEN** an assessment is replayed
- **THEN** it returns the recorded result without calling the model, the feature read and model call fit the assessment deadline, and evidence recorded before this requirement keeps its recorded hash

#### Scenario: Enforced decline

- **WHEN** all three views are available, the rules approve and the score is at or above the threshold
- **THEN** the attempt is declined with reason `MODEL_RISK_HIGH`, policy version `rules-v1+model`, and the model version and score in the response

#### Scenario: Enforced score below the threshold

- **WHEN** all three views are available and the score is below the threshold
- **THEN** the rules approve, the policy version is `rules-v1+model`, and the score is in the response and the evidence

#### Scenario: Incomplete features

- **WHEN** the `customer` view is expired
- **THEN** the rules decision stands, the policy version is `rules-v1`, and the evidence records that the score did not apply

#### Scenario: Rules decline

- **WHEN** a rule declines and the score is below the threshold
- **THEN** the attempt stays declined with the rules' reasons

#### Scenario: Predictor unavailable

- **WHEN** the model server times out or answers malformed
- **THEN** the rules decision stands and the evidence records status `timeout` or `error` and no score

### Requirement: Score under the version that answered
The fraud service SHALL read each served model version's feature order and decline threshold from that version's own configuration and score an answer under the version that produced it, discarding a score from a version whose configuration it does not hold and reading it on the next call. The version and threshold used SHALL be recorded in the assessment evidence, and the model-call counter SHALL carry the model version and whether the score declined.

#### Scenario: Two versions answer
- **WHEN** an experiment serves two versions and consecutive assessments are answered by different ones
- **THEN** each is scored under its own version's threshold and recorded with that version

#### Scenario: Unseen version
- **WHEN** an answer comes from a version whose configuration the service has not read
- **THEN** that score is discarded, the rules decision stands for that assessment, and the configuration is read for the next call

#### Scenario: Challenger unavailable
- **WHEN** the challenger does not answer
- **THEN** the rules decision stands, the evidence records status `timeout` or `error`, and no score approves what the rules decline

### Requirement: Feature distribution counters
After each model call the fraud service SHALL count every scored feature into the bin its served version's reference profile assigns it, with missing and unavailable values in the missing bin, labelled by feature, bin and model version, through the existing telemetry export.

#### Scenario: Missing feature
- **WHEN** a feature view is unavailable for an assessment
- **THEN** its features are counted in the missing bin of the version that scored it
