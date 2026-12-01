## ADDED Requirements

### Requirement: Serving parity at the scored time
Offline retrieval and online serving of a feature service SHALL apply the same rules at scored time `t`: the latest row at or before `t`; unknown when it is older than the TTL, when the entity has no row, or where coverage is unknown. Unknown SHALL never become zero. A TTL change SHALL change the service version.

#### Scenario: Same entity at the same time

- **WHEN** a training example and a live decision for one entity both have time `t`, and every input before `t` has reached the online store
- **THEN** both see the same values and the same unknowns for every feature of the service

#### Scenario: Newer row than the scored time ignored online

- **WHEN** the newest stored snapshot is after `t`
- **THEN** serving reports the view as unavailable

### Requirement: Event-time attempt-history definition v3
`fraud-snapshot-v3` SHALL be the only attempt-history definition. Every window SHALL be continuous over event time, `[s − window, s)` at snapshot anchor `s`, with no calendar anchors. Attempt time SHALL be the client attempt time when observed, otherwise the server start time. Outcome-based quantities SHALL count only outcomes that occurred before `s`. Keys SHALL include integration identity; unknown devices SHALL stay absent; unknown coverage SHALL be null.

#### Scenario: Window lower boundary
- **WHEN** an attempt has attempt time exactly `s − 7 days`
- **THEN** it counts in the 7-day window at `s`, while an attempt at `s` does not

#### Scenario: Outcome after the anchor
- **WHEN** an attempt inside the 30-day window is declined after `s`
- **THEN** it counts toward the attempt count at `s` but not toward the declined or decided counts

#### Scenario: Window between midnights
- **WHEN** a customer's only attempt is at 10:00 on day D
- **THEN** its 7-day count is 1 from just after 10:00 on D until 10:00 on D+7, and 0 from then on

### Requirement: v3 quantities
`fraud-snapshot-v3` SHALL define:
- for customers and payment methods, attempt counts over 5m, 1h and 24h;
- customer distinct devices over 24h;
- for both scopes over 7d and 30d:
  - attempt count and amount sum;
  - decided, declined and risk-declined counts;
  - decline rate (declined over decided, null when decided is 0);
  - distinct merchants;
- customer distinct devices and payment methods over 7d and 30d;
- payment-method distinct customers over 7d and 30d.

#### Scenario: Empty denominator
- **WHEN** no attempt in a customer's 7-day window has an outcome before `s`
- **THEN** the customer's 7-day decline rate is null and its decided count is 0

#### Scenario: Shared method
- **WHEN** two customers in one integration use the same payment method in the 30-day window
- **THEN** the method's 30-day distinct customer count is 2 and each customer's histories stay separate

### Requirement: v3 conformance examples
The v3 definition SHALL ship hand-checkable inputs and expected outputs for window boundaries, expiry without new input, duplicate delivery, late input inside and beyond the 24-hour horizon, outcomes after the anchor, empty denominators, client and server time disagreement, coverage, integration separation and current-attempt exclusion. These examples SHALL be the only oracle; no second implementation SHALL compute them.

#### Scenario: Late input inside the horizon
- **WHEN** an attempt with an attempt time ten minutes before the latest anchor arrives
- **THEN** the examples expect it in the 1h, 24h, 7d and 30d windows and not in the 5m window

#### Scenario: Expiry without new input
- **WHEN** no attempt arrives for a customer after its last attempt at time `a`
- **THEN** the examples expect a snapshot at `a + 5 minutes` whose 5-minute count excludes that attempt

### Requirement: Documented serving differences
The documentation SHALL state that online serving holds only the newest row, so a row after `t` makes the view unavailable, and that values reach serving only after the job's processing delay.

#### Scenario: Newer row than the scored time
- **WHEN** the newest online row for an entity is after `t`
- **THEN** serving reports the view as unavailable, as documented

## MODIFIED Requirements

### Requirement: Shared conformance examples

The feature contract SHALL include hand-checkable inputs, cutoffs and expected outputs for snapshot boundaries, expiration without new input, duplicate delivery, missing signals, integration separation, coverage and current-attempt exclusion. The examples SHALL be framework-independent data in the contract. Every implementation of a definition SHALL demonstrate conformance with them before claiming parity; no separate reference calculation SHALL exist.

#### Scenario: Window lower boundary

- **WHEN** an eligible attempt starts exactly at s-window
- **THEN** it is included, while an attempt starting at s is excluded

### Requirement: Availability and serving evidence

Feature handoffs SHALL distinguish business time, source recording time, observed availability and actual serving time. Each view SHALL expose snapshot anchor, publication time, window coverage and semantic identity separately. A watermark alone SHALL NOT establish complete source coverage. Serving SHALL retain actual used values, snapshot identities, revisions and anchors, read time, freshness/missingness and model/policy identities. Missing, stale, future-dated or incompatible snapshots SHALL NOT become known zeros.

#### Scenario: Late-arriving fact

- **WHEN** an old business event becomes available after a decision's cutoff
- **THEN** it cannot retroactively alter the feature evidence used for that decision

### Requirement: One implementation per streaming definition
Every value of a definition, live or historical, SHALL be produced by the one streaming job that serves it. Historical values SHALL come from that job processing recorded events with the same event-time semantics as live input, so a historical row and a live row for the same entity and anchor are equal. The streaming job SHALL pass the definition's conformance examples, including attempts just inside and just past the lateness horizon.

#### Scenario: Lateness boundary

- **WHEN** one attempt arrives just inside the 24-hour horizon and another just past it
- **THEN** the streaming job counts the first and drops the second, for both live and recorded input

#### Scenario: Recorded day equals live day

- **WHEN** a day's events are processed again from the curated events
- **THEN** every snapshot equals the one the job emitted live for that day

## REMOVED Requirements

### Requirement: Feature-store serving parity
**Reason**: Daily anchors and their availability delay are removed with the batch definition.
**Migration**: The parity rules apply unchanged to the stream views.

### Requirement: Minimal baseline feature set
**Reason**: It describes `fraud-snapshot-v1`, which no longer exists. `fraud-snapshot-v3` defines the features.
**Migration**: Use the v3 quantities and the `payment_risk_v2` feature service.

### Requirement: Causal historical contributions
**Reason**: Its risk-decision gating belongs to v1 and contradicts v2 and v3, where every unique attempt start contributes at its attempt time.
**Migration**: Eligibility is defined by `Event-time attempt-history definition v3`.

### Requirement: Streaming attempt-history definition v2
**Reason**: Replaced by `fraud-snapshot-v3`, which keeps these quantities with event-time semantics.
**Migration**: Consumers move to the v3 contract and `payment_risk_v2`; no model depends on v2.

### Requirement: Streaming definition v2 conformance examples
**Reason**: Replaced by the v3 examples. The v2 reference calculation is removed.
**Migration**: Use `fraud-snapshot-v3` examples.

### Requirement: Batch long-window definition v1
**Reason**: The 7d and 30d quantities move into `fraud-snapshot-v3` as continuous windows computed by the streaming job. Daily anchors and the DP3 implementation are removed.
**Migration**: Read the 7d and 30d quantities from the v3 stream views.
