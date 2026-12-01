## ADDED Requirements

### Requirement: Recorded and live acceptance evidence

Acceptance SHALL reuse the CI conformance and integration tests and a recorded comparison on dev: one day processed from the curated events SHALL produce snapshots equal to those the live job emitted for that day. Reports SHALL distinguish tested conformance, duplicate and late-input handling, expiration and restart recovery from observed rates, coverage and resource/latency limitations. Sustained-load testing and a broader outage exercise SHALL NOT be claimed as demonstrated.

#### Scenario: Recorded day comparison

- **WHEN** one day of curated events is processed by a fresh job and compared with the live journal for that day
- **THEN** every `(key, anchor)` has equal quantities, or the difference is reported with its cause

### Requirement: History before live input
A job started without state SHALL first process curated payment events from a configured history start up to a recorded stream position, then continue from Kafka at that position. Long windows SHALL therefore have coverage from the first live record. An event that both sources deliver SHALL contribute once. Restarts that restore a checkpoint SHALL NOT reprocess history.

#### Scenario: Fresh deployment
- **WHEN** the job starts without state with a history start 31 days ago
- **THEN** the first live snapshot for an active customer has complete 30-day coverage

#### Scenario: Overlap at the switch
- **WHEN** an event is in the curated history and also after the recorded Kafka position
- **THEN** it contributes once to every window

### Requirement: Outcome contributions
The job SHALL consume attempt outcome events and apply each to its attempt's customer and payment-method histories at the outcome time. An outcome whose attempt is unknown to the job's state SHALL be counted and logged without failing the job. Outcomes SHALL NOT contribute to the short-window quantities.

#### Scenario: Decline after start
- **WHEN** an attempt starts at 10:00 and is declined at 10:02
- **THEN** snapshots anchored after 10:00 count the attempt, and only those anchored after 10:02 count it as declined

#### Scenario: Outcome without its start
- **WHEN** an outcome arrives for an attempt older than the retained state
- **THEN** the unmatched-outcome count increases and no window changes

### Requirement: Iceberg feature journal
Every snapshot the job emits SHALL also be written to Iceberg journal tables, one per scope, committed with the same checkpoint as its Kafka journal. A restart SHALL neither lose nor duplicate committed journal rows. Each row SHALL carry the entity keys, anchor as `event_timestamp`, revision, coverage, definition identity and every v3 quantity of its scope.

#### Scenario: TaskManager loss
- **WHEN** a TaskManager is lost between two checkpoints and the job restores
- **THEN** each `(key, revision)` appears once in the Iceberg journal and once for read-committed Kafka consumers

## MODIFIED Requirements

### Requirement: Recoverable feature journal publication

Feature updates SHALL carry scoped entity/view identity, definition hash, run identity, snapshot identity, anchor, monotonic revision, coverage and provenance. The Kafka journal SHALL be written through a checkpointed exactly-once sink, so a restart neither loses nor repeats committed updates for read-committed consumers. Each entity's revisions SHALL increase monotonically, and a consumer SHALL be able to discard an update whose revision is not newer than the one it holds. No transaction spanning Kafka, Iceberg and the online store SHALL be claimed.

#### Scenario: TaskManager restart during live traffic

- **WHEN** the TaskManager is lost after some updates are committed and the job restores from its last checkpoint
- **THEN** read-committed journal consumers see each `(key, revision)` at most once with one snapshot identity, and no entity's revision regresses

### Requirement: Independent scoped attempt aggregation

The processor SHALL maintain customer and payment-method histories independently using integration-scoped keys. Every unique attempt start SHALL contribute at its attempt time, independently of risk decisions. Identical event redelivery SHALL be idempotent; conflicting content under one event or attempt identity SHALL be dead-lettered without contributing. Deduplication state SHALL expire by event time after the 24-hour horizon plus one hour. Window state SHALL be retained for the longest window plus the horizon.

#### Scenario: Redelivered start

- **WHEN** an attempt start is delivered twice with identical content
- **THEN** it contributes once to every window

#### Scenario: Shared method

- **WHEN** two customers in one integration use the same method fingerprint
- **THEN** their customer histories stay separate while the method history includes both

### Requirement: Event-time late-input handling

The job SHALL advance time from the event times it reads, for live and recorded input alike, and SHALL keep advancing when input is idle, so windows expire without new payments. An attempt whose attempt time is within 24 hours behind the job's current time SHALL contribute to its windows and produce a new snapshot revision. An earlier attempt SHALL be dropped, counted as too late and logged with its event identity without failing the job.

#### Scenario: Store-and-forward attempt

- **WHEN** an attempt with a client time ten minutes old arrives
- **THEN** it is counted in the 1h and 24h windows, not in the 5m window, and earlier snapshots remain unchanged

#### Scenario: Attempt beyond the horizon

- **WHEN** an attempt time is 25 hours behind the job's current time
- **THEN** the too-late count increases and no window changes

#### Scenario: Idle source

- **WHEN** no payments arrive for ten minutes after a customer's only attempt
- **THEN** a snapshot without that attempt in its 5-minute count is emitted

### Requirement: Dead-letter output for per-record data errors

The processor SHALL route per-record data errors to a dead-letter Kafka topic `fraud.feature-rejects.v3` while continuing to process later records. Data errors SHALL be undecodable or unsupported events, invalid attempt context, and conflicting content under one event or attempt identity. Each reject SHALL carry the original record bytes, the event identity as key when decodable and otherwise no key, and headers with the error class, a short sanitized message and the source coordinates; it SHALL carry no card data or tokens. Rejects SHALL commit through the same checkpoint as source offsets and feature updates, so a reject is neither lost nor re-emitted after recovery. Each reject SHALL increment a per-class `rejected` metric and be logged. Invariant and system errors, including entity state limits and offset regression, SHALL still fail the job. Too-late attempts SHALL keep their `too_late` handling and SHALL NOT be dead-lettered. The dead-letter topic is a real-time triage path; durable raw retention remains with Bronze ingestion.

#### Scenario: Malformed record between good records

- **WHEN** an undecodable record arrives between two valid attempt starts
- **THEN** it is written to the dead-letter topic with its original bytes, no key and its source coordinates, and the following valid attempt still produces features

#### Scenario: Conflicting duplicate

- **WHEN** a record reuses an existing event identity with different content
- **THEN** it is dead-lettered with that event identity as key and class `conflicting_duplicate`, and the original contribution is unchanged

#### Scenario: Invariant violation

- **WHEN** a source offset regresses within checkpoint state
- **THEN** the job fails instead of dead-lettering the record

## REMOVED Requirements

### Requirement: Replay and live acceptance evidence
**Reason**: Replay epochs and the historical clock are removed; recorded and live input share event-time semantics.
**Migration**: Use the recorded-day comparison.
