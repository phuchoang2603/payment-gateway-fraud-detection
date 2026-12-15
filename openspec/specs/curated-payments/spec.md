# curated-payments Specification

## Purpose
Curate Bronze payment events and fraud labels into deduplicated events, one row per payment attempt and label observations with enforced linkage and availability, as the single trusted input for analytics and offline features.

## Requirements

### Requirement: Day-range curation from pinned Bronze
DP2 SHALL take a `start` and `end` UTC day, defaulting to yesterday and the configured lookback before it, and read both Bronze tables at snapshot IDs fixed when the run starts. It SHALL curate the payments whose `payment_day`, the UTC day of their first event, is in the range, overwriting only those partitions of the Silver event, attempt and rejected tables and the labels by availability day. Each commit SHALL record the snapshot IDs and range, and re-running a range SHALL change nothing.

#### Scenario: Bronze advances during a run

- **WHEN** Bronze receives a new commit while DP2 is running
- **THEN** DP2 output reflects only the snapshots recorded at its start

#### Scenario: Payment across midnight

- **WHEN** a payment's first event occurs at 23:58 UTC and its last at 00:01
- **THEN** all its rows carry the first day as `payment_day`, and only a run covering that day writes them

#### Scenario: Daily runs equal a backfill

- **WHEN** DP2 runs once per day over a range, and separately once over the whole range, on the same Bronze
- **THEN** the four Silver tables hold the same rows apart from `_run_id`

### Requirement: Event deduplication and conflicts
`silver.payment_events` SHALL contain one row per `event_id`. Deliveries of an `event_id` that agree on every business field except `recorded_at` SHALL collapse to the earliest `recorded_at`; the deciding hash SHALL include `schema_version` and ignore `recorded_at`. Deliveries that differ in any other business field SHALL be conflicts: the run SHALL succeed, write every row of that payment to `silver.rejected_events` with its reason, and exclude the payment from events, attempts and labels.

#### Scenario: Republished export

- **WHEN** Bronze holds an event and a copy with the same business content and a later `recorded_at`
- **THEN** Silver holds one row with the earliest `recorded_at`, and the report counts one republished export

#### Scenario: Conflicting content

- **WHEN** two deliveries of one `event_id` differ in any business field other than `recorded_at`
- **THEN** the run succeeds, every row of that payment is in `silver.rejected_events` with the conflict reason, the accepted Silver tables exclude that payment, and the run report counts the conflict and the rejected rows

#### Scenario: Historical conflict

- **WHEN** a conflict occurs among rows from the historical source
- **THEN** the rejected rows are reported and the Silver rejection check for the historical source fails

#### Scenario: Duplicate join strategy
- **WHEN** duplicated event IDs are joined back to Bronze
- **THEN** a broadcast join is used when their estimated size is under `SILVER_DEDUP_BROADCAST_BYTES` (default 256 MB) and a shuffled join otherwise, with identical output, and the run report records the strategy and the number of duplicated event IDs

### Requirement: Attempt histories
`silver.attempts` SHALL contain one row per integration, payment and attempt, with the merchant, customer, method fingerprint, amount, server start time, client `attempted_at`, risk decision, outcome (`succeeded`, `declined`, `unknown` or `pending`) and payment status (`open`, `succeeded` or `expired`), open payments included. An attempt with a repeated start or terminal event, events out of version order, or a terminal before its start SHALL be lifecycle-invalid and fail the Silver checks.

#### Scenario: Retried payment

- **WHEN** a payment has a declined attempt followed by a succeeded attempt
- **THEN** Silver has two attempt rows with outcomes `declined` and `succeeded` and payment status `succeeded`

#### Scenario: Attempt filter keys

- **WHEN** an attempt has started
- **THEN** its row carries the merchant, customer, payment-method fingerprint and checkout amount from that AttemptStarted

#### Scenario: In-flight live attempt

- **WHEN** an attempt has started but no outcome has arrived and the payment has no terminal event
- **THEN** the attempt row has outcome `pending`, payment status `open` and is lifecycle-valid

### Requirement: Label observations and linkage
`silver.labels` SHALL contain one row per distinct label observation; identical copies collapse. Each label SHALL be `linked` when its attempt exists (and succeeded, for a chargeback), `orphan` when a historical label's payment has no events, `pending` when a live label's payment or attempt has not arrived or has no outcome while the payment is open, and `violation` otherwise. Any `violation` or `orphan` SHALL fail the Silver checks. Absence of a chargeback SHALL NOT be a negative label.

#### Scenario: Chargeback on a declined attempt of a finished payment

- **WHEN** a chargeback references a declined attempt and the payment has succeeded on another attempt
- **THEN** the label is a `violation` and the Silver checks fail

#### Scenario: Label for a missing attempt on a finished payment

- **WHEN** a label references an attempt that does not exist and the payment is `succeeded` or `expired`
- **THEN** the label is a `violation`

#### Scenario: Historical label whose payment has no attempts

- **WHEN** a historical label references a payment that has no events in the complete source
- **THEN** the label is an `orphan` and the Silver checks fail

#### Scenario: Live label awaiting its payment

- **WHEN** a Kafka label references a payment whose events have not arrived yet
- **THEN** the label is `pending` and the Silver checks pass

### Requirement: Label availability
A label SHALL NOT be available before its occurrence. A label for an attempt that has started SHALL NOT be available before that attempt's start, whether or not the payment is complete, and a chargeback SHALL NOT be available before its attempt succeeded. Violations SHALL be classified as `violation`. Scenario and oracle fields SHALL be documented as excluded from features, and consumers SHALL join labels only at or after `label_available_at`.

#### Scenario: Truth label earlier than an in-flight attempt start

- **WHEN** a truth label's availability precedes the start of its open payment's attempt
- **THEN** the label is a `violation` and the Silver checks fail

### Requirement: Run report
Each DP2 run SHALL persist a report with its Bronze snapshot IDs, input rows per table, distinct events, identical duplicates, conflicts, rejected rows by table and source, attempts by outcome, labels by linkage class, the Silver snapshot IDs written with their added-record counts, and the tasks, stages and wall time of each phase. The report SHALL be written whether the run succeeds or fails after reading input.

#### Scenario: Inspect a run

- **WHEN** an operator opens a DP2 run report
- **THEN** input rows equal distinct events plus identical duplicates plus the rows of conflicting payments

### Requirement: Silver contract checks
After each commit, the Silver tables SHALL pass contract-derived ClickHouse SQL checks run as native OpenMetadata tests: unique keys, no lifecycle-invalid attempts or label violations, non-negative amounts, truth labels with a scenario, chargebacks without one, and availability at or after occurrence. Each rule SHALL read only the days the commit records as its range, and a failed check SHALL fail the run.

#### Scenario: Linkage violation reaches checks

- **WHEN** a committed Silver label is classified as `violation`
- **THEN** the corresponding native test reports a positive violation count and the run fails

#### Scenario: Historical rejections

- **WHEN** rejected rows from the historical source exist
- **THEN** the Silver rejection check fails

### Requirement: Lakehouse storage layout and maintenance
Bronze and Silver Iceberg tables SHALL be partitioned as the design declares, with hash distribution and a 256 MB target file size, and Silver events and attempts SHALL be written in `occurred_at` and `started_at` order. A nightly `maintain-lakehouse` task SHALL expire snapshots older than seven days keeping the last ten, drop `audit-*` branches older than seven days and bin-pack recent Bronze files, holding both writer mutexes and changing neither row content nor Kafka progress.

#### Scenario: Compaction between Kafka runs

- **WHEN** recent Bronze files are compacted between two Kafka-mode runs
- **THEN** the second run starts from the same offsets the first run ended at and replays no record

#### Scenario: Snapshot expiry

- **WHEN** maintenance expires snapshots
- **THEN** the last ten snapshots remain, every snapshot not older than seven days remains, and the table content is unchanged

#### Scenario: Stale audit branch

- **WHEN** a failed run's audit branch is older than seven days
- **THEN** nightly maintenance drops it, so its files can expire

#### Scenario: Maintenance report and Z-order
- **WHEN** maintenance runs
- **THEN** its report gives each table's files and bytes before and after and the branches dropped, and an on-demand task can Z-order one month of `silver.attempts` by `customer_id` and `payment_method_fingerprint`

### Requirement: Skewed merchant join benchmark
The repository SHALL provide an on-demand Spark benchmark of one skewed merchant aggregation over a range of payment days, by default the 30 days ending yesterday, of a pinned `silver.attempts` snapshot. It SHALL run three variants over one cached read, AQE skew join off, on, and salting into 16 buckets, and every variant SHALL equal the baseline on row count and an order-independent checksum before any duration is reported. It SHALL NOT run in the pipeline workflows.

#### Scenario: Variant output differs

- **WHEN** a variant's row count or checksum differs from the baseline
- **THEN** the benchmark fails without reporting a duration for that variant

#### Scenario: Benchmark report
- **WHEN** the benchmark completes
- **THEN** the report gives each variant's duration and Spark stage IDs and the hot merchant's share with its denominator, and the coursework optimization evidence does not depend on running it
