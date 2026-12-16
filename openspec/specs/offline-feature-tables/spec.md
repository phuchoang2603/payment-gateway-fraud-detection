# offline-feature-tables Specification

## Purpose
Produce governed DP3 gold tables in the Iceberg lakehouse. They are an SCD2 customer dimension, long-window customer and payment-method history features, and a point-in-time label table. Feast's offline store, training and ClickHouse all read them with one meaning each.

## Requirements

### Requirement: Pinned Silver inputs
DP3 SHALL read `silver.attempts`, `silver.payment_events` and `silver.labels` at snapshot IDs fixed when the run starts: its own audit branch heads when its Silver stage wrote them, otherwise main. It SHALL write to its audit branch and publish to `main` only after every gold check passes, each commit recording the Silver snapshot IDs. Rerunning on the same snapshots SHALL produce equal content including `created`. Lifecycle-invalid attempts and unlinked labels SHALL NOT contribute.

#### Scenario: Rerun on unchanged Silver

- **WHEN** DP3 runs a range twice without a Silver change
- **THEN** every gold table has equal content after each run, and both commits name the same Silver snapshot IDs

#### Scenario: Silver advances during a run

- **WHEN** Silver commits a new snapshot while DP3 is running
- **THEN** the DP3 output reflects only the snapshots recorded at its start

### Requirement: Gold naming and relationships
Gold Iceberg tables SHALL live in the `gold` namespace with role prefixes `dim_`, `feat_`, `label_` and `fact_`, while Bronze and Silver keep their namespaces. Timestamp columns SHALL end in `_at` or `_ts`, surrogate keys in `_sk`, and booleans SHALL start with `is_`. The documented relationship diagram SHALL show every gold table and mart with these keys as join columns and the point-in-time conditions on the dimension and feature tables.

#### Scenario: Join a mart row to its customer version

- **WHEN** an analyst joins a `fact_payment_attempt` row to `dim_customer`
- **THEN** exactly one dimension version matches, on the integration-scoped customer key with `valid_from_ts <= started_at < coalesce(valid_to_ts, +infinity)`

#### Scenario: Integration-scoped keys
- **WHEN** a gold table is keyed by an entity
- **THEN** customers use (`integration_id`, `customer_id`), payment methods (`integration_id`, `payment_method_fingerprint`) and attempts (`integration_id`, `payment_id`, `attempt_id`)

### Requirement: SCD2 customer dimension
`gold.dim_customer` SHALL hold one row per version of a customer's profile: external buyer ID, account creation time, shipping country, region, postal code and address fingerprint from the AttemptStarted context, and the sorted devices used on two or more attempts within the 90 days up to the attempt. A new version SHALL start at the first attempt, ordered by start time then attempt identity, whose profile differs from the previous version in any tracked attribute, compared null-safely.

#### Scenario: One-off shipping address

- **WHEN** a customer's attempts use address A, then address B once, then A again
- **THEN** the dimension has three versions (A, B, A), the first two closed by the next version's start, and only the last current

#### Scenario: Device rotation

- **WHEN** a customer who used devices X and Y starts using Z twice and stops using X for 90 days
- **THEN** a version adds Z to the familiar set at Z's second use, and a later version drops X at the first attempt after X's last use is more than 90 days old

#### Scenario: One-off device

- **WHEN** a customer uses a new device once
- **THEN** no new version starts for it

#### Scenario: Unchanged profile

- **WHEN** a customer's attempts all carry the same tracked attributes
- **THEN** the dimension has one current version starting at the customer's first attempt

#### Scenario: Version validity
- **WHEN** versions of a customer are built
- **THEN** `valid_from_ts` is the introducing attempt's start time, `valid_to_ts` is the next version's `valid_from_ts` and null for the current version, `is_current` is true exactly when `valid_to_ts` is null, and versions neither overlap nor leave gaps

#### Scenario: Version identity
- **WHEN** a version is written
- **THEN** it carries `customer_sk`, a deterministic hash of the customer key and `valid_from_ts`, and the attempt that introduced it

### Requirement: Daily-anchored history features
`gold.feat_customer_daily` and `gold.feat_payment_method_daily` SHALL hold the `fraud-history-batch-v1` quantities over 7- and 30-day windows anchored at a UTC midnight `s`, covering attempt times in `[s − window, s)`. Each row SHALL carry the entity key, `event_timestamp` = `s` and `created`, the commit time of the pinned `silver.attempts` snapshot. A row SHALL exist at an anchor exactly when a quantity differs from the previous row, and a window not fully covered by Silver SHALL be null.

#### Scenario: Attempt leaves the 7-day window

- **WHEN** a customer's only attempt has attempt time on day D
- **THEN** rows exist at anchors D+1 (count 1 in both windows), D+8 (7-day count 0, 30-day count 1) and D+31 (both counts 0), and no other rows exist for that customer

#### Scenario: Point-in-time lookup excludes the scored attempt's day

- **WHEN** a training example is scored at time t on day D
- **THEN** the latest feature row at or before t has `event_timestamp` at or before D 00:00 and includes no attempt from day D

#### Scenario: Early history

- **WHEN** an anchor is less than 30 days after the first Silver day
- **THEN** its 30-day quantities are null and its 7-day quantities are filled once 7 days are covered

### Requirement: Point-in-time label table
`gold.label_attempt` SHALL hold one row per attempt and label source (simulation truth or chargeback), using the earliest available linked observation. Each row SHALL carry the attempt, customer and payment-method keys, `event_timestamp` equal to the attempt's `started_at`, `label`, `label_source` and `label_available_at`. Consumers SHALL be able to join it to the feature tables on entity key and `event_timestamp` and filter it by `label_available_at` at a training cutoff without reading Silver.

#### Scenario: Chargeback not yet available at the cutoff

- **WHEN** a training cutoff precedes a chargeback's `label_available_at`
- **THEN** filtering `label_available_at <= cutoff` excludes that row, and the attempt has no chargeback label at that cutoff

#### Scenario: No chargeback
- **WHEN** an attempt has no chargeback
- **THEN** the table holds no chargeback row for it and no negative label is represented

### Requirement: Day-range runs
DP3 SHALL take a `start` and `end` UTC day, defaulting to yesterday and the `pipeline.lookbackDays` before it. A run SHALL be a pure function of the pinned Silver snapshots plus, for `dim_customer`, the versions stored on either side of its range, and SHALL overwrite only the feature rows with anchors in the range, the label rows of attempts started in the range or gaining a linked label available in it, and the `dim_customer` versions opened in the range, reading one longest window before it.

#### Scenario: Daily runs equal a backfill

- **WHEN** DP3 runs once per day over a range, and separately once over the whole range, on the same Silver
- **THEN** every gold table holds the same rows apart from `created`

#### Scenario: Late chargeback

- **WHEN** a chargeback for an attempt started on day D becomes available on day E and DP3 runs only E
- **THEN** the run rewrites the label rows of day D, including the chargeback row

### Requirement: Gold table layout
Feature and label tables SHALL be partitioned by day of `event_timestamp`, and `dim_customer` by month of `valid_from_ts`. Every gold table SHALL be created with hash write distribution and the lakehouse target file size. Gold needs no compaction, because every run rewrites whole partitions at the target size; nightly maintenance SHALL expire its snapshots and drop stale audit branches.

#### Scenario: One-month feature read

- **WHEN** a consumer reads one month of `feat_customer_daily`
- **THEN** Iceberg plans only that month's partitions
