## MODIFIED Requirements

### Requirement: Day-range runs
DP3 SHALL take a `start` and `end` UTC day, and without them run yesterday and the `pipeline.lookbackDays` days before it. A run SHALL be a pure function of the pinned Silver snapshots, plus, for `dim_customer`, the versions stored on either side of its range. It SHALL overwrite only:

- the label rows of attempts started in the range or on a day whose attempts gained a linked label available in it;
- the `dim_customer` versions opened in the range, continued from each customer's stored version open at the range start and closed by its first stored version after the range.

Every DP3 commit SHALL record the Silver snapshots it read and its range. Re-running a range SHALL change nothing, a backfill SHALL be the same job over a longer range, and a sequence of daily runs SHALL build the same tables as one backfill over their days.

#### Scenario: Daily runs equal a backfill

- **WHEN** DP3 runs once per day over a range, and separately once over the whole range, on the same Silver
- **THEN** every gold table DP3 writes holds the same rows apart from `created`

#### Scenario: Late chargeback

- **WHEN** a chargeback for an attempt started on day D becomes available on day E and DP3 runs only E
- **THEN** the run rewrites the label rows of day D, including the chargeback row

### Requirement: Gold table layout
Feature and label tables SHALL be partitioned by day of `event_timestamp`, and `dim_customer` by month of `valid_from_ts`. Every gold table SHALL be created with hash write distribution and the lakehouse target file size. DP3 tables need no compaction, because every run rewrites whole partitions at the target size. The streaming feature journal tables SHALL be compacted by nightly maintenance. Nightly maintenance SHALL expire snapshots of every gold table and drop stale audit branches.

#### Scenario: One-month feature read

- **WHEN** a consumer reads one month of the customer feature journal
- **THEN** Iceberg plans only that month's partitions

#### Scenario: Journal compaction

- **WHEN** nightly maintenance runs after a day of streaming commits
- **THEN** that day's journal partition is rewritten toward the target file size

## REMOVED Requirements

### Requirement: Daily-anchored history features
**Reason**: The 7d and 30d quantities are continuous `fraud-snapshot-v3` windows computed by the streaming job and stored in its journal tables. Spark no longer computes features.
**Migration**: Read the customer and payment-method feature journal tables or the Feast stream views.
