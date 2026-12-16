# feature-store Specification

## Purpose
Serve the fraud features from one Feast project. It covers the online store for Go Fraud's decision-time reads and the offline store over the gold Iceberg tables for point-in-time training data, with natural keys, a TTL per view and versioned feature services, so training and serving request the same features with the same meaning.

## Requirements

### Requirement: Persistent feature registry
The feature store SHALL have one Feast project, with a registry that persists in object storage across restarts. A deploy-time apply step SHALL first create any missing stream feature tables, then write the registry from the repository definitions. The stream writer and the feature server SHALL only read the registry. Materialization SHALL record its intervals in the same registry.

#### Scenario: Server restart after materialization

- **WHEN** the feature server restarts after a materialization run
- **THEN** it serves the same feature services, and the next materialization overlaps the previous end by the configured lookback plus one day

### Requirement: Natural-key entities
Feature views SHALL join on natural, integration-scoped keys:

- `integration_id` with `customer_id` for customer views;
- `integration_id` with `payment_method_fingerprint` for payment-method views.

These are modelled as separate single-key entities. No view or store SHALL use a synthetic, concatenated or epoch-scoped entity key.

#### Scenario: Same customer ID in two integrations

- **WHEN** integrations A and B both have a customer `c` with different histories
- **THEN** online and offline lookups for (A, `c`) and (B, `c`) return each integration's own values

### Requirement: Feature views and TTLs
The project SHALL define customer and payment-method daily views over the DP3 daily feature tables, and customer and payment-method stream views whose offline history is the stream tables for the configured epochs and whose online values come from the streaming job. Each SHALL declare a TTL of its longest window plus the documented anchor and delivery delay: 31 days 12 hours for daily and 24 hours 5 minutes for stream views. A row older than `t − ttl` SHALL be unknown at time `t`.

#### Scenario: Dormant customer

- **WHEN** a customer's latest daily row is the all-zero row, written 40 days before `t`
- **THEN** the daily customer features are null at `t`

#### Scenario: Active customer with a stable 30-day count

- **WHEN** a customer's newest attempt entered the 30-day window 25 days before `t`
- **THEN** a row within the TTL exists, and its values are returned

#### Scenario: Stream history and live epochs

- **WHEN** an entity has history-epoch rows up to the end of the dataset and live-epoch rows afterwards, and both epochs are configured
- **THEN** retrieval at any `t` returns the latest row at or before `t` from either epoch, and rows of an unconfigured epoch are never returned

### Requirement: Versioned feature service
One versioned feature service, `payment_risk_v1`, SHALL name exactly the model inputs: the customer and payment-method daily and stream features, plus request_features. Training and Go Fraud SHALL both request it. The stream views SHALL be served only where the live streaming job and the online push job run. Changing the model inputs SHALL create a new service version rather than editing the existing one.

#### Scenario: A model needs another feature

- **WHEN** a later model uses an additional feature
- **THEN** `payment_risk_v2` is added, and `payment_risk_v1` keeps its feature list

### Requirement: Point-in-time offline retrieval
The offline store SHALL read Gold Iceberg through local Spark SQL. For each entity row at time `t`, retrieval SHALL return the latest row of each requested view with `event_timestamp <= t` within its TTL, ties resolving to the greatest `created`, and SHALL NOT exclude rows because `created` is later than `t`. Stream rows SHALL become visible one microsecond after their online write time. Training retrieval SHALL request `payment_risk_v1` with `full_feature_names=True`.

#### Scenario: Daily row on the scored attempt's day

- **WHEN** an entity row has time `t` on day D, and the daily table has rows at D 00:00 and D+1 00:00
- **THEN** retrieval returns the D 00:00 row

#### Scenario: Historical example after a later DP3 run

- **WHEN** a DP3 run committed after `t` recomputed the row, so `created` is later than `t`
- **THEN** retrieval still returns the latest row with `event_timestamp <= t`

#### Scenario: Snapshot at the scored attempt's start

- **WHEN** a stream snapshot written at exactly the scored attempt's `started_at` already counts that attempt
- **THEN** retrieval at that `started_at` returns the previous snapshot, and a daily row anchored at exactly that instant is returned

#### Scenario: Label not yet available

- **WHEN** a simulation-truth label's `label_available_at` is after the cutoff
- **THEN** that attempt has no entity row

#### Scenario: Training entity rows
- **WHEN** `fraud_feast.training.entity_rows(spark, start, end, cutoff)` is called
- **THEN** it returns one row per lifecycle-valid Silver attempt whose simulation-truth label has `label_available_at <= cutoff`, with its request context, `event_timestamp` equal to the attempt's start and `label` as the training label

### Requirement: Streaming feature writer
One feature-writer Deployment SHALL consume the v2 journal with read-committed isolation. Each batch SHALL first push every row to the online store by natural keys, with `event_timestamp` at the online write time plus one microsecond and `created` at the Kafka record time. Rows SHALL then be buffered until five minutes or 100,000 rows and appended once per Iceberg table with the exclusive Kafka offsets in the same transaction, which SHALL be the only recovery source.

#### Scenario: Crash between online push and offline commit

- **WHEN** a batch is pushed online and a crash interrupts its Iceberg commits
- **THEN** restart re-pushes from the Iceberg offsets without replacing newer online values or duplicating committed table rows

#### Scenario: Idle writer flushes buffered rows

- **WHEN** traffic stops before the row-count threshold and five minutes elapse
- **THEN** the buffered rows and their offsets commit to Iceberg

#### Scenario: Writer recovery and failure
- **WHEN** the writer restarts, receives an invalid record, or an Iceberg commit fails
- **THEN** it resumes from the minimum Iceberg offsets skipping committed records, stops without committing on the invalid record, and on `CommitFailedException` refreshes and retries up to four attempts

#### Scenario: Redelivery
- **WHEN** a journal record is redelivered
- **THEN** Redis keeps the newer value, and each stream view's always-set epoch field, outside the model inputs, makes unknown coverage replace old-epoch counts

### Requirement: Stream online recovery
Redis stream recovery SHALL materialize the last STREAM_TTL from the stream batch sources through the existing materialization entrypoint with --stream-recovery. The writer SHALL have only live and history modes.

#### Scenario: Rebuild after an online store loss

- **WHEN** the online store is emptied and stream recovery materialization runs
- **THEN** the newest stream rows within STREAM_TTL are written from the batch sources

### Requirement: Stream history by replay through the streaming job
Short-window history SHALL be produced only by the streaming job itself, replaying Bronze payment events in logical-clock mode into isolated topics under a history epoch distinct from every live epoch. Replay SHALL run in month-sized units in order from empty state with one day of lead-in, stop at the first failed unit, and remove each unit's deployment and topics whether it succeeds or fails. Training SHALL wait until the entire replay completes and passes its gates.

#### Scenario: Month rerun

- **WHEN** one month of history is replayed again on the same Bronze
- **THEN** that month's stream rows are equal to before, and no other month changes

#### Scenario: Encoding fault

- **WHEN** the seed writes an event that the streaming job cannot decode
- **THEN** the unit fails and its range must be rerun before training

#### Scenario: Replay ordering
- **WHEN** a unit runs
- **THEN** input and clock topics have one partition, clock controls carry an ordered sequence with exclusive input-offset barriers, a missing, regressing or oversized barrier fails the replay, and Flink reaches FINISHED before the writer starts

#### Scenario: Replay writes
- **WHEN** a unit's tables are written
- **THEN** each table first deletes its history-epoch rows in [start, end), then appends buffered batches in separate commits through the shared refresh and retry helper, and rerunning a month replaces the same range without duplicates

#### Scenario: Replay gate
- **WHEN** a unit completes
- **THEN** it requires zero decode rejects, a completed seed and a FINISHED bounded job that consumed all seeded input and clock records, and other rejects are reported without gating

### Requirement: Materialization with overlap and an online check
Materialization SHALL call `store.materialize(start, now)` for each daily view with `skip_dedup` and latest-row selection. Start SHALL default to the registry's last end minus (`pipeline.lookbackDays` + 1) days, or now minus TTL on the first run, unless a since day overrides it. There SHALL be no state file or full-refresh fallback, and stream views SHALL NOT be materialized offline. A validation stage SHALL fail when sampled newest online values or timestamps differ from offline rows.

#### Scenario: Lookback day rewritten

- **WHEN** DP3 rewrites an anchor within its lookback before the previous end
- **THEN** the overlap loads the changed row and the online check reads it back

#### Scenario: Explicit since after backfill

- **WHEN** materialization runs with since equal to an old backfill start
- **THEN** it reads through now and writes each entity's latest row, preserving newer values

#### Scenario: DP3 removes an entity's last row

- **WHEN** DP3 deletes every row of an entity
- **THEN** its previous online value may persist until TTL

### Requirement: Online feature serving
A feature server SHALL serve `get-online-features` for the feature services, in-cluster, to Go Fraud. One request carrying the integration, customer and payment-method keys and request-context fields SHALL return every view of the service, with each view's event timestamp.

#### Scenario: One lookup for all views

- **WHEN** Go Fraud requests `payment_risk_v1` for one (integration, customer, payment method)
- **THEN** one response carries the daily and stream values and their event timestamps for both entities

### Requirement: Shared request feature transformation
The project SHALL define `request_context` as a RequestSource and a pure Python on-demand `request_features` view that outputs `amount_minor`, both account ages, `ip_shipping_country_mismatch`, `item_count`, `has_device`, `customer_amount_to_30d_avg`, `payment_method_amount_to_30d_avg` and `scored_hour_utc`. `payment_risk_v1` SHALL include this view. Go SHALL send raw request values and SHALL NOT compute model request features; rules SHALL keep their own logic.

#### Scenario: Same request online and offline

- **WHEN** identical request values are passed through historical retrieval and the feature server
- **THEN** request_features outputs are identical, including nullable mismatch and boolean false

#### Scenario: Request feature derivation
- **WHEN** the view is evaluated
- **THEN** each ratio is the request amount over the daily view's `amount_sum_minor_30d` per `attempt_count_30d`, null when either is null or zero, and Go also nulls it when that daily view is unavailable

#### Scenario: Ages and flags
- **WHEN** account creation or country is absent
- **THEN** the age is null, mismatch is null when either country is absent, the hour is the UTC hour of `scored_at`, and `has_device` reflects fingerprint presence
