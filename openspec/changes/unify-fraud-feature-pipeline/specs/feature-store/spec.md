## ADDED Requirements

### Requirement: Incremental materialization from the journal
Materialization SHALL load the stream views from the Iceberg journal into the online store incrementally, from the registry's last materialized end to now. An optional since day SHALL override the start. It SHALL keep newer online values. It SHALL be the recovery path after an online store loss and after a history rebuild. A validation stage SHALL sample the newest keys and fail when online values or event timestamps differ from their journal rows.

#### Scenario: Rebuild after an online store loss

- **WHEN** the online store is emptied and materialization runs with a since day 31 days ago
- **THEN** each entity's newest journal row within the TTL is online again and the validation passes

#### Scenario: Incremental run

- **WHEN** materialization runs twice in a row
- **THEN** the second run reads only journal rows after the first run's end

### Requirement: Online feature writer
One continuously running feature-writer Deployment and consumer group SHALL consume the v3 Kafka journal with read-committed isolation and push every row to the online store, keyed by natural keys, with `event_timestamp` equal to the snapshot anchor. It SHALL commit consumer-group offsets only after a batch is pushed. The online store SHALL keep a newer revision when an older one is redelivered. Invalid records SHALL stop consumption without committing. The writer SHALL NOT write offline tables.

#### Scenario: Crash after push before commit

- **WHEN** the writer crashes after pushing a batch and before committing its offsets
- **THEN** the batch is pushed again on restart without replacing newer online values

### Requirement: Point-in-time retrieval from the journal
The offline store SHALL read the Iceberg journal through Spark SQL in local mode with disk spill. For each entity row at time `t`, retrieval SHALL return the latest row of each requested view with `event_timestamp <= t` within its TTL, ties resolving to the greatest revision. A snapshot that counts the scored attempt SHALL NOT be returned at that attempt's start. Training SHALL request `payment_risk_v2` with `full_feature_names=True` through Arrow transfer.

#### Scenario: Snapshot at the scored attempt's start

- **WHEN** a snapshot that counts the scored attempt exists
- **THEN** retrieval at that attempt's start returns the previous snapshot

### Requirement: Training entity rows
Simulation-truth rows of the label table with `label_available_at <= cutoff` SHALL be usable directly through `fraud_feast.training.entity_rows(spark, start, end, cutoff)`, joined to lifecycle-valid Silver attempts and their attempt_started request context, one per attempt, with `event_timestamp` equal to the attempt's start and their `label` as the training label.

#### Scenario: Label not yet available

- **WHEN** a simulation-truth label's `label_available_at` is after the cutoff
- **THEN** that attempt has no entity row

### Requirement: Training set source fence
A training-set build SHALL record the snapshot of every source table before staging and SHALL write nothing when a source changed before the merge in a way that can change its rows. The feature journal MAY grow during a build by appends whose `event_timestamp` is at or after the window end; any other journal commit and any label-table change SHALL fail the build. A day without entity rows SHALL be skipped.

#### Scenario: Live journal appends during a build

- **WHEN** the streaming job appends journal rows timestamped after the window end while the build stages
- **THEN** the build merges its rows

#### Scenario: Journal rewritten during a build

- **WHEN** a backfill truncates or rewrites the journal, or appends rows inside the window, while the build stages
- **THEN** the build fails naming the journal table and writes nothing

### Requirement: Stream feature views and TTL
The project SHALL define two stored views, customer and payment method, each holding every `fraud-snapshot-v3` quantity of its scope, with offline history from the job's Iceberg journal and online values from its Kafka journal. Each view SHALL declare a TTL of 30 days plus 12 hours, the longest window plus the documented delivery margin, recorded in the feature-store documentation. A row older than `t − ttl` SHALL be unknown at `t`.

#### Scenario: Dormant customer

- **WHEN** a customer's latest row was written 40 days before `t`
- **THEN** the customer features are null at `t`

#### Scenario: Active customer with a stable 30-day count

- **WHEN** a customer's newest attempt entered the 30-day window 25 days before `t`
- **THEN** a row within the TTL exists, and its values are returned

## MODIFIED Requirements

### Requirement: Versioned feature service
One versioned feature service, `payment_risk_v2`, SHALL name exactly the model inputs: the customer and payment-method view features plus request_features. Training, Go Fraud and the risk scoring service SHALL all request it. Changing the model inputs SHALL create a new service version rather than editing the existing one.

#### Scenario: A model needs another feature

- **WHEN** a later model uses an additional feature
- **THEN** `payment_risk_v3` is added, and `payment_risk_v2` keeps its feature list

### Requirement: Persistent feature registry
The feature store SHALL have one Feast project, with a registry that persists in object storage across restarts. A deploy-time apply step SHALL write the registry from the repository definitions and remove registered objects they no longer define. The online writer and the feature server SHALL only read the registry. Materialization SHALL record its intervals in the same registry.

#### Scenario: Server restart after materialization

- **WHEN** the feature server restarts after a materialization run
- **THEN** it serves the same feature services, and the next materialization starts from the previous end

### Requirement: Online feature serving
A feature server SHALL serve `get-online-features` for the feature services, in-cluster, to Go Fraud. One request carrying the integration, customer and payment-method keys and request-context fields SHALL return every view of the service, with each view's event timestamp.

#### Scenario: One lookup for all views

- **WHEN** Go Fraud requests `payment_risk_v2` for one (integration, customer, payment method)
- **THEN** one response carries the customer and payment-method stream values, the request features and their event timestamps

### Requirement: Shared request feature transformation
The project SHALL define `request_context` as a RequestSource and a pure Python on-demand `request_features` view that outputs `amount_minor`, both account ages, `ip_shipping_country_mismatch`, `item_count`, `has_device`, `customer_amount_to_30d_avg`, `payment_method_amount_to_30d_avg` and `scored_hour_utc`. `payment_risk_v2` SHALL include this view. Go SHALL send raw request values and SHALL NOT compute model request features; rules SHALL keep their own logic.

#### Scenario: Same request online and offline

- **WHEN** identical request values are passed through historical retrieval and the feature server
- **THEN** request_features outputs are identical, including nullable mismatch and boolean false

#### Scenario: Request feature derivation
- **WHEN** the view is evaluated
- **THEN** each ratio is the request amount over the entity stream view's `amount_sum_minor_30d` per `attempt_count_30d`, null when either is null or zero, and Go also nulls it when that view is unavailable

#### Scenario: Ages and flags
- **WHEN** account creation or country is absent
- **THEN** the age is null, mismatch is null when either country is absent, the hour is the UTC hour of `scored_at`, and `has_device` reflects fingerprint presence

## REMOVED Requirements

### Requirement: Materialization with overlap and an online check
**Reason**: Daily-view materialization with DP3 lookback overlap is removed with the daily views.
**Migration**: Materialize the stream views incrementally from the journal.

### Requirement: Streaming feature writer
**Reason**: The writer no longer writes offline tables; the streaming job writes the Iceberg journal.
**Migration**: Read offline history from the journal tables.

### Requirement: Point-in-time offline retrieval
**Reason**: Daily rows and the online-write-time shift are gone; retrieval reads the Iceberg journal by anchor.
**Migration**: Request `payment_risk_v2`; the journal anchors replace daily anchors.

### Requirement: Feature views and TTLs
**Reason**: The daily views and history/live epochs are removed; two stream views hold every v3 quantity.
**Migration**: Read the customer and payment-method stream views.

### Requirement: Stream online recovery
**Reason**: Online recovery is the journal-based incremental materialization; the writer has no history mode.
**Migration**: Run `feast-materialize` with a since day.

### Requirement: Stream history by replay through the streaming job
**Reason**: History comes from the feature job processing curated events before live input, with the same event-time semantics. Seeded topics, clock topics, per-month units and the history writer are removed.
**Migration**: Use the `feature-backfill` workflow to rebuild history.
