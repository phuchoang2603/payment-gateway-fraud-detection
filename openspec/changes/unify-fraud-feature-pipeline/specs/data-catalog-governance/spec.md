## MODIFIED Requirements

### Requirement: DP3 lineage
The catalog SHALL expose lineage through the DP3 pipelines:

- from `silver.attempts` and `silver.payment_events` to `gold.dim_customer`;
- from `silver.attempts` and `silver.labels` to `gold.label_attempt`;
- from `silver.attempts` and `silver.labels` to `marts.fact_payment_attempt`;
- from `marts.fact_payment_attempt` to `marts.fact_merchant_day`.

The pipeline execution SHALL identify the Silver snapshot IDs the run read.

#### Scenario: Trace a feature table

- **WHEN** a user inspects `gold.dim_customer` lineage
- **THEN** they can trace it through DP3 to `silver.attempts`, and from there through DP2 and DP1 to the historical source and Kafka topics

## REMOVED Requirements

### Requirement: Feature store lineage and status
**Reason**: The daily feature tables are removed, and the streaming job writes the stream tables directly from its journal. The requirement is restated as feature journal and stream table lineage.
**Migration**: Use "Feature journal and stream table lineage".

## ADDED Requirements

### Requirement: Feature journal and stream table lineage
The catalog SHALL show lineage from the streaming job to the feature journal topic and to `gold.feat_customer_stream` and `gold.feat_payment_method_stream`, and SHALL show the journal's `feature-writer` pipeline downstream. It SHALL also show lineage from those two stream tables into the `feast-materialize` pipeline. `feast-materialize` SHALL record each run's status, materialization windows, optional since, and the sample count. The online store is not a catalogued asset.

#### Scenario: Trace the journal downstream

- **WHEN** a user inspects the journal topic's lineage
- **THEN** they see `feature-writer` downstream, and the streaming job and `payments.events.v1` upstream

#### Scenario: Trace a stream feature table downstream

- **WHEN** a user inspects `gold.feat_customer_stream` lineage
- **THEN** they see the streaming job upstream and `feast-materialize` downstream, with its latest run's status and window
