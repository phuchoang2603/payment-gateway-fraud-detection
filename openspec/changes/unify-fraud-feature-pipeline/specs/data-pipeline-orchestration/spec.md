## ADDED Requirements

### Requirement: Journal materialization workflow
Materialization SHALL run as an Argo workflow, `feast-materialize`, with an ingest stage that incrementally materializes the stream views from the Iceberg journal in one local Spark container, and a verify stage that checks them online. It SHALL take an optional since day; end SHALL always be now. An exit handler SHALL publish the outcome. Stages SHALL retry only on execution errors, never on a failed check.

#### Scenario: Daily catch-up
- **WHEN** the suspended daily schedule is resumed and fires
- **THEN** `feast-materialize` runs from the registry's last end without a since day

#### Scenario: Run after a backfill

- **WHEN** `feature-backfill` reaches its materialization stage
- **THEN** `feast-materialize` runs with the backfill's start day and its graph shows the materialize and verify stages and the publication

#### Scenario: Online check fails

- **WHEN** the verify stage finds an online value different from its journal row
- **THEN** the workflow fails without retrying the check

### Requirement: Feature backfill workflow
An on-demand Argo workflow, `feature-backfill`, SHALL rebuild feature history from a given start day: under the pipeline writer mutex it SHALL pin published Silver and its recorded Kafka position, write that run to the feature job's run ConfigMap, restart the job on it from empty state, wait until the job reads live input, delete the journal rows of every other run, then run `feast-materialize` from the start day. An exit handler SHALL publish the outcome.

#### Scenario: Rebuild after a definition change
- **WHEN** `feature-backfill` runs with a start 31 days ago after a new definition is deployed
- **THEN** the journal holds only rows of the new definition, the job is live, and online values match the journal

#### Scenario: Submitted during a DP3 run
- **WHEN** `feature-backfill` starts while `dp-pipeline` runs
- **THEN** it waits for the pipeline to finish before pinning Silver

## REMOVED Requirements

### Requirement: Feature materialization workflow
**Reason**: Materialization now loads the stream views from the Iceberg journal; the daily views and their DP3 ordering are gone.
**Migration**: Use `feast-materialize`, which now materializes the stream views incrementally.

### Requirement: Stream history workflow
**Reason**: History is produced by the feature job processing curated events before live input. Per-month seeded replays are removed.
**Migration**: Use `feature-backfill`.
