# data-pipeline-orchestration Specification

## Purpose
Coordinate finite data-pipeline stages through the shared cluster execution services with observable dependencies, bounded failures and independently recoverable evidence publication.

## Requirements

### Requirement: Operator-managed Spark stages
Argo SHALL create and watch a `spark.apache.org/v1` SparkApplication for each Spark stage attempt, owned by the workflow so that it is removed with it, and the platform-owned Spark Operator SHALL manage driver and executor lifecycle with restarts disabled. Native discovery and ClickHouse SQL checks SHALL run as one finite stage on the server-matched ingestion runtime, and publication on the thin metadata image. A stage SHALL succeed only on a successful terminal application status.

#### Scenario: Stage fails or times out

- **WHEN** a SparkApplication fails or its stage exceeds its deadline
- **THEN** its Argo stage fails with application diagnostics and its driver and executors are removed

### Requirement: Scoped workload configuration
Pipeline stages SHALL use centrally supplied endpoints, explicit resource budgets and separate scoped workflow, data and metadata identities. Secrets SHALL be supplied externally and excluded from manifests, reports and logs. Consumer resources SHALL NOT install shared controllers.

#### Scenario: Missing workload prerequisite

- **WHEN** a required permission, credential or service endpoint is unavailable
- **THEN** preflight identifies the missing prerequisite and the run does not claim successful ingestion or platform readiness

### Requirement: Native metadata workflow execution
The checks stage SHALL run native OpenMetadata discovery for the run's tables followed by the test suite derived from the contracts, from the server-matched runtime. Process success SHALL NOT imply passing data quality: the stage SHALL succeed only when every expected test for the run reports Success. Credentials and permissions SHALL remain scoped to actual operations.

#### Scenario: Native job succeeds with a failed test

- **WHEN** the native test container exits successfully but a required result is Failed, Aborted or absent
- **THEN** the checks stage fails with that result

### Requirement: Shared metadata connections
Pipeline-specific discovery and native check execution SHALL consume centrally managed connector configuration while retaining their own run context and ordering. Scheduled service discovery SHALL NOT substitute for candidate-specific pipeline checks or mutate their native quality definitions or results.

#### Scenario: Discover a newly created pipeline table
- **WHEN** ingestion creates candidate tables before scheduled discovery runs
- **THEN** the pipeline explicitly discovers them through the shared connection before executing its checks

### Requirement: Write-audit-publish pipeline workflows
`dp1-bronze` and `dp-pipeline` SHALL write through write-audit-publish: Spark writes to an `audit-<workflow>` Iceberg branch, contract SQL checks run against its heads, and a publish stage fast-forwards each table's main branch only after every check of its layer succeeds. The marts use `__staging` tables in the same role, and other pipelines SHALL read main. OpenMetadata publication SHALL be the exit handler and record the outcome.

#### Scenario: Inspect a workflow

- **WHEN** a user opens a DP1 or `dp-pipeline` run
- **THEN** they see its stages, its input (dataset version, Kafka offsets or day range), its committed snapshots, its check outcome and its publication outcome

#### Scenario: Checks fail before publication

- **WHEN** a check fails on the audit branch
- **THEN** main is unchanged, the branch is kept for diagnosis, downstream pipelines keep reading the previous published data, and the workflow fails while publication still records the failed run

### Requirement: Single-level retry and writer serialization
Each stage SHALL have one bounded Argo retry policy for execution errors only; nested retries and retries of failed data checks SHALL NOT be used. Spark stage retries SHALL be safe: overwrites are idempotent, failed Kafka appends commit nothing, and a table rewritten in several commits has its audit branch reset to main before a retry. Each workflow SHALL hold a mutex so only one writer per pipeline runs, and cancelling a workflow SHALL remove its SparkApplications.

#### Scenario: Retry after transient driver failure

- **WHEN** Argo retries a Spark stage after an execution error
- **THEN** the retry produces the same Bronze or Silver content as a single successful attempt

#### Scenario: Delete or hard-terminate an active workflow

- **WHEN** a user requests deletion or hard termination of a running Workflow in `data`
- **THEN** Kubernetes rejects the request with guidance to use graceful stop

#### Scenario: Workflow admission guard
- **WHEN** a Workflow in `data` is deleted before reaching Succeeded, Failed or Error, or set to `spec.shutdown: Terminate` while neither Pending nor terminal
- **THEN** the platform-owned native admission policy rejects it, and Workflows in other namespaces are unaffected

### Requirement: Readable workflow graph
The DP1 workflow SHALL show its Spark, checks, publish-tables and publish stages, and `dp-pipeline` SHALL show its silver, check-silver, publish-silver, gold, marts, check-gold, publish-gold, publish-marts and profile stages, each with direct dependencies and readable names. The benchmarks and lakehouse maintenance SHALL be separate on-demand workflow templates. Metadata API call details SHALL remain in stage logs.

#### Scenario: Inspect the stage graph

- **WHEN** a user opens a normal DP1 or `dp-pipeline` run
- **THEN** the graph shows those stages without select, discover, readback or accept nodes

### Requirement: Pipeline inputs
A DP1 submission SHALL select either a historical dataset version, by source root and version parameters with chart defaults selecting v18, or the Kafka source. Silver, Gold and the marts SHALL run as one `dp-pipeline` workflow over a `start` and `end` UTC day. A daily schedule SHALL run DP1 from Kafka and then `dp-pipeline`, suspended by default in every environment. A `dp-backfill` workflow SHALL run `dp-pipeline` month by month over a range, in date order.

#### Scenario: Ingest a dataset version

- **WHEN** a DP1 historical submission names a dataset version
- **THEN** all stages use that version's manifest

#### Scenario: Manual pipeline submission

- **WHEN** a user submits `dp-pipeline` without parameters
- **THEN** it covers yesterday and the lookback days before it

#### Scenario: Backfill stops at a failed month

- **WHEN** one month of a backfill fails
- **THEN** the later months do not run, and a new backfill from that month resumes

#### Scenario: Default schedule

- **WHEN** the charts are rendered with default values
- **THEN** the daily schedule exists but is suspended

### Requirement: Catalog registration and discovery
The data-pipelines application SHALL own the OpenMetadata connector configuration, its ExternalSecrets and the service registration. A PostSync register job SHALL create the OpenMetadata services on each deploy. Every checks run SHALL ingest the ClickHouse tables before its native tests. Kafka topics SHALL be ingested by the on-demand `metadata-discovery` WorkflowTemplate, not by a schedule. Registration SHALL NOT import contracts or data products.

#### Scenario: Deploy registers services
- **WHEN** data-pipelines syncs
- **THEN** the register job creates or updates the OpenMetadata services, and no discovery CronWorkflow exists

### Requirement: One pipeline workflow for Silver, Gold and the marts
`dp-pipeline` SHALL run Silver, Gold and the marts over a `start` and `end` UTC day range using write-audit-publish. Silver SHALL be published first; Gold and the marts SHALL then build from it independently of each other. The mart build, the Gold and mart checks and mart profiling SHALL hold one ClickHouse mutex. No reader SHALL see output before its checks pass, an exit handler SHALL publish the outcome, and stages SHALL retry only on execution errors.

#### Scenario: Inspect a pipeline run

- **WHEN** a user opens a `dp-pipeline` run
- **THEN** they see the Silver stages, then the Gold and mart branches side by side, with the range and the publication outcome

#### Scenario: Mart build fails

- **WHEN** the mart build fails
- **THEN** the mart checks do not run, the live marts keep their previous days, Gold still publishes if its checks pass, and the workflow fails

#### Scenario: Gold check fails

- **WHEN** a gold contract rule fails on the audit branch
- **THEN** Gold `main` is unchanged, the branch remains for diagnosis, the marts still publish if their checks pass, and the workflow fails

#### Scenario: Stage order
- **WHEN** `dp-pipeline` runs
- **THEN** Silver is written to the run's audit branch, tested and fast-forwarded, then Gold is written, tested and fast-forwarded while the marts are built into staging, tested, published and profiled

### Requirement: Pipeline writer serialization
The `pipeline` template SHALL hold one writer mutex, so the daily run, manual runs and every backfill month serialize wherever the template is referenced. Gold's Spark and the marts stage SHALL read published Silver: the snapshots the run itself published, or `main` when its Silver stage was skipped. A backfill SHALL run its months in date order, one at a time, because `dim_customer` continues each range from the versions stored before it.

#### Scenario: Daily run during a backfill

- **WHEN** the daily schedule fires while a backfill month runs
- **THEN** the daily pipeline waits for that month to finish

### Requirement: On-demand warehouse benchmark
The warehouse indexing benchmark SHALL be a separate on-demand workflow template with a single stage. It SHALL hold the pipeline writer mutex, so it does not measure the marts while they are rebuilt.

#### Scenario: Benchmark during a DP3 run

- **WHEN** the benchmark is submitted while `dp-pipeline` runs
- **THEN** it waits for the pipeline run to finish

### Requirement: Skip unchanged stages
Every Silver and Gold commit and `marts.build_info` SHALL record the day range, input snapshot IDs and code version. Before each of Silver, Gold and the marts, a plan step SHALL compare these with the range, current inputs and code, and when every table matches SHALL skip the stage's build, checks and publish. Output without a recorded code version SHALL never match, and a run without an explicit range SHALL never skip Silver or Gold.

#### Scenario: Re-run after the marts failed

- **WHEN** a range is re-run with the same image after its Silver and Gold were published and its mart build failed
- **THEN** Silver and Gold are skipped and only the marts are built, checked and published

#### Scenario: New code

- **WHEN** a range is re-run after a new batch image is released
- **THEN** no stage is skipped

### Requirement: Feature materialization workflow
Materialization SHALL run as the Argo workflow `feast-materialize`: an ingest stage that materializes the daily views with overlap in one local Spark container, then a verify stage that checks them online. It SHALL take an optional since day, publish its outcome in an exit handler, hold the pipeline writer mutex, run after DP3's daily schedule or on its own after a backfill, render only where the feature store is enabled, and retry only on execution errors.

#### Scenario: Daily run after DP3

- **WHEN** the daily schedule starts `feast-materialize` after `dp-daily`
- **THEN** its graph shows the materialize and verify stages and the publication

#### Scenario: Submitted during a DP3 run

- **WHEN** `feast-materialize` starts while `dp-pipeline` runs
- **THEN** it waits for DP3 to finish

### Requirement: Stream history workflow
The stream history SHALL run as the on-demand Argo workflow `stream-history`, with optional start and end days. For each month in order it SHALL seed isolated topics, await FINISHED on a bounded run-scoped streaming deployment, then replace each table's history-epoch unit with a range delete and batch commits. Training SHALL NOT run during a replay. An exit handler SHALL delete the deployment and topics and publish each unit's outcome. Runs SHALL hold their own mutex and SHALL NOT be scheduled.

#### Scenario: Replay stage fails

- **WHEN** the replay of one month fails
- **THEN** the exit handler deletes its deployment and topics, later months do not start, and a new run from that month resumes
