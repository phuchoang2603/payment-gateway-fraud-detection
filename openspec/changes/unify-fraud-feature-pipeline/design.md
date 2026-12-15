# Design

## Context

See proposal.md - Why. Current state that shapes the approach:

- **Feature job.** `src/data-pipeline/streaming/jvm` is a Flink 2.3.0 DataStream job with Kafka connector 5.1.0-2.3 and RocksDB state. Its aggregation is a keyed process function with manual window state, not Flink window operators. It already has an event-time path, the `logical` branch used by history replay. Live uses processing-time timers and `noWatermarks()`. The job reads only `AttemptStarted`.
- **Bronze.** Bronze stores decoded business columns, not the original protobuf bytes, because the historical inputs are Parquet. DP1 Kafka mode records the Kafka offsets it ingested. Silver records the Bronze snapshots it read.
- **Feature writer.** `feast/fraud_feast/stream_writer.py` pushes to Redis. It also writes the offline stream tables with offsets in Iceberg table properties and has a history mode.
- **Spark daily features.** DP3 computes the 7d/30d daily tables that Feast serves through `SparkSource` daily views.
- **Workflows.** `dp-daily` and `feast-materialize-daily` are suspended on dev.
- **Model.** No model has been trained on the current features.
- **Version.** `iceberg-flink-runtime-2.3` 1.12.0 exists on Maven Central for this Flink version.

## Goals / Non-Goals

**Goals:**
- One aggregation implementation, used unchanged for live and historical input.
- Long windows covered from the first live record after a rebuild.
- The offline journal written by the job itself, so the Python writer is online-only.

**Non-Goals:**
- Changing Bronze, Silver, labels, `dim_customer` or the marts, beyond removing the feature tables.
- Any change to LLM, RAG or agent components.
- Changing the online store technology. Redis via Feast stays.

## Decisions

### Event time everywhere, from the existing logical branch
The processing-time branch in `Aggregate`, `Deduplicate` and `StreamJob` is deleted, so the logical (event-time) branch becomes the job. The clock-topic source and `ObserveSource` go too, because time comes from record event times.

The watermark generator advances only on live Kafka events. Recorded Silver history never moves it, so the whole history phase stays buffered in keyed state and each operator applies it in `(available_at, event_id)` order once the clock moves; the result does not depend on read order. Released history is stepped through one hour of event time per watermark emission, from the history start, so checkpoints complete between steps; releasing it in one jump blocked checkpoints until they expired. The clock moves when the first live event arrives or after a ten-minute quiet period with no input, and follows processing time on idleness once live. An earlier version let history advance the clock with a two-day lag; on dev three replays of the same Silver snapshot then differed, because read timing made some events late.

*Alternative:* keep processing time live and event time for history. Rejected: replay could never equal live, which is today's documented gap.

### History through a HybridSource, not separate replays
- **Phase 1:** a bounded `IcebergSource` reads `silver.payment_events` for event types the job uses, from the history start to the pinned snapshot. Read order does not matter, because history is buffered until the history phase ends.
- **Phase 2:** a `KafkaSource` starts at fixed per-partition offsets.

A small adapter maps Silver rows into the job's internal event, beside the existing protobuf decoder. Overlap at the switch is absorbed by event-identity deduplication.

`feature-backfill` derives the offsets from the pinned Silver snapshot's Bronze snapshot summary. When that Silver contains no Kafka-sourced Bronze, the offsets are earliest. Normal redeploys keep state through savepoints and never re-read history.

*Alternative:* a separate bounded run, then live from empty state. Rejected: live 30-day windows would have no coverage for 30 days after every rebuild.

*Alternative:* bootstrap live state from a savepoint of the bounded run. Rejected: Flink cannot savepoint a finished job.

### Outcomes in the same keyed state
Outcome events, succeeded and declined with their decline source, are keyed by the attempt's customer and payment method. To route an outcome, the job needs the attempt's keys. A small attempt-keyed state holds them for the 30-day window plus the horizon, and forwards each outcome to both scopes.

Exact distinct counts use `MapState` with event-time expiry, which matches the existing distinct-device implementation.

### Journal written by Flink to both Kafka and Iceberg
The existing Kafka transactional sink stays for the online path. An Iceberg sink appends to `gold.feat_customer_stream` and `gold.feat_payment_method_stream`. Both commit on the same checkpoint, through the Polaris REST catalog with the gateway principal and the job's RustFS web identity.

Nightly Spark maintenance compacts the journal tables.

*Alternative:* keep the Python offline writer. Rejected: it duplicates exactly-once bookkeeping (offset table properties, retry helper, flush thresholds) that the Iceberg sink provides.

### Online writer only pushes
The writer reads the Kafka journal read-committed, pushes with Feast `PushMode.ONLINE` and commits consumer offsets after each push. Feast's Redis store already skips rows older than the stored event timestamp, so redelivery cannot regress values. The writer's history mode, Iceberg path, Parquet path and watermark properties are deleted.

### Feast: two stream views, one service, incremental materialization
- **Views:** customer and payment method over the journal tables through the Spark offline store, TTL 30d12h.
- **Service:** `payment_risk_v2` replaces `payment_risk_v1`.
- **Materialization:** `materialize_incremental` over the stream views. It is the recovery and post-backfill path, and it keeps the course's incremental materialization capability.
- **Removed:** daily views, `DAILY_*`, Spark daily materialize code and the stream-recovery flag.

### One contract, generated constants
`contracts/features/fraud-snapshot-v3.yaml` and its examples JSON are the source. A codegen script generates:
- Java window and field constants plus the definition hash;
- the Go field list for `src/payment-gateway/fraud`;
- the Python field lists for Feast, training and risk serving.

The output is marked `linguist-generated`, and lint fails when it is stale. Java tests replay the examples JSON. `reference_v2.py`, `parity_fixture.py` and the Python conformance test are deleted.

### Protobuf package
Journal messages move to a `features.v3` package. The `features.v2` package and its generated code are removed.

## Risks / Trade-offs

- [The Iceberg sink or source misbehaves on Flink 2.3 with Polaris and RustFS] → Spike first (task 1). The Java AWS SDK path for web identity works for Spark on this cluster. Fallback: keep a minimal Python offline appender, recorded as a deviation.
- [30-day exact distinct state is too large for dev TaskManagers] → Measure state size during the dev backfill. Size the TaskManager from `kubectl top`. Switching to approximate counts would need a new contract version.
- [Idle-time watermark advance makes a later live event too late where a recorded replay would accept it] → The bound is the idle interval. The recorded-day comparison reports any difference with its cause.
- [Buffering the whole history window in state] → History is held in RocksDB until the history phase ends; size the TaskManager disk for the history window. The dev backfill holds about 60 thousand attempts.
- [Retraining is required] → No model depends on the old features. `ml-training` retrains on `payment_risk_v2` after the backfill.

## Spike results

A local Testcontainers run (RustFS 1.0.6, the Iceberg REST fixture and Kafka, Flink MiniCluster) passed with `iceberg-flink-runtime-2.3` 1.12.0. It showed 1000 rows appended exactly once across an injected failure and restart, a bounded `IcebergSource`, and a `HybridSource` switching to Kafka at a fixed offset. The job needs the shaded Hadoop client (`hadoop-client-api`/`-runtime`), and Flink's `flink-connector-files` and table runtime from the distribution, plus the JDK `--add-opens` flags the Flink image already sets. On dev, `fraud-streaming` runs as the `flink` service account with the Iceberg sinks `lakehouse.gold.feat_customer_stream` and `lakehouse.gold.feat_payment_method_stream`; its JobManager log on 2026-12-15 shows checkpoints 521 to 523 completing, and `feature-backfill-b2lwj` finished `Succeeded` at 13:07 UTC, so the Polaris OAuth client and the RustFS web identity work for it (task 1.3).

## Migration Plan

1. **Spike:** add `iceberg-flink-runtime-2.3`. Prove a bounded Silver read, an exactly-once Iceberg append through Polaris, and a HybridSource switch at fixed offsets on dev.
2. **Contract, codegen, protobuf:** land v3, the codegen and the `features.v3` package. Java tests run against the v3 examples.
3. **Job:** event-time job with outcomes, long windows, the HybridSource and the Iceberg sink. Delete the processing-time code and clock topics.
4. **Writer and Feast:** writer reduced to online push, Feast views and service switched, materialization made incremental.
5. **Spark and workflows:**
   - remove the DP3 feature code and daily tables;
   - delete `stream-history.yaml`;
   - add `feature-backfill`;
   - add journal compaction to maintenance.
6. **Consumers:** switch ML training, Go Fraud and risk serving to `payment_risk_v2` and the generated field lists.
7. **Dev rollout:**
   - drop the old journal topics, stream and daily tables, and the v2 registry entries;
   - run `feature-backfill` 31 days back;
   - run the recorded-day comparison;
   - retrain.

   Prod is never applied.

Rollback is a revert plus a backfill. There is no compatibility path to the v2 features.

## Open Questions

- The idle interval for watermark advancement on live input (start at 30 seconds). It can be tuned without changing the specs.
