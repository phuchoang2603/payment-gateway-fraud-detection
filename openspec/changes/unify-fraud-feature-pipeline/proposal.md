# Proposal

## Why

The fraud history features are computed by three implementations with different meanings, and none of them can reproduce what was served:
- Flink computes the 5m, 1h and 24h windows on processing time (`StreamJob.java:149` uses `noWatermarks()`; `Aggregate.java:204,222` and `Deduplicate.java:74` use processing-time timers).
- Spark computes the 7d and 30d windows anchored at UTC midnight (`gold/features.py:69`, `gold/windows.py:23`).
- `features/reference_v2.py` re-implements the short windows for tests.

Training history comes from a separate logical-clock replay: per-month FlinkDeployments fed through seeded Kafka and clock topics by `streaming/fraud_streaming/history.py`. The specs therefore have to state that replay "SHALL NOT claim to reproduce observed live snapshots". No trained model depends on the current features yet, so this is the cheapest point to make one event-time definition the only one.

## What Changes

- **BREAKING** A new feature contract, `fraud-snapshot-v3`, replaces `fraud-snapshot-v2` and `fraud-history-batch-v1`. It keeps their quantities: the attempt counts and distinct devices over 5m, 1h and 24h, and the attempt, amount, decision and distinct-entity quantities over 7d and 30d. All windows become continuous, event-time windows evaluated at the attempt's time. UTC-midnight anchors are gone.
- **BREAKING** The live Flink job runs in event time and computes all five windows, including the outcome-based 7d/30d quantities. It also consumes the attempt outcome events it does not read today. The processing-time code paths are removed.
- **BREAKING** History is produced by the same job and jar in a bounded run over a day range of `silver.payment_events`, read through the Iceberg source. The `stream-history` workflow, its seeded and clock topics, the per-unit FlinkDeployments and RBAC loop, and both `history.py` modules are removed.
- The Flink job writes the feature journal to Iceberg itself, exactly once and in the same checkpoint as its Kafka journal. The Python feature writer is reduced to the online push. Its Iceberg buffering, offset table properties and history mode are removed.
- **BREAKING** Spark no longer computes features. `gold.feat_customer_daily`, `gold.feat_payment_method_daily`, `gold/windows.py` and the 7d/30d code in `gold/features.py` are removed. Spark keeps Bronze, Silver, `dim_customer`, `label_attempt`, the marts and the benchmarks.
- **BREAKING** Feast has two stream views, customer and payment method, over the journal tables, and one feature service, `payment_risk_v2`. The daily views, their Spark source, the daily materialization path and `payment_risk_v1` are removed. Materialization becomes one incremental run of the stream views from the journal, used for online recovery and after a backfill.
- The contract's conformance examples become the only test oracle. `reference_v2.py` and the parity fixture generator are removed, and the Java, Go and Python field lists are generated from the contract.

Non-goals:
- LLM, RAG and agent fixes.
- Marts predicate deduplication.
- OpenMetadata check consolidation.
- The remaining audit items.

Each of these is a separate change. Every rubric capability listed in `docs/Home.md` remains satisfied: Spark jobs, Flink jobs, streaming features to online and offline stores, incremental materialization and TTL.

## Capabilities

### New Capabilities
- None.

### Modified Capabilities
- `fraud-feature-contracts`: one event-time definition, `fraud-snapshot-v3`, with continuous long windows replaces the v2 and batch v1 definitions; the history-epoch and idealized-replay distinctions are removed.
- `streaming-fraud-features`: live event time, long windows and outcome quantities, a bounded backfill mode of the same job, and Iceberg journal output.
- `feature-store`: stream-only views, `payment_risk_v2`, an online-only writer and incremental materialization from the journal, replacing daily views, history replay and stream recovery.
- `offline-feature-tables`: the daily-anchored feature tables are removed.
- `data-pipeline-orchestration`: the `stream-history` workflow is replaced by a `feature-backfill` workflow, and `feast-materialize` changes to journal-based incremental materialization.

## Impact

- **Code:**
  - `src/data-pipeline/streaming` (JVM job and Python package)
  - `src/data-pipeline/feast`
  - `src/data-pipeline/batch/batch/gold`
  - `src/data-pipeline/features`
  - `src/ml/risk_model` (feature service and field lists)
  - `src/payment-gateway/fraud` (generated feature names)
  - `src/llm/risk_serving` (feature service name)
- **Charts:** `infra/charts/data-pipelines` (`flink.yaml`, `stream-history.yaml` removed, `feast.yaml`, `pipeline.yaml`, values), `infra/charts/ml-training`.
- **Contracts:** `contracts/features` (v3 added, v2 and batch v1 removed), `contracts/data-products/gold-features`.
- **Dependencies:** adds `iceberg-flink-runtime` for the Flink version in use to the streaming job.
- **Data:** old journal topics, stream tables, daily tables and history epochs are dropped. Dev is rebuilt from scratch; prod is never applied.
