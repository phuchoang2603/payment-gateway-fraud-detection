## 1. Spike: Iceberg in the Flink job

- [x] 1.1 Add `org.apache.iceberg:iceberg-flink-runtime-2.3:1.12.0` and the Iceberg AWS bundle to `src/data-pipeline/streaming/jvm/pom.xml`, with the Polaris REST catalog configured from the existing `ICEBERG_*` environment.
- [x] 1.2 Locally (Testcontainers: RustFS, the Iceberg REST fixture and Kafka), prove in one job run:
  - a bounded `IcebergSource` read;
  - an exactly-once append across an injected failure and restart;
  - a `HybridSource` switch to Kafka at fixed per-partition offsets.

  Record the results in the change. Stop and revise design.md if any part fails.
- [x] 1.3 On dev, confirm the job's `flink` identity can commit through Polaris (OAuth client credentials) and read and write `lakehouse/` on RustFS with web identity.

## 2. Contract, codegen and protobuf

- [x] 2.1 Write `contracts/features/fraud-snapshot-v3.yaml` with the v3 windows, quantities, time rules and definition hash. Write `fraud-snapshot-v3.examples.json` with every case the `v3 conformance examples` requirement lists.
- [x] 2.2 Add `contracts/features/v3/features.proto` (`features.v3` journal messages). Generate its code through `scripts/codegen-proto.py`.
- [x] 2.3 Add a feature-contract codegen step in `scripts/` that emits the Java window/field constants and definition hash, the Go field list for `src/payment-gateway/fraud` and the Python field lists. Mark the output `linguist-generated` in `.gitattributes`, and make `scripts/lint.sh` fail when it is stale.
- [x] 2.4 Delete:
  - `contracts/features/fraud-snapshot-v2.*`, `fraud-history-batch-v1.*` and `contracts/features/v2/`
  - their generated code (`fraud_feast/contracts/features/v2`, `fraud_streaming/contracts.*`)
  - `src/data-pipeline/features/reference_v2.py`
  - `streaming/jvm/parity_fixture.py`
  - `streaming/tests/test_reference_conformance.py`

## 3. Event-time feature job

- [x] 3.1 Make the event-time path the only path:
  - delete the processing-time branches and the `logical` flag in `Aggregate.java`, `Deduplicate.java` and `StreamJob.java`;
  - delete `ObserveSource.java` and the clock-topic source;
  - add the idle-advancing watermark generator.
- [x] 3.2 Decode outcome events. Add the attempt-keyed routing state. Implement the 7d/30d quantities and distinct sets with event-time expiry, plus the unmatched-outcome counter.
- [x] 3.3 Add the Silver row adapter and the `HybridSource`: an Iceberg history phase bounded by a configured snapshot, then Kafka at configured offsets.
- [x] 3.4 Add the Iceberg journal sink for `gold.feat_customer_stream` and `gold.feat_payment_method_stream` beside the Kafka journal, on the `features.v3` messages. Rename the dead-letter topic to `fraud.feature-rejects.v3`.
- [x] 3.5 Replace the Java parity tests with tests that replay `fraud-snapshot-v3.examples.json`. Keep the Kafka pipeline and restart tests on v3. Run `bash scripts/check.sh jvm`.

## 4. Writer and Feast

- [x] 4.1 Reduce `fraud_feast/stream_writer.py` to the online pusher: v3 journal, read-committed, push, then commit offsets. Delete:
  - its Iceberg, Parquet, history and offset-property code
  - `fraud_feast/history.py`
  - the matching tests
- [x] 4.2 In `fraud_feast/repo.py`, define the two stream views over the journal tables (TTL 30d12h) and `payment_risk_v2`. Delete the daily views, `DAILY_*`, `SparkSource` daily sources and `payment_risk_v1`.
- [x] 4.3 Rewrite `fraud_feast/materialize.py` as `materialize_incremental` over the stream views with an optional since day and the online verify stage. Delete the daily, skip-dedup and stream-recovery paths and `spark_jars.py` if unused.
- [x] 4.4 Run `bash scripts/check.sh python src/data-pipeline/feast`.

## 5. Spark, charts and workflows

- [x] 5.1 Delete `batch/gold/windows.py` and the 7d/30d code in `batch/gold/features.py`, keeping `dim_customer` and `label_attempt`. Drop the daily tables from the gold contracts in `contracts/data-products/gold-features`. Add journal compaction to `batch/maintenance.py`.
- [x] 5.2 Delete `infra/charts/data-pipelines/templates/stream-history.yaml`, the history values and the per-unit RBAC loop in `flink.yaml`. Render the live FlinkDeployment with topic arguments only; the job reads its run from the `fraud-streaming-run` ConfigMap.
- [x] 5.3 Add the `feature-backfill` WorkflowTemplate:
  - pin Silver under the pipeline mutex and derive offsets;
  - write the run to the `fraud-streaming-run` ConfigMap and delete the FlinkDeployment so Argo CD recreates it on the new run;
  - wait for the live phase;
  - prune the journal rows of other runs;
  - run `feast-materialize`;
  - publish in the exit handler.
- [x] 5.4 Update `feast-materialize` and its daily schedule in `templates/feast.yaml` for incremental journal materialization.
- [x] 5.5 Run `bash scripts/check.sh python src/data-pipeline/batch` and `scripts/render-diff.sh`, and confirm that only the intended resources change.

## 6. Consumers

- [x] 6.1 Switch these to `payment_risk_v2` and the generated field lists, and retrain-ready the training defaults:
  - `src/ml/risk_model` (dataset, training, notebook references)
  - `infra/charts/ml-training/files/*/payment-risk-training.yaml`
  - `src/llm/risk_serving`
  - `infra/charts/payment-gateway/values.yaml`
  - the Go Fraud feature client
- [x] 6.2 Run the affected Go and Python checks.

## 7. Docs and specs

- [x] 7.1 Update the existing pages that describe the replaced behavior. Keep the rubric rows true:
  - `docs/data/online.md`, `docs/data/offline.md`
  - `docs/ml/feature-store.md`
  - `docs/data/orchestration-governance.md`
  - the `docs/Home.md` rows for Flink jobs, Spark jobs and Feature store

## 8. Dev rollout and verification

- [x] 8.1 On dev, drop:
  - the v2 journal and reject topics;
  - the old stream and daily Iceberg tables;
  - the history topics;
  - the stale Feast registry entries.
- [x] 8.2 Deploy. Run `feature-backfill` with a start 31 days back. Confirm the job is live with complete 30-day coverage for active customers.
- [ ] 8.3 Run the recorded-day comparison: process one day of curated events with a fresh job and compare it with the live journal. Record the result and any differences with their causes.
- [ ] 8.4 Confirm that Go Fraud and risk serving read v3 values. Retrain on `payment_risk_v2`, and confirm `data-pipelines`, `ml-training` and `gateway-llm` are Synced/Healthy.
- [ ] 8.5 Run the `verify` skill: lint, tests, CI, images, deploy ref and cluster.
