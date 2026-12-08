# Feature store

Feast holds the fraud features in two stores: an online store (Redis) for decision-time lookups by Go Fraud, and an offline store for point-in-time training data. One feature service, `payment_risk_v2`, defines the features for both paths. The definitions and materialization progress live in Feast's SQL registry, the `feast-registry` Postgres database in `gateway-data`; ML training reads it from `gateway-ml` through a shared secret. Code: [`src/data-pipeline/feast`](../../src/data-pipeline/feast); definition: [`contracts/features/fraud-snapshot-v3.yaml`](../../contracts/features/fraud-snapshot-v3.yaml).

Every history feature has one engine: the Flink job computes the 5-minute, 1-hour, 24-hour, 7-day and 30-day windows in event time, for live traffic and for backfills from Silver. It writes one journal that feeds both stores.

```mermaid
flowchart LR
    kafka["payments.events.v1"] --> flink["Flink feature job"]
    silver[("Silver payment_events")] -->|"feature-backfill, bounded"| flink
    flink -->|"Kafka journal, exactly once"| journal["fraud.feature-updates.v3"]
    flink -->|"Iceberg sink, same checkpoint"| stream[("gold.feat_*_stream")]
    journal -->|"online pusher"| redis[("Redis")]
    stream -->|"feast-materialize, incremental"| redis
    stream -->|"Spark offline store"| train["get_historical_features(payment_risk_v2)"]
    redis --> fraud["Go Fraud"]
```

## Features

Keys are integration-scoped customer and payment-method identities. Request features come from the attempt itself; history features count earlier attempts in `[s − window, s)` with explicit coverage, so a window that has not yet been observed for its full length is null, never zero.

| Group | Features | Computed by | Status |
|---|---|---|---|
| Request | amount, customer account age in hours, nullable IP/shipping country mismatch | Feast pure Python `request_features` on-demand view | Shared by training and serving |
| Short history | customer and method attempt counts over 5 minutes, 1 hour and 24 hours; distinct customer devices over 24 hours | Flink, event time | Journal `fraud-snapshot-v3` in Kafka and Iceberg |
| Long history | customer and method attempt, amount, decided, declined, risk-declined and distinct-entity counts over 7 and 30 days; decline rates | Flink, event time; outcome events are routed to the attempt's customer and method | Same journal; the daily Spark tables are removed |

Labels, scenario and oracle fields, chargebacks, and anything that happens after the attempt (decision, outcome, payment status) are never features. An outcome counts only once its own event is available.

## Build order

The steps are being rebuilt under the [`unify-fraud-feature-pipeline`](../../openspec/changes/unify-fraud-feature-pipeline) change. The recorded runs in the sections below are from the replaced v2 pipeline.

1. **Flink features.** The event-time job computes all five windows and writes the `fraud-snapshot-v3` journal to Kafka and to two Iceberg tables in one checkpoint.
2. **Offline store.** Feast's Spark offline store reads `gold.feat_customer_stream` and `gold.feat_payment_method_stream` through `SparkSource`. Training builds its dataset with `get_historical_features(payment_risk_v2)` from `label_attempt`.
3. **Online push.** The online writer reads the Kafka journal read-committed, pushes each snapshot to Redis with Feast's `PushMode.ONLINE`, and commits its consumer offsets after the push. Feast's Redis store ignores rows older than the stored event timestamp, so a redelivery cannot move a value backwards.
4. **Backfill.** [`feature-backfill`](../data/online.md#historical-backfill) runs the same job over a day range of Silver, then materializes the stream views.
5. **Materialization.** `feast-materialize` runs `materialize_incremental` over the two stream views. It is the online recovery path and the load path after a backfill.
6. **TTL and feature service.** 30 days 12 hours on both stream views; one `payment_risk_v2` service for training and Go Fraud.
7. **Natural keys.** Views key on integration plus customer or payment-method IDs, and Go Fraud requests the new service.
8. **Governance.** OpenMetadata's Flink connector records the live job, with SDK lineage as the fallback; the online writer, backfill and materialization publish lineage and run status.

## Online and offline paths

- **Online:** the Kafka journal feeds the online writer, which pushes Redis. `payment_risk_v2` exposes the customer and payment-method stream views under natural keys, plus `request_features` from raw fields in the same request. Go rules keep their own logic.
- **Offline:** a training row uses plain `started_at` and takes the latest snapshot at or before that timestamp. A snapshot's `event_timestamp` is the job clock that emitted it, and a snapshot counts an attempt only when the attempt's `available_at` is before that clock. The scored attempt is therefore not visible in a snapshot anchored at its own start. Rows sharing an anchor are ordered by `revision`.

`fraud_feast.training.entity_rows(spark, start, end, cutoff)` joins lifecycle-valid Silver attempts and their attempt_started request context to `label_attempt` rows with `label_source = LABEL_SOURCE_SIMULATION_TRUTH` and `label_available_at <= cutoff`, and their `label` as its target. Retrieval requests `payment_risk_v2` with `full_feature_names=True`. Time-ordered splits need no label-maturity gaps. The dev rebuild starts `feature-backfill` 31 days back, so the 30-day windows are complete for active entities.

The training image installs `fraud_feast[spark]`, and a separate build stage runs `python /runtime/spark_jars.py /jars` from the feast package's `spark_jars.py` to use the same pinned, checksum-verified JARs as `data-platform-spark`. Set `SPARK_MASTER=local[*]` for retrieval in one Kubeflow Pipelines step, with local disk for Spark spill. Local Spark is also the default for materialization. No Feast SparkApplications are created.

### Materialization

`feast-materialize` runs local Spark in one Argo container. `materialize_incremental` loads the two stream views from the journal tables up to now, starting at the registry's last materialized time, or at `since` when that day is given. A `since` earlier than that point reloads the older days. The check then samples the newest keys and compares them with the offline rows. Code: [materialize](../../src/data-pipeline/feast/fraud_feast/materialize.py), [online check](../../src/data-pipeline/feast/fraud_feast/verify_online.py), [workflow](../../infra/charts/data-pipelines/templates/feast.yaml).

## Streaming writer and live job

The captures in this section are from the v2 job on GCP prod, 2026-11-04. The v2 journal topic was `fraud.feature-updates.v2.live-v19`, and the writer wrote `gold.feat_stream_*` with PyIceberg.

![Argo CD: feast-server and feature-writer](images/argocd-feature-deployments-2026-11-04.png)

![Flink job graph of fraud-features-live-v19](images/flink-live-v19-job-graph-2026-11-04.png)

The graph is the v2 [`StreamJob`](../../src/data-pipeline/streaming/jvm/src/main/java/dev/fraud/stream/StreamJob.java): source and progress observation, two dedup steps, customer and method aggregation, then the journal and reject sinks. It ran at parallelism 1 with every operator 6–8% busy and 0% backpressured.

![Flink checkpoints of fraud-features-live-v19](images/flink-live-v19-checkpoints-2026-11-04.png)

1,277 of 1,287 checkpoints completed, 10 failed and the job restored once. The latest took 237 ms at 19.1 KB.

![OpenMetadata lineage of gold.feat_stream_customer](images/openmetadata-lineage-feature-writer-2026-11-04.png)

## Entities, views and service

| Object | Definition |
|---|---|
| Entities | `integration` (`integration_id`), `customer` (`customer_id`), `payment_method` (`payment_method_fingerprint`); Feast allows one join key per entity, so each view uses `integration` plus one natural key |
| Stream views | `customer` and `payment_method`: `SparkSource` over `gold.feat_customer_stream` and `gold.feat_payment_method_stream` for offline reads, and a `PushSource` for online writes; each carries the `fraud-snapshot-v3` fields of its scope |
| Request view | `request_features`, a pure Python on-demand view over the request's amount, customer account age and IP/shipping mismatch |
| Service | `payment_risk_v2`: the two stream views and `request_features`, used by training and Go Fraud. `payment_risk_v1` and the daily views are removed |

Arrow is on for every transfer into Python: the Spark offline store sets `spark.sql.execution.arrow.pyspark.enabled`, and training reads `get_historical_features(...).to_arrow()`. Offline retrieval needs no Redis: `fraud_feast.runtime.store(redis=False)` builds the store without an online store.

## TTL and freshness

| View | TTL | Reason |
|---|---|---|
| Stream views | 30 days 12 hours | The longest window is 30 days. The extra 12 hours cover the materialization cadence, so a row loaded by a late run is not expired early. |

Feast applies TTLs offline, and Go Fraud applies the same TTLs at its server decision time, recorded as `EvaluatedAt`. Go also nulls a relative-amount feature when its view is not available, because Feast's online read would still compute it from an expired row.

## Train/serve consistency

| Rule | Enforcement |
|---|---|
| **Exclude the scored attempt.** Training joins at `started_at`. A snapshot counts an attempt only after its `available_at`, and its anchor is the job clock, so the scored attempt is absent from snapshots at its own start. Redis receives the same snapshots from the Kafka journal, so it can lag the latest anchor by the writer's delay. | [Contract time rules](../../contracts/features/fraud-snapshot-v3.yaml), [training timestamp](../../src/data-pipeline/feast/fraud_feast/training.py) and [online writer](../../src/data-pipeline/feast/fraud_feast/stream_writer.py). |
| **Apply the same TTL.** At scoring time `t`, a value older than `t − ttl` is unknown. Feast applies the view TTL offline; Go applies it online using its server clock because Feast's online read ignores TTL. Flink emits a snapshot when a window expires, so the stored counts already exclude expired contributions. | [View TTLs](../../src/data-pipeline/feast/fraud_feast/repo.py), [server clock](../../src/payment-gateway/fraud/internal/application/assessment.go), [online freshness checks](../../src/payment-gateway/fraud/internal/adapters/feast/client.go) and [Flink expiry timers](../../src/data-pipeline/streaming/jvm/src/main/java/dev/fraud/stream/DeadlineQueue.java). |
| **Use one engine per feature.** Flink computes every history window in event time, and the backfill runs the same job over Silver, so training and serving share one implementation. | [Contract](../../contracts/features/fraud-snapshot-v3.yaml), [stream windows](../../src/data-pipeline/streaming/jvm/src/main/java/dev/fraud/stream/Aggregate.java) and [Flink chart](../../infra/charts/data-pipelines/templates/flink.yaml). |
| **Use one feature list.** Training retrieves `payment_risk_v2`, and Go Fraud requests that service. Different model inputs require a new service version. | [Service definition](../../src/data-pipeline/feast/fraud_feast/repo.py), [historical/server retrieval check](../../src/data-pipeline/feast/tests/test_repo.py) and [Go request](../../src/payment-gateway/fraud/internal/adapters/feast/client.go). |
