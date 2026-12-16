# Online data

The Java Flink feature job computes every fraud history window in event time, for live gateway events and for bounded [backfills](#historical-backfill) over Silver. It writes the `fraud-snapshot-v3` journal to Kafka and to Iceberg in one checkpoint; the online writer pushes the Kafka journal to Feast/Redis.

## Live simulator

```mermaid
flowchart LR
    sim["Live simulator"] -->|"gateway API"| edge["Edge"] --> pay["Payments"]
    pay -->|"outbox"| cdc["Debezium CDC"] -.-> ev[("payments.events.v1")]
    sim -.->|"labels"| lb[("fraud.labels.v1")]
    sim -.->|"redelivered copies"| ev
    ev -.-> fl["Flink feature job"]
    fl -.-> j[("fraud.feature-updates.v3")]
    fl -.->|"Iceberg journal"| it[("gold.feat_*_stream")]
    fl -.->|"side output"| r[("fraud.feature-rejects.v3")]
    ev -.->|"Kafka mode"| br[("Bronze")]
    lb -.-> br
```

- Tokenizes synthetic cards, creates payments and submits attempts through Edge with run-scoped idempotency keys; retries reuse the same key and content.
- Publishes simulation-truth labels after each attempt and schedules chargebacks for successful fraud on `fraud.labels.v1`. Label availability is the actual publication time. The schedule is held in memory, so an interrupted run reports unfinished labels instead of claiming them.
- Configuration comes from `SIMULATOR_CONFIG`; no chart deploys the simulator.
- Store-and-forward lateness: `late_rate` (default 0) selects attempts held for `late_min_seconds`–`late_max_seconds` (300–600) and bounded by `max_held_attempts`. Edge accepts `simulated_client.attempted_at` only from synthetic integrations and rejects times after server time. Attempts still held at shutdown are reported as unsent.
- Redelivery: `redelivery.enabled` (default off) and `redelivery.rate` (0.015). Copies carry an `x-simulator-redelivery` header and are never copied again. Offsets commit after the copy is acknowledged, so a restart can add copies.

The simulator continues the historical entity world: it rebuilds the world from the manifest's recorded configuration and checks the manifest's `world_digest` before sending anything.

<a id="streaming-features"></a>

### Flink processing

- Flink 2.3.0 with Java 17 on the platform's Flink operator, Kubernetes HA, checkpoints and savepoints in object storage under `runs/payment-gateway/flink/`.
- Parallelism one; each manager requests one CPU, the TaskManager 2 GiB.
- One journal, `fraud.feature-updates.v3` (3 partitions, exactly once). The Iceberg journal tables `gold.feat_customer_stream` and `gold.feat_payment_method_stream` commit in the same checkpoint.
- Per-record data errors go to `fraud.feature-rejects.v3`. This is the real-time triage path, not the durable copy: Bronze Kafka mode independently keeps every raw delivery, in `bronze.rejected_records` or the Bronze tables.

### Windows

The job reads `attempt_started` and the attempt outcome events, and computes five windows in event time: `5m`, `1h`, `24h`, `7d` and `30d`. At a job clock `s`, a window covers attempts with `s − w ≤ attempt_time < s`, where attempt time is `attempted_at` when set and the start event's time otherwise. An attempt counts only once its `available_at` (the event's `recorded_at`) is before `s`, so no window depends on processing time. Outcome quantities (decided, declined and risk-declined) count an attempt only when its own outcome is available. Coverage per view and window is `complete` once `s − w` reaches the start of the recorded history the job processed, and `unknown` before that. Unknown values are null, never zero. An attempt whose attempt time is more than 24 hours before its `available_at` is too late: it is counted and logged, and contributes nothing.

The windows, fields and time rules are defined in [`fraud-snapshot-v3.yaml`](../../contracts/features/fraud-snapshot-v3.yaml); the Java, Go and Python constants are generated from it.

Each keyed customer and payment-method state is a `KeyedProcessFunction`, not a built-in Flink window, because sliding windows per entity would copy every attempt into each pane. It keeps one contribution per attempt in RocksDB map state and one counter per window. A deadline queue holds when each contribution enters and leaves each window, so the work per event does not grow with the window length. A contribution leaves a window at `attempt_time + w + 1 µs`. Distinct counts use `MapState` with the same event-time expiry. The job emits a new snapshot revision only when a value or a coverage flag changes; earlier served snapshots stay immutable.

To route an outcome to its customer and payment method, the job keeps attempt-keyed state with those keys for the 30-day window plus the horizon, and forwards each outcome to both scopes. An outcome whose attempt is not in state is counted as unmatched and contributes nothing.

### Late, too-late and duplicate trace

[`StreamJob`](../../src/data-pipeline/streaming/jvm/src/main/java/dev/fraud/stream/StreamJob.java) wires source validation → event-ID dedup → attempt-identity dedup → customer/method windows → journal, with invalid/conflicting records sent to rejects. Live and backfill runs use this one JVM implementation with typed Flink serialization and checkpointed source progress. Generic/Kryo fallback is disabled.

<a id="flink-ui"></a>

The runs on this page were recorded on the v2 job, before this change.

The prod job graph and checkpoints are on the [feature store page](../ml/feature-store.md#streaming-writer-and-live-job).

Consider a covered entity at 12:10 UTC, with no other attempts:

| Delivery | Before handling | After handling |
|---|---|---|
| Attempt time 12:00, delivered at 12:10 | An arrival-time baseline incorrectly includes it in the 5-minute count | Attempt-time handling excludes it from 5 minutes and includes it in 1 hour and 24 hours |
| Identical redelivery of that event | A no-dedup baseline counts it twice | Event dedup drops it; there is no second contribution |
| Attempt time 11:59 on the previous day, delivered at 12:10 | It is beyond the 24-hour retained horizon | The deduplication operator increments `too_late` and omits the contribution |
| Existing identity with different business content | Keeping an arbitrary copy hides a conflict | The reject sink records `conflicting_duplicate` |

Membership uses attempt time against the job clock, in live and backfill runs alike. Too-late records are counted; they do not have a dedicated too-late side-output topic. The rejects topic serves invalid or conflicting records.

A bounded Flink 2.2.1 job (2026-11-03, a four-record collection source) exercised the same paths. Its UI metrics tab shows the counters the table predicts: one too-late attempt dropped, one identical redelivery dropped by event dedup, and two attempts classed as 5–15 minutes late.

![Flink UI metrics of the bounded run: Deduplicate_events too_late = 1, duplicates_dropped = 1 and lateness 5m_15m attempts = 2](images/flink-late-duplicate-counters-2026-11-04.png)

One bounded dev run on 2026-10-29, from PR #101's dev releases. Prod was untouched.

- **Run:** simulator run `e0810a50db3f41a4b6fb2b0f99b37c7a`, 11:17:10–12:18:31 UTC. Traffic was admitted for 3,600 s (until 12:17:10); held store-and-forward attempts kept flushing until the pod was removed.
- **Configuration:** v18 manifest `a466e98e…cb553`, 1 payment/s, concurrency 4, `late_rate` 0.05 with 300–600 s delays, redelivery at 0.015.
- **Flink:** v2 job `a95a3fad89bf1791e9ce32b3453b8879`, journal `fraud.feature-updates.v2.live-v18`.
- **Raw source:** `payments.events.v1`, read from the offsets at the run start. Bronze Kafka mode was not deployed in dev during the run.

| Measure | Configured | Simulator report | Raw `payments.events.v1` | Flink metrics (11:51:40–12:12:49) |
|---|---|---|---|---|
| Late attempts | 5%, 300–600 s | 178 sent and 12 unsent at shutdown, of 3,600 admitted; delays 305–598 s | 178 of 3,590 unique attempt starts (4.96%) had `recorded_at − attempted_at` of 5–15 minutes; the other 3,412 were under 1 minute | lateness `5m_15m` 58, `1m_5m` 3, `lt_1m` 1,210, of 1,271 unique attempts (4.56% in `5m_15m`) |
| Duplicates | 1.5% of committed events | 265 selected of 18,133 consumed (1.46%) | 265 extra deliveries over 18,133 unique event IDs (1.46%), all carrying the redelivery header | event `duplicates_dropped` 15 of 1,286 attempt-start deliveries (1.17%); attempt-stage duplicates 0 |
| Too late | none injected | — | — | `too_late` never registered (0) |
| Rejects | none injected | — | reject topic: 0 records | `rejected` never registered (0) |

Flink counters reset on restart and count only attempt starts; raw-topic duplicate rates cover all event types. The `1m_5m` metric includes processing delay, so it need not equal network lateness. No too-late or poison records were injected in this live run; the bounded run above covers those paths.

![Backpressure on the event deduplication operator](images/online-backpressure.png)

*Same dev run at about 12:12 UTC: event deduplication is 0% backpressured, 95% idle and 5% busy.*

The counters above came from Flink's REST API (`/jobs/<id>/vertices/<id>/metrics`), using port 6125 allowed by the Cilium policy.

### Metrics

| Metric | Meaning |
|---|---|
| `too_late` | Attempts older than the 24-hour horizon when processed; dropped |
| `scope=event` / `scope=attempt`, `duplicates_dropped` | Identical redeliveries dropped by each dedup stage |
| `lateness=lt_1m`, `1m_5m`, `5m_15m`, `15m_24h`, `too_late`, `attempts` | Processing time minus `attempted_at` for each new attempt, so configured and observed lateness can be compared |
| `reject_class=<class>`, `rejected` | Dead-lettered records per class: `undecodable`, `invalid_event`, `invalid_context`, `conflicting_duplicate` |
| `unmatched_outcome` | Outcome events whose attempt is not in state; counted, and they contribute nothing |

### Local correctness

The conformance cases in [`fraud-snapshot-v3.examples.json`](../../contracts/features/fraud-snapshot-v3.examples.json) are the only test oracle. The JVM tests replay them through the job, covering late inputs, duplicates, conflicts, outcomes and coverage boundaries, and compare every serialized snapshot. They also verify checkpoint restore, typed serializers, bounded load and transactional Kafka output. A packaged-job test runs the application JAR in the production Flink base image.

<a id="evidence"></a>

### Restart

Recorded on the v2 job before this change.

![Checkpoint history](images/online-checkpoints.png)

*Before the restart, about 11:51 UTC (07:51 in the UI): checkpoints 171–180 completed every 10 s in about 0.7–1.2 s, at about 6.4 MB.*

| Step | Result |
|---|---|
| TaskManager pod deleted | 11:51:38 UTC; last completed checkpoint 181 |
| Job restored | from checkpoint 181 at 11:51:40.443 UTC, 2.4 s after deletion |
| First new checkpoint | 182 completed at 11:52:43.455 UTC, about 65 s after deletion |
| Journal integrity | `fraud.feature-updates.v2.live-v18` over the run: 13,159 updates for 5,746 entities, with 0 repeated or conflicting `(key, revision)` pairs and 0 revision regressions, across this restart and the upgrade restart before it |

## Historical backfill

<a id="historical-backfill"></a>

Training needs months of fraud history, and serving reads the same features live. Rather than a second implementation of the windows, history is produced by the live job's own code in a bounded run over a day range of Silver `payment_events`, and it lands in the same journal tables the feature store reads. Silver is the input because it is canonical and deduplicated; Bronze keeps every raw delivery.

```mermaid
flowchart LR
    silver[("Silver payment_events, pinned snapshot")] -->|"history phase, bounded"| flink["Flink feature job"]
    kafka["payments.events.v1 at fixed offsets"] -->|"live phase"| flink
    flink --> journal["fraud.feature-updates.v3"]
    flink --> stream[("gold.feat_*_stream")]
    journal --> redis[("Redis")]
```

### How it runs

The `feature-backfill` workflow in the [`data-pipelines` chart](../../infra/charts/data-pipelines) runs in five steps:

1. Pins the Silver `payment_events` snapshot under the pipeline mutex and derives the live phase's Kafka offsets from that snapshot's Bronze snapshot summary. When that Silver holds no Kafka-sourced Bronze, the offsets are earliest.
2. Writes the run (ID, history start, snapshot, offsets) to the `fraud-streaming-run` ConfigMap, which the job reads as environment, and deletes the FlinkDeployment so Argo CD recreates it and the job starts the new run from empty state. Argo CD owns the rest of the job spec. The job names every operator after its run ID, so the restart discards the previous run's state. A job without a run fails with "no feature run configured; run feature-backfill".
3. Waits for the job to reach its live phase, then deletes the journal rows of every other run.
4. Runs `feast-materialize` from the history start.

The job's `HybridSource` reads Silver first. Its splits are ordered by event time through the watermark column, so watermarks stay tight, and the job then switches to Kafka at the fixed per-partition offsets. Overlap at the switch is absorbed by event-identity deduplication. A small adapter maps each Silver row to the job's internal event, beside the protobuf decoder.

Because history and live input run in one job, the 30-day windows have coverage from the first live record after a rebuild. A bounded run followed by a live job from empty state would leave them without coverage for 30 days. Normal redeploys restore state from savepoints and never re-read history.
