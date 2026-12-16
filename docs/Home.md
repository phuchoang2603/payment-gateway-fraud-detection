# Payment Gateway and Real-Time Fraud Detection

A payment gateway for a refurbished-electronics marketplace, connecting checkout, fraud decisions and the data used to train and investigate them.

Built as [FSDS](https://github.com/phuchoang2603/fsds) coursework: the course repository holds the requirements and reference examples, which this project adapts to its synthetic payment scope.

## Domain

The marketplace owns buyers, sellers, orders and inventory. The gateway owns checkout sessions, payment attempts, fraud assessments, simulated processing and signed outcome webhooks. Each payment can have multiple attempts; their lifecycle events feed the lakehouse, streaming features and model training. Cards and fraud labels are synthetic.

[Gateway architecture](payment-gateway/architecture.md) · [Data pipelines](data/orchestration-governance.md) · [Feature store](ml/feature-store.md)

## Data problems

The source combines a hot merchant receiving roughly half of purchases with millions of customer, card and device identities. It includes about 2% duplicate exports and a v2→v3 schema change that adds fraud-assessment fields. Live traffic adds late arrivals and Kafka redelivery. Chargebacks arrive 7–21 days after successful fraudulent attempts, so features and labels must be joined using their availability times. [Offline processing](data/offline.md) and [streaming and backfill](data/online.md) handle these cases.

## Schema

| Entity | Key / relationship | Contents |
|---|---|---|
| Payment | `(integration_id, payment_id)` | Checkout snapshot and lifecycle |
| Attempt | `(integration_id, payment_id, attempt_id)` | Customer, merchant, amount, device, network and payment-method context |
| Event | `event_id`; linked to a payment and, where applicable, an attempt | Versioned lifecycle observations |
| Fraud label | Linked attempt and label source | Fraud outcome with separate availability time |
| Feature snapshot | Integration, customer or payment-method key, job-clock anchor | Event-time history used for scoring |

Wire schemas: [payments](../contracts/payments/v1) · [fraud](../contracts/fraud/v1). Data contracts: [events](data/products/historical-payments/payment-events.md) · [labels](data/products/historical-payments/fraud-labels.md). Physical tables and relationships: [storage schemas](data/storage.md#schemas-and-naming).

## Architecture

### Deployable units

| Unit | Role | Owned state | Status |
|---|---|---|---|
| Edge / hosted checkout | Go; integration authentication, merchant API, browser checkout | Bounded checkout access | Deployed |
| Vault simulator | Go; synthetic tokenization, processor-only fixture resolution | Token mappings, encrypted fixtures | Deployed |
| Payments | Go; sessions, attempts, versioned commands, recovery | Versioned rows, append-only ledger, idempotency, effect intents | Deployed |
| Processor simulator | Go; simulated sales with configurable latency and lost responses | Operation results | Deployed |
| Notifier | Go; signed, deduplicated webhooks with retries | Inbox, deliveries, retry state | Deployed |
| Fraud | Go; validates inputs, applies the rules policy, retrieves features, scores with the model | Policy and decision metadata, assessments | Deployed |
| Kafka, Debezium | Outbox CDC, internal event transport | Topics | Deployed |
| Historical generator | Python; per-day synthetic history to object storage | Immutable datasets v18 (dev), v19 (prod) | Deployed |
| Live simulator | Python; current-time gateway traffic and labels | None | Not deployed; its chart is removed |
| Data pipelines (DP1, `dp-pipeline`) | Spark on the Spark Operator: Bronze, then Silver, Gold dimensions and labels and ClickHouse marts; checks and lineage in OpenMetadata | Iceberg tables, ClickHouse marts, run reports | Recorded on prod (v19 backfill); prod is retired |
| Flink streaming features, Feast writer and server | Java Flink job; event-time windows, the feature journal to Kafka and `gold.feat_*_stream`, bounded backfill; Python online writer and Feast materialization | Checkpoints, Feast Redis, stream tables | Evidence on dev for the replaced v2 job; v3 rebuild in progress; prod is retired |
| Training and model serving | Kubeflow Pipelines, Katib, Trainer, Model Registry, Triton on the GPU ([training](ml/training.md), [pipeline](ml/pipeline.md), [drift](ml/drift.md), [serving](ml/serving.md)) | Training-set versions, registered models | Evidence on dev, including drift and A/B, from builds that registered v1 to v5; prod is retired. The current dev build serves a retrained v1 |
| LLM and agent platform | vLLM on KServe, agentgateway, kagent agents on Agent Substrate, RAG pipeline and knowledge API ([LLM agents](llm/agents.md)) | Feast pgvector and Iceberg knowledge chunks, Langfuse | Evidence on dev; prod is retired |

### Deployment view

Solid arrows are synchronous calls or storage writes; dotted arrows are asynchronous events.

```mermaid
flowchart TB
    M["Marketplace"]
    B["Buyer browser"]
    subgraph gateway["gateway namespace"]
        E["Edge / hosted checkout"]
        V["Vault simulator"]
        P["Payments"]
        R[("Redis idempotency")]
        PG[("Postgres per service")]
        F["Fraud"]
        X["Processor simulator"]
        C["Debezium CDC"]
        K[("Kafka")]
        N["Notifier"]
    end
    subgraph data["data namespace"]
        G["Historical generator"]
        S3[("Object storage: datasets")]
        BR["Bronze / Silver Spark jobs"]
        IC[("Iceberg lakehouse via Polaris")]
        CH["ClickHouse"]
        OM["OpenMetadata"]
        FL["Flink window features"]
        FE["Feast writer and server"]
    end
    subgraph ml["ml namespace"]
        TR["Kubeflow training"]
        KS["Triton model on KServe"]
    end
    M -->|"checkout snapshot"| E
    B -->|"synthetic card"| E
    E -->|"tokenize"| V
    E -->|"session and attempt commands"| P
    P --> R
    P --> PG
    P -->|"risk decision"| F
    P <-->|"sale and status"| X
    X -->|"fixture resolution"| V
    PG -.->|"ledger WAL"| C
    C -.-> K
    K -.->|"outcomes"| N
    N -.->|"signed webhook"| M
    G --> S3
    S3 --> BR
    K -.->|"Kafka mode"| BR
    BR --> IC
    IC --> CH
    CH -.->|"quality checks"| OM
    K -.-> FL
    FL -.-> FE
    F -->|"feature lookup"| FE
    IC -->|"training data"| TR
    TR -->|"approved model"| KS
    F -->|"model score"| KS
```

Only Edge `/checkout/*` and the data-pull Web API (`knowledge.phuchoang.sbs`, `customer-features.phuchoang.sbs`, behind client keys) are publicly routed. Other internal APIs are ClusterIP-only behind the Istio ambient mesh with service-account authorization; see [domains, HTTPS and mesh routing](deployment/networking.md). The marketplace context is in the [marketplace gateway note](https://github.com/phuchoang2603/refurbished-marketplace/blob/main/docs/ecommerce-fraud-gateway.md).

## Roadmap

Status of each capability, grouped like the course rubric. **Done** means implemented and exercised with recorded results on the linked page; **in progress** means implementation is under review; **planned** means designed but not built. Course tools are replaced by platform equivalents where noted (Argo Workflows for Airflow, OpenMetadata for DataHub, Kubeflow Model Registry for MLflow, GitHub Actions for Jenkins).

Open work is planned in [OpenSpec changes](../openspec/changes); finished changes are archived there.

### Data platform

| Area | Capability | Page | Status |
|---|---|---|---|
| Engineering fundamentals | Multi-stage Docker images and size comparison | [Docker images](deployment/cd.md#docker-images) | Done; Spark image 5.07 → 3.06 GB, streaming −25% compressed |
| Offline generator | Skew, schema evolution, duplicates; ≥ 100 GB stored for Bronze ingestion | [Offline data](data/offline.md) | Done (v19: 133.5 GB) |
| Online generator | Late arrivals and streaming duplicates | [Online data](data/online.md) | Done |
| Spark jobs | Baseline, skew, schema evolution, duplicates, integrated into pipelines | [Offline data](data/offline.md) | Done: AWS v19 run; skew timings, deduplication and schema-evolution comparisons on GCP, 2026-11-04 |
| Flink jobs | Baseline, late arrivals, duplicates, windows, dead-letter topic; output ends at the feature journal topic | [Online data](data/online.md) | In progress: the event-time v3 job, with 7- and 30-day windows and the Iceberg journal, is being built under the unify-fraud-feature-pipeline change; the recorded local correctness, dev recovery, too-late and late-attempt checks are from the v2 job |
| Storage | Lakehouse compaction, partitioning, Z-order; ClickHouse warehouse indexing (`ORDER BY`, skip indexes) | [Storage](data/storage.md) | Done on v19: partitioning, write order, mart codecs and `EXPLAIN`; a Z-order run showed no file skipping at one file per day |
| Orchestration | DP1 (raw → Bronze), then `dp-pipeline`: Silver, then Gold and the marts side by side, each layer with ingest, validate and publish stages; unchanged stages skipped | [Orchestration and governance](data/orchestration-governance.md) | Recorded AWS backfill 2025-10-29 to 2026-10-28 completed |
| Incremental curation | Silver and Gold take a day range and overwrite only those days, so the daily run and a backfill are the same job; CI checks daily runs against one backfill for both | [Offline data](data/offline.md) | Verified in recorded AWS monthly backfill |
| Governance | Lineage and validation for DP1–DP3 in the catalog | [Orchestration and governance](data/orchestration-governance.md) | Recorded AWS: source-to-marts lineage, 58 passing tests |
| Schemas | SCD2 dimensions, `feat_` tables with `event_timestamp`/`created`, naming conventions, relationships | [Storage](data/storage.md#schemas-and-naming) | Done |

### ML platform

| Area | Capability | Page | Status |
|---|---|---|---|
| Feature store | Streaming features to online and offline stores, incremental materialization, TTL | [Feature store](ml/feature-store.md) | In progress: the v3 rebuild has the Flink job write the offline journal and one incremental materialization path; the recorded prod materialize, stream writer and live Flink job evidence is from the v2 pipeline |
| Generator | Data drift and a label table joinable with features | [Offline data](data/offline.md) | Labels done; the live simulator takes drift steps, shown on dev ([drift](ml/drift.md#signal)) |
| Model | Notebook baseline from the offline store, training pipeline, single-GPU training | [Training](ml/training.md#notebook), [pipeline](ml/pipeline.md#training-pipeline) | Done on dev |
| Versioning | Model registry and incremental data versions | [Training](ml/training.md#versions) | Done on dev; incremental rebuild pending |
| Serving | KServe inference from the registry, rollback | [Serving](ml/serving.md) | Done on dev |
| Scoring | Go Fraud calling the model under a missing-feature policy; the risk MCP re-scores through the same predictor | [Serving](ml/serving.md), [risk agent](llm/agents.md#risk-agent) | Done on dev |
| Autoscaling | KEDA on Triton queue time, scraped metrics and a Grafana dashboard | [Serving](ml/serving.md#autoscaling-and-dashboard) | Done on dev |
| A/B | Challenger model behind a waypoint route, stepwise weights gated by Argo Rollouts analysis, per-version panels | [Analysis-gated promotion (novel)](ml/analysis-gated-promotion.md#model-challenger) | Done on dev |
| Drift | Periodic drift comparison and retraining trigger | [Drift](ml/drift.md) | Done on dev; thresholds uncalibrated |

### LLM and agent platform

| Area | Capability | Page | Status |
|---|---|---|---|
| Inference | Qwen3.5-4B (FP8) chat, Qwen3-Embedding and the d3-edge decision model on vLLM through KServe, one shared GPU | [Inference](llm/inference.md) | Done on dev; [benchmark](llm/inference.md#benchmark) with FP8 KV cache kept |
| Agent gateway | One gateway for models, MCP tools and REST APIs: per-client keys, rate and token limits, PII masking, Jev request screening, mesh-only access | [Gateway and Jev policy (novel)](llm/gateway-and-jev-policy.md) | Done on dev |
| Agents | Global model config; the `analyst-assistant` and `merchant-assistant` entry agents behind the A2A gateway, with `evidence-agent`, `merchant-evidence-agent` and `risk-agent` as sub-agents and `decline-reviewer` as the merchant side's A2A reviewer; sandboxed on Agent Substrate with warm start and KEDA-scaled workers; registry | [Agents](llm/agents.md) | Done on dev; a kagent UI chat transfers to `risk-agent`, which scores with `score_payment_risk` and cites a knowledge chunk |
| Retrieval | RAG pipeline into Iceberg and a Feast pgvector store, governed in OpenMetadata; Web API by id on its own HTTPS domains, and MCP tools | [RAG](llm/rag.md), [public HTTPS](llm/rag.md#public-https) | Done on dev; chunks by id on `rag-api`, customer features by id on `risk-serving` |
| Autoscaling and releases | KEDA on `rag-api`, `risk-serving` and the agent worker pool; blue-green MCP releases; Locust load test | [Autoscaling](llm/scaling.md), [MCP releases](llm/mcp-releases.md) | MCP servers and the worker pool done on dev; the pool scaled from 2 to 6 workers under 30 parallel conversations |
| Prompt management | Prompts managed and versioned in Langfuse (seeded from Git); agents read them at each model call | [Langfuse](llm/langfuse.md#prompts) | Done on dev |
| A/B tests | Prompt A/B tests per agent in Langfuse, compared per version | [Langfuse](llm/langfuse.md#ab-tests) | Prompt, per-version model-setting and model-version (Qwen3-4B against Qwen3.5-4B) tests done on dev |
| Agent tracing | Agent traces from kagent to Langfuse, linked to prompt versions; LLM, gateway and API metrics in VictoriaMetrics with a Grafana dashboard | [Langfuse](llm/langfuse.md), [metrics](deployment/observability.md#llm-metrics) | Done on dev |
| Refunds | Full and partial refunds of a succeeded payment in the gateway: idempotent per request, capped at the paid amount, one ledger event per refund and a signed `payment.refunded` delivery | [Payment gateway](payment-gateway/architecture.md) | Planned |
| Refund agent | An agent tool that drafts a refund from a payment's history and risk decision; an analyst approves it before the gateway runs it, and the Jev screen keeps blocking direct refund requests to the read-only agents | [Agents](llm/agents.md) | Planned |
| GPU scheduling | Kueue queueing for GPU training and serving workloads | [Agents](llm/agents.md) | Planned |
| Model loading | Pinned revisions in the KServe local model cache, loaded with InstantTensor | [Inference](llm/inference.md) | Done on dev |

### Novel ideas

Tools and techniques beyond the course, by rubric sheet.

| Rubric sheet | Idea | Result |
|---|---|---|
| Data platform | [Write–audit–publish](data/write-audit-publish.md): candidate Iceberg snapshots on an audit branch, checked in ClickHouse, then published together through the catalog | GCP backfill: 15 of 15 tasks, checks before each publication |
| Data platform | [Cluster Autoscaler for batch and streaming](data/cluster-autoscaler.md): generator shards, Spark executors and Flink TaskManagers on a Spot group that grows from zero for Pending pods and drains when idle | Spot 0 → 4 → 0 nodes around a generator run; v19 generator (133.5 GB) and October backfill on Spot nodes |
| ML platform | [NVIDIA DRA GPU sharing](ml/nvidia-dra.md): resource claims put three vLLM servers on one card, and Triton with its training jobs on another | Triton Ready while a TrainJob finished on the same claim; three model servers reserving one claim |
| ML platform | [Analysis-gated promotion](ml/analysis-gated-promotion.md): the checkout canary and the model challenger move traffic only after live-metric analysis passes | Prod: faulty Edge build rejected, retry promoted; dev: two model promotions aborted, the third promoted v4 |
| LLM and agents | [Gateway and Jev policy](llm/gateway-and-jev-policy.md): one agentgateway for models, tools and APIs, with keys, limits, PII masking and screening by a decision model | Route, key, limit and screening checks on dev |
| LLM and agents | [Custom Go ADK runtime](llm/custom-go-adk-runtime.md): Langfuse prompts per agent, conversation-stable A/B variants with their own sampling, prompt-version trace links | Six of six cold conversations accepted; model calls linked to prompt versions |

### Delivery and operations

| Area | Capability | Page | Status |
|---|---|---|---|
| CI, validation and verification | Coverage, boundary tests, changed-code mutation tests, property tests and load tests | [CI](deployment/ci.md) | Coverage and mutation results listed |
| Infrastructure and IaC | Cloud/VM provisioning, Talos bootstrap and shared operators | [Infrastructure](deployment/infra.md) | Platform-owned; prod provisioning run captured |
| Docker and CD | Image optimization, test/build/deploy flow and guarded Edge promotion | [Delivery](deployment/cd.md), [Edge canary](ml/analysis-gated-promotion.md#edge-checkout-canary) | Prod canary verified 2026-11-03 |
| Observability | Metrics, logs, traces and alert evaluation | [Observability](deployment/observability.md) | Prod captures recorded; external alert delivery disabled |
| Security and secrets | Doppler, External Secrets and service authorization | [Security](deployment/security.md) | Done; secret delivery and mesh authorization captured |

## Limits and scope

- Open gaps: KServe serves the model from the registry rather than inside the image; the training-set rebuild is not incremental; and the LLM-version A/B compares time windows, because the two chat models do not fit the dev GPU together.
- Prod (GCP) is retired; prod captures on these pages were recorded before that, and current evidence is from dev.
- Synthetic data cannot establish real-world fraud-model quality. Unlabelled drift measures distribution change, not accuracy.
- Real card custody, live processor connectivity, live money movement, settlement and reconciliation files, payouts and FX are out of scope. The gateway demonstrates PCI-oriented boundaries with synthetic data, not compliance.
