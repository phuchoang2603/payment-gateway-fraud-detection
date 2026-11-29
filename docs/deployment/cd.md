# Docker and CD

GitHub Actions builds images after contract/Helm checks, Go tests and Python tests; Argo CD reconciles application Helm charts. CI has no cluster credentials.

## Docker images

Application images are built from Dockerfiles in [`infra/docker`](../../infra/docker). Images run as non-root; Go uses a shared multi-stage build and a static binary on distroless. Python builds install locked dependencies before source for caching and copy runtime dependencies from build stages.

| Images | Dockerfile / runtime |
|---|---|
| Six Go services | `go-service.Dockerfile`; distroless, no shell or package manager |
| Live simulator and historical generator | `live-simulator.Dockerfile`; slim Python |
| Feast | `feast.Dockerfile`; slim Python |
| Streaming | `streaming.Dockerfile`; typed JVM Flink job and Python seed/orchestration tools, without PyFlink |
| Debezium Connect | `connect-debezium.Dockerfile`; Strimzi with the Debezium plugin |
| Spark jobs | `data-platform-spark.Dockerfile`; checksummed connectors, slim Python and headless JRE |
| Metadata jobs | `data-platform-metadata.Dockerfile`; pinned OpenMetadata ingestion base |

Measured image optimization (`linux/amd64`); compressed size is registry layer bytes, unpacked size is disk usage:

| Image / comparison | Optimization | Before → after |
|---|---|---|
| Spark, `1e090ee` → `opt`, 2026-10-22 | Disable uv download cache, copy installed dependencies | Local 5.07 → 3.06 GB; compressed 2.02 → 1.06 GB (−48%) |
| Spark, `main-eb98307`, 2026-11-01 | Separate connector/build stages; copy only Spark runtime; remove pip/cache | 1.35 GB compressed, 1.89 GB unpacked; −33% compressed against `1e090ee`, with newer Spark and more connectors |
| Streaming, `6cec4a9` → `52219c0`, 2026-10-27 | Avoid installing a second copy of Flink libraries | Compressed 1.22 → 0.91 GB (−25%); unpacked 1.82 → 1.49 GB |

Streaming builds: `6cec4a9` before, `52219c0` after.

![GitHub Actions: streaming build before the packaging optimization](images/github-streaming-build-before-2026-11-05.png)

![GitHub Actions: streaming build after the packaging optimization](images/github-streaming-build-after-2026-11-05.png)

Sources: [baseline job](https://github.com/phuchoang2603/payment-gateway-fraud-detection/actions/runs/40566181024/job/122408013040) and [optimized job](https://github.com/phuchoang2603/payment-gateway-fraud-detection/actions/runs/40592235496/job/122499209418). GitHub reports total job durations of **7m20s → 2m52s** and build/push steps of **6m49s → 2m28s**. Python-era builds with different cache states.

GHCR platform manifests rechecked on 2026-11-05 contain **1,221,394,562 → 908,755,934 compressed layer bytes (−25.6%)** for the two streaming tags.

## Release flow

| Source | Release branch | Argo CD target |
|---|---|---|
| Trusted, non-draft pull request | `deploy/dev` | Dev |
| `main` | `deploy/prod` | Prod |

1. [`release.yml`](../../.github/workflows/release.yml) calls [`scripts/release.py`](../../scripts/release.py) to compare each image's inputs in [`service-images.json`](../../.github/service-images.json) against its deployed revision.
2. [`build-image.yml`](../../.github/workflows/build-image.yml) builds affected images into GHCR with immutable `pr-<number>-<sha>` or `main-<sha>` tags. Unchanged images retain their tags; chart-only releases reuse all images.
3. Publication waits for every other workflow on that commit/event to succeed and skips superseded revisions. It records the chart revision and image tags in [`release.yaml`](../../infra/argocd/app-of-apps/release.yaml) on the release branch.
4. The platform renders the tenant root in namespace `gateway` from this repository's [app-of-apps](../../infra/argocd/app-of-apps), which reconciles the release into the gateway tenant namespaces.

The same flow delivers services and pipeline WorkflowTemplates; Argo Workflows runs their plan, build, validation and publish stages. Dev enables the gateway and Kafka Applications; data pipelines, ML training, LLM and RAG stay disabled in the app-of-apps values until they move to the tenant namespaces. Nonsecret settings are in [chart values](../../infra/charts); Doppler credentials reach workloads through External Secrets. Edge is released as a canary with [analysis-gated promotion](../ml/analysis-gated-promotion.md#edge-checkout-canary).
