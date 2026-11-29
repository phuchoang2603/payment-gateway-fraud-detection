# Security and secrets

## Central secret delivery

Doppler → External Secrets → Kubernetes Secret → workload `secretKeyRef`. Credentials stay in Doppler; endpoints, bucket names and other nonsecret settings stay in [chart values](../../infra/charts).

| Configuration | Source |
|---|---|
| `doppler-gateway` store, project `payment-gateway-fraud-detection`, configs `dev` / `prd` | Platform-owned `ClusterSecretStore` rendered by the [tenants chart](https://github.com/phuchoang2603/talos-proxmox/tree/main/apps/components/tenants), limited to the gateway namespaces |
| Integration keys (Doppler) and generated database, Redis and encryption keys | [Doppler ExternalSecrets](../../infra/charts/payment-gateway/templates/external-secrets.yaml), [generated secrets](../../infra/charts/payment-gateway/templates/generated-secrets.yaml), [database role secrets](../../infra/charts/payment-gateway/templates/database-secrets.yaml), [service values](../../infra/charts/payment-gateway/values.yaml) |
| LLM/RAG public API keys and backing-service credentials | [LLM chart](../../infra/charts/gateway-llm), [RAG chart](../../infra/charts/rag-pipeline) |

The platform provisions the `doppler-gateway` store from a read-only token for the environment; this repo consumes the store and bootstraps no token. Doppler holds only externally issued values: the integrations JSON and the live simulator's API key. Database, Redis and service keys are generated in-cluster with `refreshInterval: "0"`, so rotating them means recreating the secret and restarting its consumers. After rotation, restart affected workloads so environment variables refresh, using a new Edge Rollout revision when its environment changes.

One storage identity per environment serves the generator, Flink, lakehouse and metadata jobs. Prod uses GCS HMAC keys for the shared bucket; `datasets/`, `runs/` and `lakehouse/` prefixes are conventions, not authorization boundaries.

On 2026-11-04, all 20 gateway ExternalSecrets reported `SecretSynced`, `Ready=True`. Argo CD shows `edge-secrets` Synced/Healthy with “secret synced”; the capture displays metadata and readiness, without credential values.

![Production ExternalSecret readiness in Argo CD](images/external-secret-ready-2026-11-04.png)

## Access boundaries

- [Istio policies](../../infra/charts/payment-gateway/templates/mesh.yaml) enforce strict mTLS and service-account authorization. Vault admits Edge on port 8000 and processor resolution on 8001.
- [Network policies](../../infra/charts/payment-gateway/templates/network-policy.yaml) restrict pod traffic; [database policies](../../infra/charts/payment-gateway/templates/database-network-policy.yaml) isolate database access.
- Each service owns a database with separate migration/runtime roles; Payments CDC has a replication identity.

The allowed and denied service-account test, with its access logs, is on [Networking](networking.md#where-encryption-terminates).

Card data is synthetic. The vault encrypts fictional fixtures and issues opaque tokens; raw card data stays out of logs, events, Fraud, Redis and the lake. This demonstrates PCI DSS-oriented isolation, not compliance.

## Gateway access controls

Hosted checkout uses session-bound credentials; internal merchant calls use integration API keys hashed with SHA-256.

| Surface | Authentication and policy |
|---|---|
| Models, MCP tools and agents | agentgateway: per-client API keys, rate/token limits and mesh-only backend access; checks in [gateway and Jev policy](../llm/gateway-and-jev-policy.md#checks-on-dev) |
| Grafana and other platform UIs | Platform-owned access configuration in [`talos-proxmox/apps`](https://github.com/phuchoang2603/talos-proxmox/tree/main/apps) |

## Limits

- The agentgateway rate limit is checked on dev for the model, knowledge and MCP routes. The Feast feature server has no gateway route or rate limit; only in-cluster callers reach it.
- The knowledge Web API has no public HTTPS hostname; it is reachable only through the internal gateway ([networking](networking.md#internal-api-and-data-endpoints)).
- Alertmanager routes to `blackhole`, so alerts are visible but not delivered ([observability](observability.md#dashboards-and-alerts)).
