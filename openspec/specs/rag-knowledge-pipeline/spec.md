## Purpose

Build, validate and serve a versioned knowledge base for the agents.

## Requirements

### Requirement: Versioned document corpus
The RAG corpus SHALL contain only documents about gateway behaviour, never payment, label or customer data or simulator configuration. Documents derived from specs, contracts or docs SHALL be rendered from them into the corpus carried by the `rag-pipeline` image, hand-written documents SHALL state that they are synthetic, and CI SHALL fail when a code-bearing document lists codes, thresholds or the policy version differently from the code and protos. No CI job SHALL write to the bucket.

#### Scenario: Reason code added in code only
- **WHEN** a new risk reason code is added to the Fraud policy but not to the `decline-codes` document
- **THEN** the CI sync test fails

#### Scenario: Unchanged corpus
- **WHEN** a run starts and the offline table and the online store already hold the current `knowledge_version`
- **THEN** the run ends successfully without chunking, embedding or writing

#### Scenario: Embedding model changes
- **WHEN** the embedding model revision changes and the documents do not
- **THEN** a new `knowledge_version` is produced and every chunk is embedded again

#### Scenario: Corpus publication
- **WHEN** a run starts
- **THEN** its first step writes the image's corpus to `datasets/payment-gateway/knowledge/<knowledge_version>/` with a `manifest.json` of per-document SHA-256 hashes, never rewriting a prefix whose manifest exists, and `knowledge_version` changes whenever a document, the chunker settings or the embedding model or its revision changes

### Requirement: Chunk, embed and write workflow
The `rag-knowledge` Argo `WorkflowTemplate` in `data` SHALL run in order: publish corpus, chunk, embed, validate, write, verify, contract checks. No store SHALL be written before validation passes, steps SHALL hand each other object paths without Spark, and on exit it SHALL publish the run status and lineage. The chart SHALL render one `Workflow` per `rag-pipeline` image tag, a failed run SHALL NOT fail the application's sync, and there SHALL be no schedule.

#### Scenario: Release with a changed document
- **WHEN** a release publishes a new `rag-pipeline` image because a corpus source changed
- **THEN** the application's sync starts a `rag-knowledge` run that writes a new `knowledge_version`

#### Scenario: Failed run
- **WHEN** a `rag-knowledge` run fails
- **THEN** the other resources of the chart are already applied and healthy, and the failure is visible in Argo Workflows and as a failed run in OpenMetadata

#### Scenario: Embedding through the gateway
- **WHEN** the embed step runs
- **THEN** its requests carry the `ragingest` key, pass the gateway's policy, and are refused without the key

#### Scenario: Gateway unavailable
- **WHEN** the embedding route returns errors after the step's retries
- **THEN** the run fails before anything is written to either store

#### Scenario: Chunking
- **WHEN** a document is chunked
- **THEN** chunks follow its structure (requirement, clause, section or FAQ entry), longer sections split on paragraph boundaries with overlap, each starts with the document title and section, `chunk_id` is `<doc_id>#<section-slug>[-n]` and each chunk carries a `content_sha256`

#### Scenario: Embedding
- **WHEN** chunks are embedded
- **THEN** the platform's embedding model is called through the gateway's `/v1/embeddings` route with the `ragingest` client key, never directly, producing 1024-dimension vectors with no query instruction

#### Scenario: Run deadline and manual run
- **WHEN** a run exceeds its deadline or an operator submits the template
- **THEN** the deadline ends the run, and manual submission remains possible

### Requirement: Offline history and pgvector online store
The write step SHALL append the version's chunks, with embeddings, `knowledge_version`, metadata and `content_sha256`, to the Iceberg table `knowledge.chunks` in the app-owned Polaris catalog, and write the same chunks through Feast (project `knowledge_base`, view `knowledge_chunks`, entity `chunk_id`) to a Postgres cosine-search store on the CNPG cluster `rag-pgvector` in `llm`. A new version SHALL replace the online contents completely, and every version SHALL stay offline.

#### Scenario: Index after refresh
- **WHEN** the online store has been refreshed for a new version
- **THEN** with sequential scans disabled, the plan for the service's search query uses the HNSW index

#### Scenario: Section deleted from a document
- **WHEN** a section is removed and the next version is written
- **THEN** its `chunk_id` is no longer returned by the online store, and the offline table still holds it under the earlier version

#### Scenario: Reader role
- **WHEN** a consumer connects with the reader role and attempts DDL or a write
- **THEN** Postgres rejects it

#### Scenario: Database roles
- **WHEN** the store is deployed
- **THEN** the `vector` extension and a Feast SQL registry are managed declaratively in the same database, the pipeline uses a schema-owning writer role, readers get a separate SELECT-only role, and both passwords come from the app's Doppler config through External Secrets

#### Scenario: Search index
- **WHEN** a refresh completes
- **THEN** the Feast table's vector column is typed to 1024 dimensions with an HNSW cosine index, and the service searches with the Feast query that index serves

### Requirement: Knowledge run validation
A run SHALL fail when any check fails. Every quality check SHALL pass on the staged, embedded chunks before anything is written, and the same contract rules SHALL then run on the current `knowledge.chunks` through the catalog's test runner. Before the write the gate SHALL verify that every manifest document has a chunk and that a golden question set, ranked against the staged vectors, reaches the configured recall@3. Each run SHALL keep a report under `runs/payment-gateway/knowledge/<run>/`.

#### Scenario: Stale online chunk
- **WHEN** the online store holds a `chunk_id` that is not in the current version
- **THEN** the verify step fails the run and names the extra id

#### Scenario: Retrieval regression
- **WHEN** a corpus or chunker change makes the golden recall@3 fall below its threshold
- **THEN** the run fails before either store is written

#### Scenario: Quality rules
- **WHEN** chunks are checked
- **THEN** the row count is within range, `chunk_id` is unique, text is non-empty and within bounds, embeddings hold 1024 finite values with unit norm, synthetic documents are flagged, and the text has no card-number or e-mail patterns

#### Scenario: Verify after write
- **WHEN** the write completes
- **THEN** every current chunk is readable from the online store by id with the same `content_sha256` and no other ids are online

### Requirement: Knowledge Web API and MCP tool in one service
The `rag-api` service SHALL be one FastAPI application serving REST endpoints and stateless streamable-HTTP MCP tools at `/mcp`, and SHALL be the only reader of the knowledge online store, with the reader role. REST SHALL provide chunk retrieval by `chunk_id` and customer feature retrieval by `customer_id`. Search SHALL be offered only as the MCP tool `search_knowledge`, with `get_knowledge_chunk` sharing the REST chunk lookup. Agents SHALL reach the tools only through `/mcp/knowledge`.

#### Scenario: Unknown chunk id
- **WHEN** a client requests a `chunk_id` that is not in the current version
- **THEN** the API returns 404 with a validated error body

#### Scenario: Invalid search request
- **WHEN** a `search_knowledge` call has an empty query or `top_k` outside the allowed range
- **THEN** the tool returns a validation error without calling the gateway or the store

#### Scenario: Agent cites a chunk
- **WHEN** an analyst asks `evidence-agent` what `NEW_ACCOUNT_GEO_MISMATCH` means
- **THEN** the agent calls `search_knowledge` through the gateway and answers citing the returned `chunk_id`

#### Scenario: Failed revision
- **WHEN** a new `rag-api` revision fails its readiness check
- **THEN** traffic stays on the last ready revision

#### Scenario: Search
- **WHEN** `search_knowledge` is called
- **THEN** it embeds the query through the gateway with the embedding model's query instruction and its own client key, runs the indexed Feast vector search and reads the chunks back by id

#### Scenario: Deployment
- **WHEN** the service is deployed
- **THEN** it runs as a Deployment in `llm` whose rolling update keeps the previous version serving, readiness depends on the database only, it has probes and pydantic response models, it is load-tested for throughput and latency, and it is published to the agent registry as an MCP server
