"""Serve read-only knowledge chunks and MCP search through one ASGI application.

Embedding requests share an async HTTP client. Synchronous Feast operations run
in worker threads so they do not block unrelated requests on the event loop.
"""

import asyncio
from contextlib import asynccontextmanager
from typing import Literal

import httpx
import psycopg
from fastapi import FastAPI, HTTPException, Request
from fastapi import Path as PathParam
from fastapi.responses import JSONResponse
from fraud_rag_common import store
from fraud_rag_common.gateway import Embedder
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import Counter, make_asgi_app
from pydantic import BaseModel, Field

Audience = Literal["analyst", "merchant"]
CHUNK_ID = r"^[a-z0-9-]+#[a-z0-9-]+$"
REQUESTS = Counter("knowledge_api_requests_total", "Knowledge REST requests", ["endpoint", "status"])
TOOL_CALLS = Counter("knowledge_mcp_tool_calls_total", "Knowledge MCP tool calls", ["tool", "outcome"])


class Chunk(BaseModel):
    """Expose one versioned, citable knowledge passage and its source provenance."""

    chunk_id: str
    doc_id: str
    title: str
    section: str
    audience: str
    synthetic: bool
    source_path: str
    text: str
    knowledge_version: str
    content_sha256: str


class SearchRequest(BaseModel):
    """Bound semantic-search input size and result count."""

    query: str = Field(min_length=1, max_length=2000)
    top_k: int = Field(default=5, ge=1, le=20)


class SearchHit(BaseModel):
    """Pair a retrieved passage with its vector distance."""

    distance: float
    chunk: Chunk


class SearchResponse(BaseModel):
    """Return nearest matching passages in ascending distance order."""

    hits: list[SearchHit]


class KnowledgeUnavailable(Exception):
    """The registry is not readable yet; REST answers 503 and a later request may load it."""


class Knowledge:
    """Reuse the online registry after one successful, serialized lazy initialization."""

    def __init__(self):
        self.embedder: Embedder | None = None
        self.client: httpx.AsyncClient | None = None
        self.feature_store = None
        self.lock = asyncio.Lock()

    async def store(self):
        """Load a readable registry once; allow a later request to retry a failed load."""
        if self.feature_store is None:
            async with self.lock:
                if self.feature_store is None:
                    try:
                        feature_store = await asyncio.to_thread(store.store)
                        await asyncio.to_thread(feature_store.get_feature_view, store.VIEW)
                    except Exception as error:
                        raise KnowledgeUnavailable("knowledge store not loaded yet") from error
                    self.feature_store = feature_store
        return self.feature_store

    async def warm(self) -> None:
        """Attempt registry initialization without making a missing registry fatal to startup."""
        try:
            await self.store()
        except KnowledgeUnavailable:
            pass

    async def chunk(self, chunk_id: str) -> Chunk | None:
        """Read a passage by stable ID without calling the embedding gateway."""
        feature_store = await self.store()
        rows = await asyncio.to_thread(store.read, feature_store, [chunk_id])
        return Chunk(**rows[0]) if rows and rows[0] else None

    async def search(self, request: SearchRequest, audience: Audience | None = None) -> SearchResponse:
        """Embed once, retrieve candidates and filter passages by the audience the endpoint serves."""
        feature_store = await self.store()
        vector = await self.embedder.query(self.client, request.query)
        depth = request.top_k * 3 if audience else request.top_k
        candidates = await asyncio.to_thread(store.search, vector, depth)
        rows = await asyncio.to_thread(store.read, feature_store, [chunk_id for chunk_id, _ in candidates])
        hits = [
            SearchHit(distance=distance, chunk=Chunk(**row))
            for (_, distance), row in zip(candidates, rows)
            if row and (audience is None or row["audience"] in (audience, "both"))
        ]
        return SearchResponse(hits=sorted(hits, key=lambda hit: hit.distance)[: request.top_k])


knowledge = Knowledge()
INSTRUCTIONS = "Read-only payment-gateway knowledge base. Cite the chunk_id of every passage you use."


async def counted(tool: str, call):
    """Count successful and failed MCP calls while preserving their result or exception."""
    try:
        result = await call
    except Exception:
        TOOL_CALLS.labels(tool, "failure").inc()
        raise
    TOOL_CALLS.labels(tool, "success").inc()
    return result


async def find_chunk(chunk_id: str, audience: Audience | None = None) -> Chunk:
    """Resolve a passage visible to the audience or raise the unknown-ID tool error."""
    found = await knowledge.chunk(chunk_id)
    if found is None or (audience is not None and found.audience not in (audience, "both")):
        raise ToolError(f"unknown chunk_id: {chunk_id}")
    return found


def knowledge_server(audience: Audience | None = None) -> MCPServer:
    """Build a knowledge MCP server whose tools see only the passages the endpoint's audience may read."""
    server = MCPServer(name="knowledge", instructions=INSTRUCTIONS)

    @server.tool()
    async def search_knowledge(query: str, top_k: int = 5) -> SearchResponse:
        """Search the payment-gateway knowledge base: decline codes, risk policy, payment lifecycle,
        checkout API, features and support guidance. Returns passages with their chunk_id."""
        request = SearchRequest(query=query, top_k=top_k)
        return await counted("search_knowledge", knowledge.search(request, audience))

    @server.tool()
    async def get_knowledge_chunk(chunk_id: str) -> Chunk:
        """Return one knowledge-base passage by its chunk_id, for example 'decline-codes#high-amount'."""
        return await counted("get_knowledge_chunk", find_chunk(chunk_id, audience))

    return server


def streamable(server: MCPServer, path: str):
    return server.streamable_http_app(
        streamable_http_path=path,
        stateless_http=True,
        json_response=True,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )


mcp = knowledge_server()
merchant_mcp = knowledge_server("merchant")
mcp_app = streamable(mcp, "/mcp")
merchant_mcp_app = streamable(merchant_mcp, "/mcp")


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Share one HTTP client and cancel registry warmup when the application stops."""
    knowledge.embedder = Embedder.from_env()
    async with httpx.AsyncClient(timeout=30.0, transport=httpx.AsyncHTTPTransport(retries=3)) as client:
        knowledge.client = client
        async with mcp.session_manager.run(), merchant_mcp.session_manager.run():
            warming = asyncio.create_task(knowledge.warm())
            try:
                yield
            finally:
                warming.cancel()


app = FastAPI(title="Payment-gateway knowledge API", version="0.1.0", lifespan=lifespan)


@app.exception_handler(KnowledgeUnavailable)
async def knowledge_unavailable(_: Request, error: KnowledgeUnavailable) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": str(error)})


@app.middleware("http")
async def count_requests(request: Request, call_next):
    """Count versioned REST responses using route templates rather than raw IDs."""
    response = await call_next(request)
    route = request.scope.get("route")
    if route is not None and request.url.path.startswith("/v1/"):
        REQUESTS.labels(route.path, str(response.status_code)).inc()
    return response


@app.get("/healthz")
async def healthz() -> dict:
    """Report process liveness independently of external storage."""
    return {"status": "ok"}


def ping() -> None:
    """Check database connectivity with a bounded connection timeout."""
    with psycopg.connect(**store.connection()) as conn:
        conn.execute("SELECT 1")


@app.get("/readyz")
async def readyz() -> dict:
    """Report readiness only when the knowledge database can answer a query."""
    try:
        await asyncio.to_thread(ping)
    except Exception as error:
        raise HTTPException(status_code=503, detail="knowledge store unavailable") from error
    return {"status": "ready"}


@app.get("/v1/chunks/{chunk_id}", response_model=Chunk, responses={404: {"description": "Unknown chunk"}})
async def get_chunk(chunk_id: str = PathParam(pattern=CHUNK_ID, max_length=200)) -> Chunk:
    """Return a validated passage ID or an HTTP 404 when the passage is absent."""
    found = await knowledge.chunk(chunk_id)
    if found is None:
        raise HTTPException(status_code=404, detail="unknown chunk_id")
    return found


app.mount("/metrics", make_asgi_app())
app.mount("/merchant", merchant_mcp_app)
app.mount("/", mcp_app)
