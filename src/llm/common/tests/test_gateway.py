import asyncio

import httpx
import pytest

from fraud_rag_common import gateway
from fraud_rag_common.gateway import DIMENSION, QUERY_ATTEMPTS, QUERY_INSTRUCTION, Embedder


def vector(value=1.0):
    return [value] + [0.0] * (DIMENSION - 1)


@pytest.fixture
def token(tmp_path):
    path = tmp_path / "token"
    path.write_text("key\n")
    return path


def embedder_with(handler, monkeypatch, token):
    monkeypatch.setattr(gateway.time, "sleep", lambda seconds: None)
    real_client = httpx.Client

    def client(**kwargs):
        kwargs.pop("transport", None)
        return real_client(transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr(gateway.httpx, "Client", client)
    return Embedder("http://gateway", str(token), "qwen3-embedding", batch_size=2)


def test_documents_are_batched_ordered_and_normalized(monkeypatch, token):
    seen = []

    def handler(request):
        body = request.read().decode()
        seen.append(body)
        count = body.count('"t')
        data = [{"index": i, "embedding": vector(2.0)} for i in reversed(range(count))]
        return httpx.Response(200, json={"data": data})

    vectors = embedder_with(handler, monkeypatch, token).documents(["t1", "t2", "t3"])

    assert len(seen) == 2 and len(vectors) == 3
    assert vectors[0][0] == pytest.approx(1.0)


def test_rate_limited_batches_are_retried(monkeypatch, token):
    responses = [
        httpx.Response(429, headers={"retry-after": "1"}),
        httpx.Response(200, json={"data": [{"index": 0, "embedding": vector()}]}),
    ]

    vectors = embedder_with(lambda request: responses.pop(0), monkeypatch, token).documents(["t1"])

    assert len(vectors) == 1 and not responses


def query_with(handler, token):
    async def call():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await Embedder("http://gateway", str(token), "qwen3-embedding").query(client, "why declined")

    return asyncio.run(call())


def test_a_query_retries_a_rate_limited_response(token):
    responses = [
        httpx.Response(429, headers={"retry-after": "0"}),
        httpx.Response(200, json={"data": [{"index": 0, "embedding": vector()}]}),
    ]

    assert query_with(lambda request: responses.pop(0), token)[0] == pytest.approx(1.0)
    assert not responses


def test_a_query_gives_up_after_its_attempts(token):
    calls = []

    def unavailable(request):
        calls.append(1)
        return httpx.Response(503, headers={"retry-after": "0"})

    with pytest.raises(httpx.HTTPStatusError):
        query_with(unavailable, token)
    assert len(calls) == QUERY_ATTEMPTS


def test_a_retry_after_past_the_budget_fails_at_once(token):
    calls = []

    def throttled(request):
        calls.append(1)
        return httpx.Response(429, headers={"retry-after": "120"})

    with pytest.raises(httpx.HTTPStatusError):
        query_with(throttled, token)
    assert len(calls) == 1


def test_wrong_dimension_is_rejected(monkeypatch, token):
    handler = lambda request: httpx.Response(200, json={"data": [{"index": 0, "embedding": [1.0, 0.0]}]})  # noqa: E731

    with pytest.raises(ValueError, match="dimension"):
        embedder_with(handler, monkeypatch, token).documents(["t1"])


def test_queries_carry_the_instruction(monkeypatch, token):
    bodies = []

    def handler(request):
        bodies.append(request.read().decode())
        return httpx.Response(200, json={"data": [{"index": 0, "embedding": vector()}]})

    embedder_with(handler, monkeypatch, token).queries(["why declined"])

    assert QUERY_INSTRUCTION.split("\n")[0] in bodies[0]


def test_the_bearer_token_is_read_for_every_request(monkeypatch, token):
    """A rotated projected token is used by the next request without rebuilding the client."""
    headers = []

    def handler(request):
        headers.append(request.headers["authorization"])
        token.write_text("rotated\n")
        return httpx.Response(200, json={"data": [{"index": 0, "embedding": vector()}]})

    embedder = embedder_with(handler, monkeypatch, token)
    embedder.documents(["a"])
    embedder.documents(["b"])

    assert headers == ["Bearer key", "Bearer rotated"]
