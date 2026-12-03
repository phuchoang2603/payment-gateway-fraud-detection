import asyncio
import math
import os
import time
from pathlib import Path

import httpx

DIMENSION = 1024
RETRYABLE = {429, 502, 503, 504}
ATTEMPTS = 6
QUERY_ATTEMPTS = 3
QUERY_BUDGET = 20.0
QUERY_INSTRUCTION = (
    "Instruct: Given a question about payment-gateway fraud operations, retrieve the passages that answer it\nQuery: "
)


def retry_delay(response: httpx.Response, attempt: int) -> float:
    retry_after = response.headers.get("retry-after", "")
    return float(retry_after) if retry_after.isdigit() else min(60.0, 2.0 ** (attempt + 2))


def normalize(vector: list[float]) -> list[float]:
    norm = math.sqrt(sum(value * value for value in vector))
    if not norm or not math.isfinite(norm):
        raise ValueError("embedding has no finite, non-zero norm")
    return [value / norm for value in vector]


class Embedder:
    def __init__(self, url: str, token_file: str, model: str, batch_size: int = 32, timeout: float = 120.0):
        self.endpoint = url.rstrip("/") + "/v1/embeddings"
        self.token_file = token_file
        self.model = model
        self.batch_size = batch_size
        self.timeout = timeout

    @classmethod
    def from_env(cls) -> "Embedder":
        return cls(os.environ["GATEWAY_URL"], os.environ["GATEWAY_TOKEN_FILE"], os.environ["EMBEDDING_MODEL"])

    def _headers(self) -> dict[str, str]:
        # NOTE: the projected ServiceAccount token rotates before it expires, so it is read for every request.
        return {"Authorization": f"Bearer {Path(self.token_file).read_text().strip()}"}

    def _vectors(self, payload: dict) -> list[list[float]]:
        data = sorted(payload["data"], key=lambda item: item["index"])
        vectors = [normalize(item["embedding"]) for item in data]
        if any(len(vector) != DIMENSION for vector in vectors):
            raise ValueError(f"embedding dimension is not {DIMENSION}")
        return vectors

    def documents(self, texts: list[str]) -> list[list[float]]:
        transport = httpx.HTTPTransport(retries=3)
        vectors = []
        with httpx.Client(transport=transport, timeout=self.timeout) as client:
            for start in range(0, len(texts), self.batch_size):
                batch = texts[start : start + self.batch_size]
                vectors += self._vectors(self._post(client, batch))
        if len(vectors) != len(texts):
            raise ValueError("embedding count does not match input count")
        return vectors

    def _post(self, client: httpx.Client, batch: list[str]) -> dict:
        for attempt in range(ATTEMPTS):
            response = client.post(self.endpoint, headers=self._headers(), json={"model": self.model, "input": batch})
            if response.status_code not in RETRYABLE or attempt == ATTEMPTS - 1:
                response.raise_for_status()
                return response.json()
            time.sleep(retry_delay(response, attempt))
        raise RuntimeError("unreachable")

    def queries(self, texts: list[str]) -> list[list[float]]:
        return self.documents([QUERY_INSTRUCTION + text for text in texts])

    async def query(self, client: httpx.AsyncClient, text: str) -> list[float]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + QUERY_BUDGET
        async with asyncio.timeout_at(deadline):
            for attempt in range(QUERY_ATTEMPTS):
                response = await client.post(
                    self.endpoint,
                    headers=self._headers(),
                    json={"model": self.model, "input": [QUERY_INSTRUCTION + text]},
                )
                if response.status_code not in RETRYABLE or attempt == QUERY_ATTEMPTS - 1:
                    break
                delay = retry_delay(response, attempt)
                if loop.time() + delay >= deadline:
                    break
                await asyncio.sleep(delay)
        response.raise_for_status()
        return self._vectors(response.json())[0]
