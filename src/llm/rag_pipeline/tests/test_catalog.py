import json

import httpx
import pytest

from fraud_rag_pipeline.openmetadata import client as catalog

ROOT = "s3://platform-dev/datasets/payment-gateway/knowledge"


def recorder(tables_present=True):
    calls = []

    def handler(request):
        body = json.loads(request.content) if request.content else None
        calls.append((request.method, request.url.path, body))
        if request.method == "GET":
            if not tables_present:
                return httpx.Response(404, json={})
            return httpx.Response(200, json={"id": "table-id"})
        if request.url.path.endswith(("/lineage", "/status")):
            return httpx.Response(200)
        name = (body or {}).get("name", "")
        fqn = f"{body['service']}.{name}" if body and "service" in body else name
        return httpx.Response(200, json={"id": f"{name or 'x'}-id", "name": name, "fullyQualifiedName": fqn})

    client = httpx.Client(base_url="http://om/api/", transport=httpx.MockTransport(handler))
    return catalog.Catalog(client), calls


def test_success_records_status_corpus_and_one_lineage_edge():
    om, calls = recorder()

    summary = catalog.publish(om, "Succeeded", "run-1", "abc", ROOT)

    paths = [(method, path) for method, path, _ in calls]
    assert ("PUT", "/api/v1/pipelines/argo.rag-knowledge/status") in paths
    corpus = next(body for _, path, body in calls if path == "/api/v1/containers")
    assert corpus["prefix"] == "datasets/payment-gateway/knowledge/abc/"
    edge = next(body for _, path, body in calls if path == "/api/v1/lineage")["edge"]
    assert edge["fromEntity"] == {"id": "knowledge-abc-id", "type": "container"}
    assert edge["toEntity"] == {"id": "table-id", "type": "table"}
    assert edge["lineageDetails"]["pipeline"]["id"] == "rag-knowledge-id"
    assert summary == {"pipeline": "rag-knowledge", "status": "Successful", "lineage_edges": 1}


def test_failure_records_status_only():
    om, calls = recorder()

    summary = catalog.publish(om, "Failed", "run-1", "", ROOT)

    assert [path for _, path, _ in calls] == ["/api/v1/pipelines", "/api/v1/pipelines/argo.rag-knowledge/status"]
    assert summary["status"] == "Failed" and summary["lineage_edges"] == 0


def test_success_without_version_or_table_fails():
    with pytest.raises(ValueError):
        catalog.publish(recorder()[0], "Succeeded", "run-1", "", ROOT)
    with pytest.raises(httpx.HTTPStatusError):
        catalog.publish(recorder(tables_present=False)[0], "Succeeded", "run-1", "abc", ROOT)
