import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from conftest import feast_response, inference, model_config, reference
from fastapi.testclient import TestClient

from fraud_risk_serving.app import create_app
from fraud_risk_serving.drivers import NOTICE

HEADERS = {"Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2025-06-18"}


def rpc(client, method, params=None):
    response = client.post(
        "/mcp", headers=HEADERS, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}
    )
    assert response.status_code == 200
    return response.json()["result"]


@pytest.mark.parametrize("missing", [False, True])
def test_mcp_reads_and_scores_with_observable_success_and_failure(request_input, missing):
    broken = False

    def upstream(request):
        if request.url.path.endswith("get-online-features"):
            response = feast_response(datetime.now(UTC) - timedelta(minutes=1))
            if missing:
                for name, field in zip(response["metadata"]["feature_names"], response["results"]):
                    if name.startswith("customer__"):
                        field.update(values=[None], statuses=["NOT_FOUND"], event_timestamps=["1970-01-01T00:00:00Z"])
            return httpx.Response(200, json=response)
        if broken:
            return httpx.Response(503)
        if request.url.path.endswith("config"):
            return httpx.Response(200, json=model_config())
        if request.url.path.endswith("infer"):
            return httpx.Response(200, **inference())
        return httpx.Response(200, json=reference())

    with TestClient(create_app(httpx.MockTransport(upstream))) as client:
        assert (
            'risk_mcp_tool_calls_total{outcome="success",tool="score_payment_risk"} 0.0'
            in client.get("/metrics/").text
        )
        rpc(
            client,
            "initialize",
            {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "ci", "version": "1"}},
        )
        tools = rpc(client, "tools/list")["tools"]
        assert {tool["name"] for tool in tools} == {"get_risk_features", "score_payment_risk"}
        assert all(tool["annotations"]["readOnlyHint"] for tool in tools)
        arguments = {"request": request_input.model_dump(mode="json")}
        feature_result = rpc(client, "tools/call", {"name": "get_risk_features", "arguments": arguments})
        assert set(feature_result["structuredContent"]["views"]) == {
            "customer",
            "payment_method",
            "request_features",
        }
        success = rpc(client, "tools/call", {"name": "score_payment_risk", "arguments": arguments})
        assert not success.get("isError", False)
        assert success["structuredContent"]["drivers_notice"] == NOTICE
        assert success["structuredContent"]["model_version"] == "4"
        assert success["structuredContent"]["score"] == 0.8
        assert success["structuredContent"]["decline_threshold"] == 0.7
        assert success["structuredContent"]["at_or_above_decline_threshold"] is True
        assert success["structuredContent"]["views"]["customer"]["status"] == ("missing" if missing else "available")
        broken = True
        failure = rpc(client, "tools/call", {"name": "score_payment_risk", "arguments": arguments})
        assert failure["isError"] is True
        assert "model server" in json.dumps(failure)
        assert "structuredContent" not in failure
        metrics = client.get("/metrics/").text
        assert 'risk_mcp_tool_calls_total{outcome="success",tool="score_payment_risk"} 1.0' in metrics
        assert 'risk_mcp_tool_calls_total{outcome="failure",tool="score_payment_risk"} 1.0' in metrics
        assert 'risk_tool_latency_seconds_count{tool="score_payment_risk"} 2.0' in metrics
        status = "missing" if missing else "available"
        assert f'risk_view_status_total{{status="{status}",view="customer"}} 3.0' in metrics


@pytest.mark.parametrize(("error", "status"), [(httpx.ReadTimeout, "timeout"), (httpx.ConnectError, "error")])
def test_feature_store_failures_are_counted_by_their_kind(request_input, error, status):
    def unreachable(request):
        raise error("private address", request=request)

    with TestClient(create_app(httpx.MockTransport(unreachable))) as client:
        rpc(
            client,
            "initialize",
            {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "ci", "version": "1"}},
        )
        failure = rpc(
            client,
            "tools/call",
            {"name": "get_risk_features", "arguments": {"request": request_input.model_dump(mode="json")}},
        )
        metrics = client.get("/metrics/").text

    assert failure["isError"] is True
    assert f'risk_view_status_total{{status="{status}",view="customer"}} 1.0' in metrics


def customer_upstream(request):
    response = feast_response(datetime.now(UTC) - timedelta(minutes=1))
    keep = [i for i, n in enumerate(response["metadata"]["feature_names"]) if n.startswith("customer__")]
    return httpx.Response(
        200,
        json={
            "metadata": {"feature_names": [response["metadata"]["feature_names"][i] for i in keep]},
            "results": [response["results"][i] for i in keep],
        },
    )


def test_customer_features_route_returns_typed_views_and_counts_the_call():
    with TestClient(create_app(httpx.MockTransport(customer_upstream))) as client:
        response = client.get("/v1/customers/customer-1/features", params={"integration_id": "merchant"})
        assert response.status_code == 200
        body = response.json()
        assert body["customer_id"] == "customer-1"
        assert body["integration_id"] == "merchant"
        assert set(body["views"]) == {"customer"}
        assert body["views"]["customer"]["status"] == "available"
        metrics = client.get("/metrics/").text
        assert 'risk_mcp_tool_calls_total{outcome="success",tool="customer_features"} 1.0' in metrics
        assert 'risk_view_status_total{status="available",view="customer"} 1.0' in metrics


@pytest.mark.parametrize(
    "path,params",
    [
        ("/v1/customers/customer-1/features", {}),
        ("/v1/customers/customer-1/features", {"integration_id": ""}),
        ("/v1/customers/customer-1/features", {"integration_id": "x" * 201}),
        (f"/v1/customers/{'c' * 201}/features", {"integration_id": "merchant"}),
    ],
)
def test_customer_features_route_rejects_invalid_identifiers(path, params):
    with TestClient(create_app(httpx.MockTransport(customer_upstream))) as client:
        assert client.get(path, params=params).status_code == 422


def test_customer_features_route_maps_store_failure_to_bad_gateway():
    with TestClient(create_app(httpx.MockTransport(lambda _: httpx.Response(503)))) as client:
        response = client.get("/v1/customers/customer-1/features", params={"integration_id": "merchant"})
        assert response.status_code == 502
        assert "feature store" in response.json()["detail"]
        assert (
            'risk_mcp_tool_calls_total{outcome="failure",tool="customer_features"} 1.0' in client.get("/metrics/").text
        )
