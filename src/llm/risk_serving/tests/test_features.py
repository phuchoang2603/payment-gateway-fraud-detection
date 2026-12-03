import asyncio
import json
from datetime import timedelta

import httpx
import pytest
from conftest import NOW, feast_response

from fraud_risk_serving.features import VIEW_FIELDS, customer_features, features
from fraud_risk_serving.upstream import UpstreamTimeout


@pytest.mark.parametrize(
    "age,status",
    [(timedelta(days=30, hours=12, seconds=1), "expired"), (timedelta(seconds=-1), "future")],
)
def test_unavailable_views_have_no_values_and_clear_derived_ratios(request_input, age, status):
    response = feast_response(NOW - age)

    async def call():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, json=response))
        ) as client:
            return await features(client, "http://feast", request_input, NOW)

    views = asyncio.run(call())["views"]
    assert views["customer"] == {"status": status, "event_timestamp": (NOW - age).isoformat(), "values": {}}
    assert views["request_features"]["values"]["customer_amount_to_30d_avg"] is None


def test_missing_rows_are_distinct_from_zero_history(request_input):
    response = feast_response()
    for name, field in zip(response["metadata"]["feature_names"], response["results"]):
        if name.startswith("customer__"):
            field.update(values=[None], statuses=["NOT_FOUND"], event_timestamps=["1970-01-01T00:00:00Z"])

    async def call():
        def upstream(request):
            body = json.loads(request.content)
            assert body["entities"]["payment_method_fingerprint"] == [request_input.payment_method_fingerprint]
            assert body["full_feature_names"] is True
            return httpx.Response(200, json=response)

        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            return await features(client, "http://feast", request_input, NOW)

    views = asyncio.run(call())["views"]
    assert views["customer"]["status"] == "missing"
    assert views["customer"]["values"] == {}
    assert views["payment_method"]["status"] == "available"
    assert views["request_features"]["values"]["customer_amount_to_30d_avg"] is None


def test_malformed_view_is_an_error_not_an_available_partial_row(request_input):
    response = feast_response()
    response["results"][0]["values"] = [-1]

    async def call():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, json=response))
        ) as client:
            return await features(client, "http://feast", request_input, NOW)

    view = asyncio.run(call())["views"]["customer"]
    assert view == {"status": "error", "values": {}}


@pytest.mark.parametrize(("error", "timed_out"), [(httpx.ReadTimeout, True), (httpx.ConnectError, False)])
def test_unreachable_store_returns_no_partial_features(request_input, error, timed_out):
    def fail(request):
        raise error("private address", request=request)

    async def call():
        async with httpx.AsyncClient(transport=httpx.MockTransport(fail)) as client:
            return await features(client, "http://feast", request_input, NOW)

    with pytest.raises(ValueError, match="feature store read failed") as raised:
        asyncio.run(call())
    assert isinstance(raised.value, UpstreamTimeout) is timed_out


def customer_response(timestamp=NOW):
    response = feast_response(timestamp)
    keep = [i for i, n in enumerate(response["metadata"]["feature_names"]) if n.startswith("customer__")]
    return {
        "metadata": {"feature_names": [response["metadata"]["feature_names"][i] for i in keep]},
        "results": [response["results"][i] for i in keep],
    }


def call_customer(handler):
    async def call():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await customer_features(client, "http://feast", "merchant", "customer", NOW)

    return asyncio.run(call())


def test_customer_features_ask_feast_for_explicit_refs_keyed_by_integration_and_customer():
    seen = {}

    def upstream(request):
        seen.update(json.loads(request.content))
        return httpx.Response(200, json=customer_response())

    result = call_customer(upstream)
    assert seen["entities"] == {"integration_id": ["merchant"], "customer_id": ["customer"]}
    assert "feature_service" not in seen
    assert set(seen["features"]) == {f"customer:{name}" for name in VIEW_FIELDS["customer"]}
    assert set(result.views) == {"customer"}
    assert result.views["customer"].status == "available"
    assert result.views["customer"].values["attempt_count_5m"] == 1


@pytest.mark.parametrize(
    "age,status",
    [
        (timedelta(0), "available"),
        (timedelta(days=30, hours=12), "available"),
        (timedelta(days=30, hours=12, seconds=1), "expired"),
        (timedelta(seconds=-1), "future"),
    ],
)
def test_customer_view_staleness_boundary(age, status):
    result = call_customer(lambda _: httpx.Response(200, json=customer_response(NOW - age)))
    assert result.views["customer"].status == status
    if status != "available":
        assert result.views["customer"].values == {}


def test_customer_without_rows_is_missing_not_zero():
    response = customer_response()
    for field in response["results"]:
        field.update(values=[None], statuses=["NOT_FOUND"], event_timestamps=["1970-01-01T00:00:00Z"])
    views = call_customer(lambda _: httpx.Response(200, json=response)).views
    assert {view.status for view in views.values()} == {"missing"}
    assert all(view.values == {} for view in views.values())


@pytest.mark.parametrize("body", [b"not json", b'{"metadata": {"feature_names": ["a"]}, "results": []}'])
def test_customer_malformed_store_response_is_rejected(body):
    with pytest.raises(ValueError, match="malformed response"):
        call_customer(lambda _: httpx.Response(200, content=body))
