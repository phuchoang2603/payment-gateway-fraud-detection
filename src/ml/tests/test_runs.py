"""Tests for the Kubeflow Pipelines client: starting runs, listing automatic ones and its experiment."""

import io
import json
import urllib.error
from datetime import timedelta

import pytest

from risk_model import runs
from risk_model.cluster import SERVICE_ACCOUNT
from risk_model.runs import PIPELINE, Pipelines


def pipelines(responses):
    """Returns a client whose `call` answers from `responses(method, path, count)`, and its call log."""
    client = Pipelines(base="http://kfp:8888/")
    calls = []

    def call(method, path, body=None):
        calls.append((method, path, body))
        return responses(method, path, len(calls))

    client.call = call
    return client, calls


def test_starting_a_run_uses_the_newest_pipeline_version_and_the_training_account():
    """A started run points at the newest version, carries its parameters and runs as the training account."""

    def responses(method, path, count):
        if path.startswith("/pipelines?"):
            return {"pipelines": [{"display_name": PIPELINE, "pipeline_id": "p1"}]}
        if path.startswith("/pipelines/p1/versions"):
            assert "page_size=1&sort_by=created_at%20desc" in path
            return {"pipeline_versions": [{"pipeline_version_id": "v9"}]}
        if path.startswith("/experiments?"):
            return {"experiments": [{"display_name": "payment-risk", "experiment_id": "e1"}]}
        return {"run_id": "r1"}

    client, calls = pipelines(responses)
    assert client.start("drift-v3-x", "why", {"trigger": "drift"}) == "r1"
    assert calls[-1] == (
        "POST",
        "/runs",
        {
            "display_name": "drift-v3-x",
            "description": "why",
            "experiment_id": "e1",
            "pipeline_version_reference": {"pipeline_id": "p1", "pipeline_version_id": "v9"},
            "runtime_config": {"parameters": {"trigger": "drift"}},
            "service_account": SERVICE_ACCOUNT,
        },
    )


def test_listing_runs_keeps_those_with_the_prefix_and_reads_their_state_and_start():
    """Runs are listed by name prefix with their state and start time as a timezone-aware instant."""

    def responses(method, path, count):
        assert method == "GET" and "namespace=gateway-ml" in path and "display_name" in path
        assert "Z%22%7D" in path and "%2B" not in path
        return {
            "runs": [
                {
                    "display_name": "drift-v3-a",
                    "state": "RUNNING",
                    "created_at": "2026-11-10T08:00:00Z",
                },
                {
                    "display_name": "other",
                    "state": "SUCCEEDED",
                    "created_at": "2026-11-10T07:00:00Z",
                },
                {"display_name": "drift-age-v3-b", "created_at": "2026-11-09T07:00:00+00:00"},
            ]
        }

    client, _ = pipelines(responses)
    found = client.runs("drift-", timedelta(days=7))
    assert [(run["name"], run["state"]) for run in found] == [
        ("drift-v3-a", "RUNNING"),
        ("drift-age-v3-b", ""),
    ]
    assert found[0]["created"].utcoffset().total_seconds() == 0 and found[0]["created"].hour == 8
    assert client.runs("nothing-", timedelta(days=7)) == []


def test_the_experiment_is_created_only_when_missing():
    """The experiment is created only when missing."""

    def responses(method, path, count):
        if method == "GET":
            return {"experiments": []}
        return {"experiment_id": "e1"}

    client, calls = pipelines(responses)
    assert client.experiment() == "e1"
    assert calls[-1] == (
        "POST",
        "/experiments",
        {"display_name": "payment-risk", "namespace": "gateway-ml"},
    )
    existing, made = pipelines(
        lambda *_: {"experiments": [{"display_name": "payment-risk", "experiment_id": "e7"}]}
    )
    assert existing.experiment() == "e7"
    assert [call[0] for call in made] == ["GET"]


class Response(io.BytesIO):
    """A urlopen result that works as a context manager."""


def test_a_call_sends_json_with_the_projected_token_and_decodes_the_answer(monkeypatch, tmp_path):
    """call posts the JSON body with the current token as bearer credential and returns the decoded answer."""
    sent = []
    token = tmp_path / "token"
    token.write_text("token-1\n")

    def urlopen(request, timeout):
        sent.append(
            (
                request.method,
                request.full_url,
                request.data,
                timeout,
                request.get_header("Authorization"),
            )
        )
        return Response(b'{"ok": true}')

    monkeypatch.setattr(runs.urllib.request, "urlopen", urlopen)
    client = Pipelines(base="http://kfp:8888/", token_file=token)
    assert client.call("POST", "/runs", {"a": 1}) == {"ok": True}
    token.write_text("token-2")
    assert client.call("POST", "/runs", {"a": 2})["ok"] is True
    assert sent == [
        ("POST", "http://kfp:8888/apis/v2beta1/runs", b'{"a": 1}', 60, "Bearer token-1"),
        ("POST", "http://kfp:8888/apis/v2beta1/runs", b'{"a": 2}', 60, "Bearer token-2"),
    ]


def test_an_empty_answer_is_an_empty_dict_and_the_base_comes_from_kfp_url(monkeypatch, tmp_path):
    """A delete's empty body decodes to {}, and the API address is the one the chart sets."""
    monkeypatch.setattr(runs.urllib.request, "urlopen", lambda request, timeout: Response(b""))
    monkeypatch.setenv("KFP_URL", "http://other:1/")
    token = tmp_path / "token"
    token.write_text("t")
    client = Pipelines(token_file=token)
    assert client.base == "http://other:1/apis/v2beta1"
    assert client.call("DELETE", "/runs/1") == {}


def test_the_namespace_in_every_query_follows_the_configuration(monkeypatch):
    """Listings and the experiment request use the configured namespace, not a fixed one."""
    monkeypatch.setenv("ML_NAMESPACE", "team")
    seen = []

    def responses(method, path, count):
        seen.append((method, path))
        return {
            "pipelines": [],
            "experiments": [],
            "experiment_id": "e",
        }

    client, _ = pipelines(responses)
    client.experiment()
    assert ("GET", "/experiments?namespace=team&page_size=100") in seen
    assert ("POST", "/experiments") in seen
    assert json.dumps(seen).count("namespace=gateway-ml") == 0


def failing(errors, answer=b"{}"):
    """Returns a urlopen that raises each of `errors` in turn, then answers, and the list of attempts made."""
    attempts = []

    def urlopen(request, timeout):
        attempts.append(request.method)
        if len(attempts) <= len(errors):
            raise errors[len(attempts) - 1]
        return Response(answer)

    return urlopen, attempts


def http_error(code):
    """An HTTP error answer with status `code`."""
    return urllib.error.HTTPError("http://kfp", code, "error", {}, None)


def retrying_client(monkeypatch, tmp_path, urlopen):
    """A client on `urlopen` whose backoff waits are collected instead of slept."""
    token = tmp_path / "token"
    token.write_text("t")
    monkeypatch.setattr(runs.urllib.request, "urlopen", urlopen)
    waited = []
    return Pipelines(base="http://kfp", token_file=token, sleep=waited.append), waited


def test_a_get_is_retried_with_backoff_after_a_transient_error(monkeypatch, tmp_path):
    """A 503 and a reset connection during a reboot are retried and the later answer is returned."""
    urlopen, attempts = failing([http_error(503), ConnectionResetError()], b'{"ok": true}')
    client, waited = retrying_client(monkeypatch, tmp_path, urlopen)
    assert client.call("GET", "/runs") == {"ok": True}
    assert attempts == ["GET"] * 3
    assert waited == [2, 4]


def test_the_last_error_is_raised_once_the_attempts_run_out(monkeypatch, tmp_path):
    """Four failures in a row exhaust the retries, waiting 2, 4 and 8 seconds between them."""
    urlopen, attempts = failing([http_error(503)] * 4)
    client, waited = retrying_client(monkeypatch, tmp_path, urlopen)
    with pytest.raises(urllib.error.HTTPError):
        client.call("GET", "/runs")
    assert len(attempts) == 4
    assert waited == [2, 4, 8]


def test_a_client_error_is_not_retried(monkeypatch, tmp_path):
    """A 4xx answer is the caller's mistake and fails at once."""
    urlopen, attempts = failing([http_error(403)])
    client, waited = retrying_client(monkeypatch, tmp_path, urlopen)
    with pytest.raises(urllib.error.HTTPError):
        client.call("GET", "/runs")
    assert attempts == ["GET"]
    assert waited == []


def test_a_post_is_retried_only_when_the_request_cannot_have_arrived(monkeypatch, tmp_path):
    """A refused connection or a 503 repeats a POST, while a reset after sending could duplicate the run."""
    refused = urllib.error.URLError(ConnectionRefusedError())
    urlopen, attempts = failing([refused, http_error(503)], b'{"run_id": "r"}')
    client, _ = retrying_client(monkeypatch, tmp_path, urlopen)
    assert client.call("POST", "/runs", {}) == {"run_id": "r"}
    assert attempts == ["POST"] * 3

    urlopen, attempts = failing([ConnectionResetError()])
    client, waited = retrying_client(monkeypatch, tmp_path, urlopen)
    with pytest.raises(ConnectionResetError):
        client.call("POST", "/runs", {})
    assert attempts == ["POST"]
    assert waited == []
