"""The Kubeflow Pipelines REST calls that start retraining runs and list the ones that were started."""

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from risk_model.cluster import MODEL_NAME, SERVICE_ACCOUNT, namespace

PIPELINE = "payment-risk-training"
EXPERIMENT = MODEL_NAME
TOKEN_FILE = "/var/run/secrets/kubeflow/pipelines/token"
RETRY_DELAYS = (2, 4, 8)
UNAVAILABLE = (502, 503, 504)


def transient(error, method):
    """Tells whether `error` from a `method` request is worth another attempt.

    A request that was not delivered is safe to repeat whatever its method: a gateway error or a refused
    connection. Anything that may have reached the server is repeated only for GET, so a reset after the
    send cannot start a second training run.
    """
    if isinstance(error, urllib.error.HTTPError):
        return error.code in UNAVAILABLE
    cause = error.reason if isinstance(error, urllib.error.URLError) else error
    if isinstance(cause, ConnectionRefusedError):
        return True
    return method == "GET" and isinstance(cause, (OSError, TimeoutError))


class Pipelines:
    """A small client for the Kubeflow Pipelines v2 REST API.

    `base` is the API server address, `KFP_URL` when omitted. `token_file` holds the projected ServiceAccount
    token that authenticates each request; it is read per request because the kubelet rotates it. `sleep`
    waits between the attempts of a call that failed transiently.
    """

    def __init__(self, base=None, token_file=TOKEN_FILE, sleep=time.sleep):
        self.base = (base or os.environ["KFP_URL"]).rstrip("/") + "/apis/v2beta1"
        self.token_file = token_file
        self.sleep = sleep

    def call(self, method, path, body=None):
        """Sends one JSON request and returns the decoded answer, or an empty dict for no body.

        Transient failures are retried after each of `RETRY_DELAYS`; the last error is raised once they run out.
        """
        for delay in RETRY_DELAYS:
            try:
                return self.send(method, path, body)
            except (urllib.error.URLError, OSError) as error:
                if not transient(error, method):
                    raise
                self.sleep(delay)
        return self.send(method, path, body)

    def send(self, method, path, body):
        """Sends one JSON request once."""
        request = urllib.request.Request(
            self.base + path,
            data=None if body is None else json.dumps(body).encode(),
            method=method,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.token()}",
            },
        )
        with urllib.request.urlopen(request, timeout=60) as response:
            text = response.read()
        return json.loads(text) if text else {}

    def token(self):
        """Returns the current projected ServiceAccount token the API server accepts for this caller."""
        with open(self.token_file, encoding="utf-8") as handle:
            return handle.read().strip()

    def experiment(self):
        """Returns the ID of the experiment the runs belong to, creating it if needed."""
        found = self.call("GET", f"/experiments?namespace={namespace()}&page_size=100").get(
            "experiments", []
        )
        match = next((e for e in found if e["display_name"] == EXPERIMENT), None)
        return (
            match
            or self.call(
                "POST", "/experiments", {"display_name": EXPERIMENT, "namespace": namespace()}
            )
        )["experiment_id"]

    def runs(self, prefix, window):
        """Returns the runs whose name starts with `prefix` created within `window`, as dicts with their name, state and start."""
        since = datetime.now(timezone.utc) - window
        filter_ = {
            "predicates": [
                {"key": "display_name", "operation": "IS_SUBSTRING", "string_value": prefix},
                {
                    "key": "created_at",
                    "operation": "GREATER_THAN",
                    "timestamp_value": since.strftime("%Y-%m-%dT%H:%M:%SZ"),
                },
            ]
        }
        query = urllib.parse.quote(json.dumps(filter_))
        listing = self.call("GET", f"/runs?namespace={namespace()}&page_size=100&filter={query}")
        return [
            {
                "name": run["display_name"],
                "state": run.get("state", ""),
                "created": datetime.fromisoformat(run["created_at"].replace("Z", "+00:00")),
            }
            for run in listing.get("runs", [])
            if run["display_name"].startswith(prefix)
        ]

    def start(self, name, description, parameters):
        """Starts the newest `payment-risk-training` version with `parameters` and returns the run's ID."""
        pipelines = self.call("GET", f"/pipelines?namespace={namespace()}&page_size=100")
        pipeline = next(p for p in pipelines["pipelines"] if p["display_name"] == PIPELINE)
        path = (
            f"/pipelines/{pipeline['pipeline_id']}/versions?page_size=1&sort_by=created_at%20desc"
        )
        version = self.call("GET", path)["pipeline_versions"][0]
        body = {
            "display_name": name,
            "description": description,
            "experiment_id": self.experiment(),
            "pipeline_version_reference": {
                "pipeline_id": pipeline["pipeline_id"],
                "pipeline_version_id": version["pipeline_version_id"],
            },
            "runtime_config": {"parameters": parameters},
            "service_account": SERVICE_ACCOUNT,
        }
        return self.call("POST", "/runs", body)["run_id"]
