"""The hourly drift check: reads the drift API and starts one bounded retraining run when the rule says so."""

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone

from risk_model.drift import PREFIX, decide, load_policy
from risk_model.runs import Pipelines


def fetch(base, window):
    """Returns the drift API's answer for one window, or None when no version serves."""
    try:
        with urllib.request.urlopen(
            f"{base.rstrip('/')}/v1/drift?window={window}", timeout=30
        ) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise


def parameters(trigger):
    """Returns the pipeline parameters of a started run: the window sizes from the environment and what started it."""
    return {
        "train_days": int(os.environ.get("TRAIN_DAYS", "56")),
        "validation_days": int(os.environ.get("VALIDATION_DAYS", "14")),
        "test_days": int(os.environ.get("TEST_DAYS", "14")),
        "lag_days": int(os.environ.get("LAG_DAYS", "1")),
        "trigger": trigger,
    }


def check(base, pipelines, policy, now):
    """Decides once and starts a run if needed; returns what was decided and why.

    Without a serving version the run bootstraps the first model.
    """
    short, long = fetch(base, "6h"), fetch(base, "24h")
    serving = short is not None and long is not None
    start, reason = decide(
        short["assessment"] if serving else None,
        long["assessment"] if serving else None,
        runs=pipelines.runs(PREFIX),
        trained=datetime.fromisoformat(long["created"]) if serving else None,
        now=now,
        policy=policy,
    )
    outcome = {
        "version": long["version"] if serving else None,
        "start": start,
        "reason": reason,
        "states": [short["assessment"]["state"], long["assessment"]["state"]] if serving else [],
        "over": long["assessment"].get("over", []) if serving else [],
    }
    if start:
        if serving:
            label = f"{'age-' if reason == 'age' else ''}{long['version']}"
            description = f"{reason}: {json.dumps(outcome['over'])} over {long['assessment']['samples']:.0f} requests"
        else:
            label, description = "bootstrap", "bootstrap: no version serves"
        outcome["run"] = pipelines.start(
            f"{PREFIX}{label}-{now:%Y%m%d%H}", description, parameters(reason)
        )
    return outcome


def main():
    """Runs one check against `DRIFT_URL` and prints the outcome as JSON."""
    outcome = check(
        os.environ["DRIFT_URL"],
        Pipelines(),
        load_policy(os.environ.get("DRIFT_POLICY", "")),
        datetime.now(timezone.utc),
    )
    print(json.dumps(outcome), flush=True)


if __name__ == "__main__":
    main()
