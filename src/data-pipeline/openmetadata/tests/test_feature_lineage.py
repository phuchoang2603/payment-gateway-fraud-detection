import json
from pathlib import Path

import yaml

from openmetadata import integrations, lineage, publish

ROOT = Path(__file__).resolve().parents[4]


def test_feature_lineage_traces_the_journal_from_silver_and_kafka():
    edges = lineage.edges("v19")
    streaming = lineage.Node("pipeline", lineage.pipeline_fqn("fraud-streaming"))
    journal = set(lineage.GOLD_JOURNAL)
    assert {edge.source for edge in edges if edge.target == streaming} == {
        lineage.topic("payments.events.v1"),
        lineage.SILVER_EVENTS,
    }
    assert {edge.target for edge in edges if edge.source == streaming} >= journal
    assert {edge.target for edge in edges if edge.pipeline == "feature-backfill"} == journal
    assert {edge.source for edge in edges if edge.pipeline == "feast-materialize"} == journal
    assert not any(edge.pipeline == "feature-writer" and edge.target.kind == "table" for edge in edges)
    assert all("redis" not in edge.target.fqn.lower() for edge in edges)


def test_history_and_materialization_reports_keep_governance_parameters(tmp_path):
    for report in (
        {"start": "2025-09-01", "end": "2025-10-01", "sampled": 12, "since": "2025-09-01", "checked": True},
        {
            "start": "2025-09-01",
            "end": "2025-10-01",
            "job_state": "FINISHED",
            "counts": {"rejects": 1},
            "seed": {"events_per_second": 12},
        },
    ):
        path = tmp_path / "report.json"
        path.write_text(json.dumps(report))
        parameters = publish.run_parameters(str(path))
        assert all(parameters[key] == value for key, value in report.items())
    assert publish.run_parameters(str(tmp_path / "missing.json")) is None


def test_flink_connector_native_workflow_and_journal_discovery(tmp_path, monkeypatch):
    values = yaml.safe_load((ROOT / "infra/charts/data-pipelines/values.yaml").read_text())
    connectors = values["catalog"]["connectors"]
    path = tmp_path / "connectors.json"
    path.write_text(json.dumps(connectors))
    monkeypatch.setenv("METADATA_CONNECTORS_FILE", str(path))
    monkeypatch.setenv("OPENMETADATA_URL", "http://metadata/api")
    monkeypatch.setenv("OPENMETADATA_TOKEN", "ci-placeholder")
    workflow = integrations.workflow("flink")
    assert workflow["source"]["serviceConnection"]["config"]["type"] == "Flink"
    patterns = connectors["kafka"]["source"]["sourceConfig"]["config"]["topicFilterPattern"]["includes"]
    assert any("feature-updates" in pattern for pattern in patterns)
    assert any("feature-rejects" in pattern for pattern in patterns)
