import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from fraud_feast import lake, verify_online


def test_json_round_trips_through_files_and_reports_missing(tmp_path):
    target = tmp_path / "runs" / "report.json"
    assert lake.read_json(str(target)) is None
    lake.write_json(str(target), {"rows": 3, "at": datetime(2026, 8, 1, tzinfo=UTC)})
    assert lake.read_json(str(target)) == {"rows": 3, "at": "2026-08-01 00:00:00+00:00"}
    assert not target.with_suffix(".pending").exists()


def test_json_round_trips_through_object_storage(monkeypatch):
    stored = {}
    client = MagicMock()
    client.exceptions.NoSuchKey = KeyError
    client.put_object.side_effect = lambda **kwargs: stored.update({kwargs["Key"]: kwargs["Body"]})

    def get_object(Bucket, Key):
        if Key not in stored:
            raise KeyError(Key)
        return {"Body": SimpleNamespace(read=lambda: stored[Key])}

    client.get_object.side_effect = get_object
    monkeypatch.setattr(lake, "s3", lambda: client)
    assert lake.read_json("s3://bucket/runs/missing.json") is None
    lake.write_json("s3://bucket/runs/report.json", {"gate": True})
    assert stored == {"runs/report.json": b'{"gate": true}'}
    assert lake.read_json("s3://bucket/runs/report.json") == {"gate": True}


def online_response(names, values, timestamps):
    from feast.protos.feast.serving.ServingService_pb2 import GetOnlineFeaturesResponse
    from feast.protos.feast.types.Value_pb2 import Value

    proto = GetOnlineFeaturesResponse()
    proto.metadata.feature_names.val.extend(names)
    for value, timestamp in zip(values, timestamps):
        result = proto.results.add()
        result.values.append(Value(int64_val=value) if value is not None else Value())
        result.event_timestamps.add().FromDatetime(timestamp)
    return SimpleNamespace(proto=proto)


AT = datetime(2026, 8, 1, tzinfo=UTC)


def sampled(monkeypatch, value, timestamp, *, names=None):
    monkeypatch.setattr(verify_online, "VIEW_FIELDS", {"customer": ["attempt_count_7d"]})
    store = MagicMock()
    names = names or ["customer__attempt_count_7d"]
    store.get_online_features.return_value = online_response(names, [value], [timestamp])
    row = {
        "integration_id": "i",
        "customer_id": "c",
        "attempt_count_7d": 3,
        "event_timestamp": AT.isoformat(),
    }
    return store, {"samples": {"customer": [row]}}


@pytest.mark.parametrize(
    ("value", "timestamp", "names", "error"),
    [
        (3, AT, None, None),
        (4, AT, None, "value differs"),
        (3, datetime(2026, 8, 2, tzinfo=UTC), None, "event time"),
        (3, AT, ["customer__other"], "omitted"),
    ],
)
def test_verify_online_compares_every_sampled_value(monkeypatch, value, timestamp, names, error):
    store, report = sampled(monkeypatch, value, timestamp, names=names)
    if error:
        with pytest.raises(ValueError, match=error):
            verify_online.validate(store, report)
    else:
        assert verify_online.validate(store, report) == 1
        _, kwargs = store.get_online_features.call_args
        assert kwargs["entity_rows"] == [
            {"integration_id": "i", "customer_id": "c", "payment_method_fingerprint": ""}
        ]


def test_verify_online_main_records_the_check(monkeypatch, tmp_path):
    report = tmp_path / "report.json"
    monkeypatch.setenv("RUN_REPORT", str(report))
    with pytest.raises(ValueError, match="missing"):
        verify_online.main()
    report.write_text(json.dumps({"samples": {}}))
    monkeypatch.setattr(verify_online, "store", lambda **_: MagicMock())
    verify_online.main()
    assert json.loads(report.read_text()) == {"samples": {}, "sampled": 0, "checked": True}


def test_registry_store_raises_other_client_errors():
    from fraud_feast.registry import PrefixS3RegistryStore

    store = PrefixS3RegistryStore.__new__(PrefixS3RegistryStore)
    store._bucket, store._key, store._uri = "bucket", "key", MagicMock()
    store.s3_client = MagicMock()
    store.s3_client.Object.return_value.get.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied"}}, "GetObject"
    )
    with pytest.raises(ClientError):
        store.get_registry_proto()
