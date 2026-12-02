from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from confluent_kafka import TopicPartition

from fraud_feast import stream_writer
from fraud_feast.contract import DEFINITION, SHA256, VIEW_FIELDS
from fraud_feast.contracts.features.v3.features_pb2 import (
    COVERAGE_COMPLETE,
    COVERAGE_UNKNOWN,
    ENTITY_VIEW_CUSTOMER,
    ENTITY_VIEW_METHOD,
    ENTITY_VIEW_UNSPECIFIED,
    SnapshotUpdate,
)
from fraud_feast.repo import KEYS

ANCHOR = datetime(2026, 8, 1, tzinfo=UTC)
COVERAGE_BY_SUFFIX = {
    "5m": "five_minutes",
    "1h": "one_hour",
    "24h": "twenty_four_hours",
    "7d": "seven_days",
    "30d": "thirty_days",
}
CUSTOMER_VALUES = {
    "attempt_count_5m": 3,
    "attempt_count_1h": 5,
    "attempt_count_24h": 8,
    "distinct_device_count_24h": 2,
}
METHOD_VALUES = {"attempt_count_5m": 3, "attempt_count_1h": 5, "attempt_count_24h": 8}


def snapshot(view, values, *, unknown=None, anchor=ANCHOR, revision=1):
    """Covers every window the values name, unless the test states the unknown windows."""
    name = "customer" if view == ENTITY_VIEW_CUSTOMER else "method"
    named = {key.rsplit("_", 1)[1] for key in values}
    if unknown is None:
        unknown = [suffix for suffix in COVERAGE_BY_SUFFIX if suffix not in named]
    update = SnapshotUpdate(
        definition={"version": DEFINITION, "sha256": SHA256},
        run_id="run",
        view=view,
        integration_id="i",
        entity_id="entity",
        revision=revision,
        coverage={
            COVERAGE_BY_SUFFIX[suffix]: (
                COVERAGE_UNKNOWN if suffix in unknown else COVERAGE_COMPLETE
            )
            for suffix in COVERAGE_BY_SUFFIX
        },
        **{name: values},
    )
    update.anchor.FromDatetime(anchor)
    return update


def message(update, offset=0):
    return SimpleNamespace(
        value=lambda: update.SerializeToString(deterministic=True),
        partition=lambda: 0,
        offset=lambda: offset,
        error=lambda: None,
    )


@pytest.mark.parametrize(
    ("view", "scope", "values"),
    [
        (ENTITY_VIEW_CUSTOMER, "customer", CUSTOMER_VALUES),
        (ENTITY_VIEW_METHOD, "payment_method", METHOD_VALUES),
    ],
)
def test_decode_keys_the_row_by_natural_key_at_the_anchor(view, scope, values):
    update = snapshot(view, values, unknown=("7d", "30d"))
    decoded_scope, row = stream_writer.decode(message(update))
    assert decoded_scope == scope
    assert row["integration_id"] == "i"
    assert row[KEYS[scope]] == "entity"
    assert row["event_timestamp"] == ANCHOR
    assert row["revision"] == 1
    assert row["attempt_count_24h"] == 8
    assert row["attempt_count_7d"] is None
    assert row["attempt_count_30d"] is None


def seven_days(decided, rate):
    """Customer values with complete 7d coverage, `decided` decisions and an optional decline rate."""
    values = {
        **CUSTOMER_VALUES,
        **{
            field: 1
            for field in VIEW_FIELDS["customer"]
            if field.endswith("_7d") and not field.startswith("decline_rate_")
        },
        "decided_count_7d": decided,
        "declined_count_7d": 0,
        "risk_declined_count_7d": 0,
    }
    if rate is not None:
        values["decline_rate_7d"] = rate
    return snapshot(ENTITY_VIEW_CUSTOMER, values, unknown=("30d",))


def test_a_complete_window_without_decisions_has_no_decline_rate():
    """The contract leaves the rate null when nothing was decided, even under complete coverage."""
    _, row = stream_writer.decode(message(seven_days(0, None)))
    assert row["decided_count_7d"] == 0
    assert row["decline_rate_7d"] is None
    _, row = stream_writer.decode(message(seven_days(2, 0.0)))
    assert row["decline_rate_7d"] == 0.0


def missing_decline_rate_with_decisions():
    return seven_days(2, None)


def decline_rate_without_decisions():
    return seven_days(0, 0.0)


def wrong_definition():
    update = snapshot(ENTITY_VIEW_CUSTOMER, CUSTOMER_VALUES)
    update.definition.sha256 = "0" * 64
    return update


def unspecified_view():
    update = snapshot(ENTITY_VIEW_CUSTOMER, CUSTOMER_VALUES)
    update.view = ENTITY_VIEW_UNSPECIFIED
    return update


def value_under_unknown_coverage():
    return snapshot(
        ENTITY_VIEW_CUSTOMER,
        {**CUSTOMER_VALUES, "attempt_count_7d": 1},
        unknown=("7d", "30d"),
    )


def missing_value_under_complete_coverage():
    return snapshot(
        ENTITY_VIEW_CUSTOMER,
        {k: v for k, v in CUSTOMER_VALUES.items() if k != "attempt_count_1h"},
        unknown=("7d", "30d"),
    )


def negative_count():
    return snapshot(ENTITY_VIEW_CUSTOMER, {**CUSTOMER_VALUES, "attempt_count_5m": -1})


def missing_anchor():
    update = snapshot(ENTITY_VIEW_CUSTOMER, CUSTOMER_VALUES)
    update.ClearField("anchor")
    return update


@pytest.mark.parametrize(
    "build",
    [
        wrong_definition,
        unspecified_view,
        value_under_unknown_coverage,
        missing_value_under_complete_coverage,
        negative_count,
        missing_anchor,
        missing_decline_rate_with_decisions,
        decline_rate_without_decisions,
    ],
)
def test_decode_rejects_snapshots_that_break_the_contract(build):
    with pytest.raises(ValueError):
        stream_writer.decode(message(build()))


def test_decode_rejects_an_empty_payload():
    with pytest.raises(ValueError, match="payload"):
        stream_writer.decode(SimpleNamespace(value=lambda: b""))


def test_batch_is_visible_online_before_its_offsets_are_committed(feature_store):
    consumer = MagicMock()
    observed = {}

    def commit(*, offsets, asynchronous):
        observed["online"] = feature_store.get_online_features(
            features=["customer:attempt_count_5m"],
            entity_rows=[{"integration_id": "i", "customer_id": "entity"}],
        ).to_dict()["attempt_count_5m"]
        observed["offsets"] = offsets

    consumer.commit.side_effect = commit
    stream_writer.write_batch(
        feature_store,
        consumer,
        "journal",
        [message(snapshot(ENTITY_VIEW_CUSTOMER, {"attempt_count_5m": 4}), offset=6)],
    )
    assert observed == {"online": [4], "offsets": [TopicPartition("journal", 0, 7)]}


def test_redelivered_older_snapshot_cannot_regress_online_values(feature_store):
    consumer = MagicMock()
    newer = snapshot(ENTITY_VIEW_CUSTOMER, {"attempt_count_5m": 2}, revision=2)
    older = snapshot(
        ENTITY_VIEW_CUSTOMER,
        {"attempt_count_5m": 1},
        anchor=datetime(2026, 7, 31, tzinfo=UTC),
    )
    stream_writer.write_batch(feature_store, consumer, "journal", [message(newer)])
    stream_writer.write_batch(feature_store, consumer, "journal", [message(older)])
    result = feature_store.get_online_features(
        features=["customer:attempt_count_5m"],
        entity_rows=[{"integration_id": "i", "customer_id": "entity"}],
    ).to_dict()
    assert result["attempt_count_5m"] == [2]


def test_invalid_record_stops_the_batch_before_any_push_or_commit():
    feature_store = MagicMock()
    consumer = MagicMock()
    invalid = SimpleNamespace(value=lambda: b"", error=lambda: None)
    with pytest.raises(ValueError):
        stream_writer.write_batch(
            feature_store,
            consumer,
            "journal",
            [message(snapshot(ENTITY_VIEW_CUSTOMER, CUSTOMER_VALUES)), invalid],
        )
    feature_store.push.assert_not_called()
    consumer.commit.assert_not_called()
