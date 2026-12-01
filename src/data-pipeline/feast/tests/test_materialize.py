from datetime import UTC, date, datetime, timedelta
from unittest.mock import MagicMock

import pytest

from fraud_feast import materialize, verify_online
from fraud_feast.contract import VIEW_FIELDS
from fraud_feast.repo import KEYS

NOW = datetime(2026, 8, 1, tzinfo=UTC)


def journal_row(scope, entity, at, count, revision):
    return {
        "integration_id": "i",
        KEYS[scope]: entity,
        "event_timestamp": at,
        "revision": revision,
        **{
            field: 0.5 if field.startswith("decline_rate_") else count
            for field in VIEW_FIELDS[scope]
        },
    }


def test_incremental_materialization_loads_the_newest_journal_rows_and_verifies_them(
    spark, journal, feature_store
):
    now = datetime.now(UTC).replace(microsecond=0)
    for scope in KEYS:
        journal(
            scope,
            [
                journal_row(scope, "entity", now - timedelta(hours=2), 3, 1),
                journal_row(scope, "entity", now - timedelta(hours=1), 5, 2),
            ],
        )
    materialize.load(feature_store, now)
    report = {"samples": materialize.samples(spark, now)}
    assert {scope: len(rows) for scope, rows in report["samples"].items()} == {
        "customer": 1,
        "payment_method": 1,
    }
    assert verify_online.validate(feature_store, report) == 2
    result = feature_store.get_online_features(
        features=["customer:attempt_count_5m"],
        entity_rows=[{"integration_id": "i", "customer_id": "entity"}],
    ).to_dict()
    assert result["attempt_count_5m"] == [5]


@pytest.mark.parametrize(
    ("since", "call"),
    [
        (None, "incremental"),
        (date(2026, 7, 20), "range"),
    ],
)
def test_materialize_is_incremental_unless_a_since_day_is_given(since, call):
    feature_store = MagicMock()
    materialize.load(feature_store, NOW, since)
    if call == "incremental":
        feature_store.materialize_incremental.assert_called_once_with(
            NOW, feature_views=["customer", "payment_method"]
        )
        feature_store.materialize.assert_not_called()
    else:
        feature_store.materialize.assert_called_once_with(
            datetime(2026, 7, 20, tzinfo=UTC), NOW, feature_views=["customer", "payment_method"]
        )
        feature_store.materialize_incremental.assert_not_called()


def test_since_day_must_precede_now():
    with pytest.raises(ValueError, match="precede"):
        materialize.load(MagicMock(), NOW, date(2026, 8, 1))
