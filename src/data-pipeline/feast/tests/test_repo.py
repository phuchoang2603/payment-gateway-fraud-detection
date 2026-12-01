from datetime import UTC, datetime, timedelta

import pandas as pd
from feast import FeatureService, FeatureView

from fraud_feast.contract import VIEW_FIELDS
from fraud_feast.repo import KEYS, TTL, definitions

DAY = datetime(2025, 9, 1, tzinfo=UTC)


def test_service_composes_both_journal_views_with_request_features():
    items = definitions()
    views = {item.name: item for item in items if isinstance(item, FeatureView)}
    assert set(views) == set(KEYS)
    for scope, view in views.items():
        assert view.ttl == TTL == timedelta(days=30, hours=12)
        assert {field.name for field in view.schema} == set(VIEW_FIELDS[scope])
        assert view.online
    service = next(item for item in items if isinstance(item, FeatureService))
    assert service.name == "payment_risk_v2"
    assert {projection.name for projection in service.feature_view_projections} == {
        *views,
        "request_features",
    }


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


def test_point_in_time_retrieval_uses_the_latest_journal_row_within_ttl(
    spark, journal, feature_store
):
    for scope in KEYS:
        journal(
            scope,
            [
                journal_row(scope, "entity", DAY + timedelta(hours=1), 1, 1),
                journal_row(scope, "entity", DAY + timedelta(hours=24), 4, 2),
            ],
        )
    started = {
        "between": DAY + timedelta(hours=2),
        "after": DAY + timedelta(hours=25),
        "before": DAY,
        "expired": DAY + timedelta(hours=24) + TTL + timedelta(seconds=1),
    }
    labels = pd.DataFrame(
        {
            "label_attempt": list(started),
            "integration_id": "i",
            "customer_id": "entity",
            "payment_method_fingerprint": "entity",
            "event_timestamp": list(started.values()),
            "scored_at": list(started.values()),
            "amount_minor": 1200,
            "customer_account_created_at": DAY - timedelta(days=10),
            "merchant_account_created_at": DAY - timedelta(days=20),
            "shipping_country": "US",
            "ip_country": "US",
            "item_count": 2,
            "has_device": False,
        }
    )
    result = (
        feature_store.get_historical_features(
            entity_df=labels,
            features=feature_store.get_feature_service("payment_risk_v2"),
            full_feature_names=True,
        )
        .to_arrow()
        .to_pandas()
        .set_index("label_attempt")
    )
    assert result.loc["between", "customer__attempt_count_5m"] == 1
    assert result.loc["after", "customer__attempt_count_5m"] == 4
    assert result.loc["between", "payment_method__attempt_count_5m"] == 1
    assert result.loc["between", "request_features__customer_amount_to_30d_avg"] == 1200
    assert pd.isna(result.loc["before", "customer__attempt_count_5m"])
    assert pd.isna(result.loc["expired", "customer__attempt_count_5m"])
    assert result.loc["between", "request_features__customer_account_age_days"] == 10
    assert result.loc["between", "request_features__scored_hour_utc"] == 2
