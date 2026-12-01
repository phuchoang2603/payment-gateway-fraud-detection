from datetime import timedelta

from feast import Entity, FeatureService, FeatureView, Field, PushSource, ValueType
from feast.infra.offline_stores.contrib.spark_offline_store.spark_source import SparkSource
from feast.types import Float64, Int64

from fraud_feast.contract import DEFINITION, VIEW_FIELDS
from fraud_feast.request import request_context, request_features_view

TTL = timedelta(days=30, hours=12)
KEYS = {"customer": "customer_id", "payment_method": "payment_method_fingerprint"}
TABLES = {
    "customer": "gold.feat_customer_stream",
    "payment_method": "gold.feat_payment_method_stream",
}


def dtype(name):
    return Float64 if name.startswith("decline_rate_") else Int64


def definitions():
    integration = Entity(
        name="integration", join_keys=["integration_id"], value_type=ValueType.STRING
    )
    entities = {
        scope: Entity(name=scope, join_keys=[key], value_type=ValueType.STRING)
        for scope, key in KEYS.items()
    }
    views = {}
    for scope, key in KEYS.items():
        fields = VIEW_FIELDS[scope]
        source = SparkSource(
            name=f"{scope}_journal",
            query=(
                f"SELECT integration_id, {key}, event_timestamp, revision, {', '.join(fields)} "
                f"FROM lake.{TABLES[scope]}"
            ),
            timestamp_field="event_timestamp",
            created_timestamp_column="revision",
        )
        views[scope] = FeatureView(
            name=scope,
            entities=[integration, entities[scope]],
            ttl=TTL,
            schema=[Field(name=name, dtype=dtype(name)) for name in fields],
            source=PushSource(name=f"{scope}_push", batch_source=source),
            online=True,
            tags={"definition": DEFINITION},
        )
    request_features = request_features_view(views["customer"], views["payment_method"])
    return [
        integration,
        *entities.values(),
        *views.values(),
        request_context,
        request_features,
        FeatureService(
            name="payment_risk_v2",
            features=[*views.values(), request_features],
        ),
    ]
