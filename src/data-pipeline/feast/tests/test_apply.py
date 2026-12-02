from feast import FeatureService

from fraud_feast.apply import sync


def test_sync_removes_a_service_that_is_no_longer_defined(feature_store):
    customer = feature_store.get_feature_view("customer")
    feature_store.apply([FeatureService(name="payment_risk_v1", features=[customer])])
    assert "payment_risk_v1" in {service.name for service in feature_store.list_feature_services()}
    sync(feature_store)
    assert {service.name for service in feature_store.list_feature_services()} == {
        "payment_risk_v2"
    }
