from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

from batch.gold import features as gold
from batch.gold.features import ANCHOR
from tests.events import at

PROFILE_COLUMNS = (
    "integration_id string, payment_id string, attempt_id string, customer_id string, device_fingerprint string, "
    "started_at timestamp, external_buyer_id string, customer_account_created_at timestamp, shipping_country string, "
    "shipping_region string, shipping_postal_code string, shipping_address_fingerprint string"
)
LABEL_COLUMNS = (
    "observation_id string, integration_id string, payment_id string, attempt_id string, is_fraud boolean, "
    "occurred_at timestamp, label_available_at timestamp, source string, linkage string"
)


def micros(value):
    return (datetime.fromisoformat(value).astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)) // (
        timedelta(microseconds=1)
    )


def profile_row(attempt, day, device, address="A", customer="c"):
    return (
        "i",
        f"p-{attempt}",
        "a",
        customer,
        device,
        at(day * 24 * 60),
        "buyer",
        at(0),
        "DE",
        "BE",
        "10115",
        address,
    )


def test_customer_versions_follow_address_and_familiar_device_changes(spark):
    rows = [
        profile_row(0, 0, "X"),
        profile_row(1, 1, "X"),
        profile_row(2, 2, "X", address="B"),
        profile_row(3, 3, "X"),
        profile_row(4, 4, "Y"),
        profile_row(5, 5, "Z"),
        profile_row(6, 6, "Z"),
        profile_row(7, 95, "Z"),
        profile_row(8, 0, None, customer="same"),
        profile_row(9, 1, None, customer="same"),
    ]
    versions = gold.dim_customer(spark.createDataFrame(rows, PROFILE_COLUMNS))

    customer = sorted(
        (row.asDict() for row in versions.where(F.col("customer_id") == "c").collect()),
        key=lambda row: row["version_number"],
    )
    assert [(row["source_payment_id"], row["shipping_address_fingerprint"]) for row in customer] == [
        ("p-0", "A"),
        ("p-1", "A"),
        ("p-2", "B"),
        ("p-3", "A"),
        ("p-6", "A"),
        ("p-7", "A"),
    ]
    assert [row["familiar_device_fingerprints"] for row in customer] == [[], ["X"], ["X"], ["X"], ["X", "Z"], ["Z"]]
    for earlier, later in zip(customer, customer[1:]):
        assert earlier["valid_to_ts"] == later["valid_from_ts"]
        assert not earlier["is_current"]
    assert customer[-1]["valid_to_ts"] is None and customer[-1]["is_current"]
    assert len({row["customer_sk"] for row in customer}) == len(customer)

    unchanged = versions.where(F.col("customer_id") == "same").collect()
    assert [row["source_payment_id"] for row in unchanged] == ["p-8"]


def test_attempt_labels_keep_the_earliest_linked_observation_per_source(spark):
    attempts = spark.createDataFrame(
        [
            ("i", "p-1", "a", "c", "card", "m", "d", 100, "USD", at(0), None, "succeeded", at(1), None, True),
            ("i", "p-2", "a", "c", "card", "m", "d", 100, "USD", at(5), at(4), "pending", None, None, True),
        ],
        "integration_id string, payment_id string, attempt_id string, customer_id string, "
        "payment_method_fingerprint string, merchant_id string, device_fingerprint string, amount_minor bigint, "
        "currency string, started_at timestamp, attempted_at timestamp, outcome string, outcome_at timestamp, "
        "decline_source string, lifecycle_valid boolean",
    )
    truth, chargeback = "LABEL_SOURCE_SIMULATION_TRUTH", "LABEL_SOURCE_CHARGEBACK"
    labels = spark.createDataFrame(
        [
            ("o-2", "i", "p-1", "a", True, at(0), at(20), truth, "linked"),
            ("o-1", "i", "p-1", "a", False, at(0), at(10), truth, "linked"),
            ("o-3", "i", "p-1", "a", True, at(0), at(30), chargeback, "linked"),
            ("o-4", "i", "p-2", "a", True, at(5), at(6), truth, "pending"),
        ],
        LABEL_COLUMNS,
    )

    rows = {
        (row.payment_id, row.label_source): row
        for row in gold.label_attempt(labels, attempts).withColumn("_at", F.unix_micros(ANCHOR)).collect()
    }

    assert set(rows) == {("p-1", truth), ("p-1", chargeback)}
    assert rows[("p-1", truth)].label is False
    assert rows[("p-1", chargeback)].label is True
    assert rows[("p-1", truth)]._at == micros(at(0).isoformat())
