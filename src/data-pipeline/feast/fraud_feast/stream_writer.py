import os
import signal
import threading
from datetime import UTC

import pandas as pd
from confluent_kafka import Consumer, TopicPartition
from feast.data_source import PushMode

from fraud_feast.contract import DEFINITION, SHA256, VIEW_FIELDS
from fraud_feast.contracts.features.v3.features_pb2 import (
    COVERAGE_COMPLETE,
    COVERAGE_UNKNOWN,
    ENTITY_VIEW_CUSTOMER,
    ENTITY_VIEW_METHOD,
    SnapshotUpdate,
)
from fraud_feast.repo import KEYS
from fraud_feast.runtime import store

VIEWS = {
    ENTITY_VIEW_CUSTOMER: ("customer", "customer"),
    ENTITY_VIEW_METHOD: ("payment_method", "method"),
}
COVERAGE_FIELDS = {
    "5m": "five_minutes",
    "1h": "one_hour",
    "24h": "twenty_four_hours",
    "7d": "seven_days",
    "30d": "thirty_days",
}
BATCH_SIZE = 1000


def decode(message):
    raw = message.value()
    if not raw or len(raw) > 128 * 1024:
        raise ValueError("invalid journal payload size")
    update = SnapshotUpdate.FromString(raw)
    if update.view not in VIEWS:
        raise ValueError("unknown entity view")
    scope, oneof = VIEWS[update.view]
    if (
        update.definition.version != DEFINITION
        or update.definition.sha256 != SHA256
        or not update.integration_id
        or not update.entity_id
        or not update.revision
        or not update.HasField("anchor")
        or not update.HasField("coverage")
        or update.WhichOneof("values") != oneof
    ):
        raise ValueError("incompatible snapshot identity")
    if update.anchor.nanos % 1000:
        raise ValueError("snapshot requires microsecond timestamps")
    values = getattr(update, oneof)
    row = {
        "integration_id": update.integration_id,
        KEYS[scope]: update.entity_id,
        "event_timestamp": update.anchor.ToDatetime(tzinfo=UTC),
        "revision": update.revision,
    }
    for field in VIEW_FIELDS[scope]:
        window = field.rsplit("_", 1)[1]
        coverage = getattr(update.coverage, COVERAGE_FIELDS[window])
        if coverage not in (COVERAGE_UNKNOWN, COVERAGE_COMPLETE):
            raise ValueError("invalid window coverage")
        present = values.HasField(field)
        expected = coverage == COVERAGE_COMPLETE and not (
            field.startswith("decline_rate_") and not getattr(values, f"decided_count_{window}")
        )
        if present != expected:
            raise ValueError("snapshot value conflicts with coverage")
        if present and getattr(values, field) < 0:
            raise ValueError("snapshot value is negative")
        row[field] = getattr(values, field) if present else None
    return scope, row


def frame(rows, fields):
    result = pd.DataFrame(rows)
    for name in fields:
        result[name] = pd.array(
            result[name], dtype="Float64" if name.startswith("decline_rate_") else "Int64"
        )
    return result


def write_batch(feature_store, consumer, topic, messages):
    rows = {scope: [] for scope in KEYS}
    ends = {}
    for message in messages:
        if message.error():
            raise RuntimeError(str(message.error()))
        scope, row = decode(message)
        rows[scope].append(row)
        ends[message.partition()] = message.offset() + 1
    for scope, scope_rows in rows.items():
        if scope_rows:
            feature_store.push(
                f"{scope}_push", frame(scope_rows, VIEW_FIELDS[scope]), to=PushMode.ONLINE
            )
    consumer.commit(
        offsets=[TopicPartition(topic, partition, end) for partition, end in ends.items()],
        asynchronous=False,
    )


def main():
    topic = os.environ["FEATURE_UPDATE_TOPIC"]
    consumer = Consumer(
        {
            "bootstrap.servers": os.environ["FEATURE_KAFKA_BROKERS"],
            "group.id": "feature-writer",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
            "allow.auto.create.topics": False,
            "queued.max.messages.kbytes": 8192,
        }
    )
    stopped = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stopped.set())
    feature_store = store(online=True)
    try:
        consumer.subscribe([topic])
        while not stopped.is_set():
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=5)
            if messages:
                write_batch(feature_store, consumer, topic, messages)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
