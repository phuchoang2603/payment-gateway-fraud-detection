"""Plan and clear a feature backfill.

`plan` pins the published Silver snapshot of payment events and the Kafka positions its Bronze snapshot already holds, so
the streaming job's history phase reads exactly that Silver and the live phase starts after it. `truncate` empties the
feature journal tables that the rebuilt history rewrites. `wait-live` returns once the job's committed Kafka position has
reached those positions on every partition, which means the job is reading live input.
"""

import argparse
import json
import time
from collections.abc import Mapping, Sequence
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from batch.bronze import ingest as bronze
from batch.lakehouse import read_at, ref_snapshot
from batch.silver import curate as silver
from batch.spark import ICEBERG_CATALOG, session

JOURNALS = (f"{ICEBERG_CATALOG}.gold.feat_customer_stream", f"{ICEBERG_CATALOG}.gold.feat_payment_method_stream")


def kafka_positions(bronze_events: DataFrame) -> dict[str, int]:
    """The first Kafka offset per partition after the records Bronze holds; empty when Bronze holds none from Kafka."""
    rows = (
        bronze_events.where(F.col("_source") == "kafka")
        .groupBy("_kafka_partition")
        .agg(F.max("_kafka_offset").alias("last"))
        .collect()
    )
    return {str(row["_kafka_partition"]): int(row["last"]) + 1 for row in rows}


def plan(spark) -> dict[str, str]:
    snapshot = ref_snapshot(spark, silver.PAYMENT_EVENTS)
    if snapshot is None:
        raise ValueError("silver.payment_events has no published snapshot")
    summary = spark.sql(
        f"SELECT summary FROM {silver.PAYMENT_EVENTS}.snapshots WHERE snapshot_id = {snapshot}"
    ).first()
    bronze_snapshot = summary["summary"][silver.BRONZE_PROPERTIES[bronze.EVENTS]]
    positions = kafka_positions(read_at(spark, bronze.EVENTS, int(bronze_snapshot)))
    return {"snapshot": str(snapshot), "offsets": json.dumps(positions, sort_keys=True) if positions else ""}


def truncate(spark) -> None:
    for table in JOURNALS:
        if spark.catalog.tableExists(table):
            spark.sql(f"DELETE FROM {table}")


def is_live(committed: Mapping[int, int], start: Mapping[str, int], partitions: Sequence[int]) -> bool:
    """Whether every partition's committed position has reached its start; a partition absent from start starts at 0."""
    return all(
        partition in committed and committed[partition] >= int(start.get(str(partition), 0))
        for partition in partitions
    )


def wait_live(brokers: str, topic: str, run_id: str, start: Mapping[str, int], timeout_seconds: int, poll_seconds=10):
    """Block until the feature job of this run has committed live input past the planned positions."""
    # NOTE: the streaming job commits its live position under the consumer group fraud-features-<run-id>.
    consumer = Consumer(
        {"bootstrap.servers": brokers, "group.id": f"fraud-features-{run_id}", "enable.auto.commit": False}
    )
    try:
        partitions = sorted(consumer.list_topics(topic, timeout=30).topics[topic].partitions)
        deadline = time.monotonic() + timeout_seconds
        while True:
            committed = {
                entry.partition: entry.offset
                for entry in consumer.committed([TopicPartition(topic, p) for p in partitions], timeout=30)
                if entry.offset >= 0
            }
            if is_live(committed, start, partitions):
                return
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"feature job {run_id} has not reached live input on {topic} within {timeout_seconds}s"
                )
            time.sleep(poll_seconds)
    finally:
        consumer.close()


def main() -> int:
    parser = argparse.ArgumentParser(prog="batch.feature_backfill")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("truncate")
    planner = commands.add_parser("plan")
    planner.add_argument("out_dir", type=Path)
    waiter = commands.add_parser("wait-live")
    waiter.add_argument("--brokers", required=True)
    waiter.add_argument("--topic", required=True)
    waiter.add_argument("--run-id", required=True)
    waiter.add_argument("--start", default="", help="planned offsets as JSON; empty when no Kafka history was planned")
    waiter.add_argument("--timeout-seconds", type=int, default=3600)
    arguments = parser.parse_args()
    if arguments.command == "wait-live":
        wait_live(
            arguments.brokers,
            arguments.topic,
            arguments.run_id,
            json.loads(arguments.start) if arguments.start else {},
            arguments.timeout_seconds,
        )
        return 0
    spark = session("feature-backfill")
    try:
        if arguments.command == "plan":
            result = plan(spark)
            arguments.out_dir.mkdir(parents=True, exist_ok=True)
            (arguments.out_dir / "snapshot").write_text(result["snapshot"])
            (arguments.out_dir / "offsets").write_text(result["offsets"])
            print(json.dumps(result, sort_keys=True))
        else:
            truncate(spark)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
