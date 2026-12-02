"""Plan and clear a feature backfill.

`plan` pins the published Silver snapshot of payment events and the Kafka positions its Bronze snapshot already holds, so
the streaming job's history phase reads exactly that Silver and the live phase starts after it. `truncate` empties the
feature journal tables that the rebuilt history rewrites. `wait-live` returns once the job's committed Kafka position has
reached those positions on every partition and its aggregation watermark has passed the end of the pinned history, which
means the history is applied and the job is reading live input.
"""

import argparse
import json
import time
import urllib.request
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
    end = (
        read_at(spark, silver.PAYMENT_EVENTS, snapshot)
        .where(F.col("payload_case").isin("attempt_started", "attempt_declined", "payment_succeeded"))
        .agg(F.max("recorded_at").alias("end"))
        .first()["end"]
    )
    return {
        "snapshot": str(snapshot),
        "offsets": json.dumps(positions, sort_keys=True) if positions else "",
        "history_end": str(int(end.timestamp() * 1000)) if end else "0",
    }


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


def applied_through(watermarks: Sequence[int], history_end: int) -> bool:
    """Whether every aggregation subtask's input watermark has reached the end of the pinned history."""
    return bool(watermarks) and min(watermarks) >= history_end


def aggregation_watermarks(rest: str) -> list[int]:
    """The current input watermark of every aggregation subtask of the running feature job."""

    def get(path):
        with urllib.request.urlopen(f"{rest.rstrip('/')}{path}", timeout=30) as response:
            return json.load(response)

    running = [job["jid"] for job in get("/jobs/overview")["jobs"] if job["state"] == "RUNNING"]
    if not running:
        return []
    marks = []
    for vertex in get(f"/jobs/{running[0]}")["vertices"]:
        if "Aggregate" in vertex["name"]:
            marks += [int(entry["value"]) for entry in get(f"/jobs/{running[0]}/vertices/{vertex['id']}/watermarks")]
    return marks


def wait_live(
    brokers: str,
    topic: str,
    run_id: str,
    start: Mapping[str, int],
    rest: str,
    history_end: int,
    timeout_seconds: int,
    poll_seconds=10,
):
    """Block until the feature job of this run has applied the pinned history and committed live input past it."""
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
            if is_live(committed, start, partitions) and applied_through(aggregation_watermarks(rest), history_end):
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
    waiter.add_argument("--rest", required=True, help="the feature job's Flink REST endpoint")
    waiter.add_argument("--history-end", type=int, required=True, help="epoch milliseconds of the last pinned event")
    waiter.add_argument("--timeout-seconds", type=int, default=3600)
    arguments = parser.parse_args()
    if arguments.command == "wait-live":
        wait_live(
            arguments.brokers,
            arguments.topic,
            arguments.run_id,
            json.loads(arguments.start) if arguments.start else {},
            arguments.rest,
            arguments.history_end,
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
            (arguments.out_dir / "history_end").write_text(result["history_end"])
            print(json.dumps(result, sort_keys=True))
        else:
            truncate(spark)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
