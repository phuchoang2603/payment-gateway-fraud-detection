"""Plan and clear a feature backfill.

`plan` pins the published Silver snapshot of payment events and the Kafka positions its Bronze snapshot already holds, so
the streaming job's history phase reads exactly that Silver and the live phase starts after it. `truncate` empties the
feature journal tables that the rebuilt history rewrites.
"""

import argparse
import json
from pathlib import Path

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


def main() -> int:
    parser = argparse.ArgumentParser(prog="batch.feature_backfill")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("truncate")
    planner = commands.add_parser("plan")
    planner.add_argument("out_dir", type=Path)
    arguments = parser.parse_args()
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
