import argparse
import os
from datetime import UTC, date, datetime, time

from fraud_feast.contract import VIEW_FIELDS
from fraud_feast.lake import write_json
from fraud_feast.repo import KEYS, TABLES
from fraud_feast.runtime import store

SAMPLE_ROWS = 200
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"


def load(feature_store, now, since=None):
    views = list(KEYS)
    if since is None:
        feature_store.materialize_incremental(now, feature_views=views)
        return
    start = datetime.combine(since, time.min, UTC)
    if start >= now:
        raise ValueError("materialization start must precede now")
    # NOTE: materialize_incremental takes no start bound, so a since day needs this range call.
    feature_store.materialize(start, now, feature_views=views)


def samples(spark, now):
    from pyspark.sql import functions as F

    result = {}
    for scope, key in KEYS.items():
        journal = spark.table(f"lake.{TABLES[scope]}").where(F.col("event_timestamp") <= F.lit(now))
        newest = journal.agg(F.max("event_timestamp")).first()[0]
        result[scope] = (
            [
                row.asDict()
                for row in journal.where(F.col("event_timestamp") == F.lit(newest))
                .select(
                    "integration_id",
                    key,
                    F.date_format("event_timestamp", TIMESTAMP_FORMAT).alias("event_timestamp"),
                    *VIEW_FIELDS[scope],
                )
                .limit(SAMPLE_ROWS)
                .collect()
            ]
            if newest is not None
            else []
        )
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--since", default=os.environ.get("SINCE_DAY") or None)
    since = parser.parse_args().since
    since = date.fromisoformat(since) if since else None
    from pyspark.sql import SparkSession

    now = datetime.now(UTC)
    feature_store = store()
    load(feature_store, now, since)
    spark = SparkSession.builder.config(
        map=feature_store.config.offline_store.spark_conf
    ).getOrCreate()
    try:
        report = {
            "now": now.isoformat(),
            "since": str(since) if since else None,
            "samples": samples(spark, now),
        }
        write_json(os.environ["RUN_REPORT"], report)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
