from pyspark.sql import functions as F

from batch import feature_backfill


def test_kafka_positions_resume_after_the_last_ingested_offset_of_each_partition(spark):
    frame = spark.createDataFrame(
        [("kafka", 0, 41), ("kafka", 0, 42), ("kafka", 2, 7), ("historical", 1, 900)],
        "_source string, _kafka_partition int, _kafka_offset bigint",
    )

    assert feature_backfill.kafka_positions(frame) == {"0": 43, "2": 8}
    assert feature_backfill.kafka_positions(frame.where(F.col("_source") == "historical")) == {}


def test_live_begins_only_when_every_partition_has_committed_past_its_planned_start():
    start = {"0": 43, "2": 8}

    assert feature_backfill.is_live({0: 43, 2: 8}, start, [0, 2])
    assert not feature_backfill.is_live({0: 42, 2: 8}, start, [0, 2])
    assert not feature_backfill.is_live({0: 43}, start, [0, 2])


def test_history_is_applied_only_once_every_aggregation_subtask_reaches_its_end():
    assert feature_backfill.applied_through([1_000, 1_200], 1_000)
    assert not feature_backfill.applied_through([999, 1_200], 1_000)
    assert not feature_backfill.applied_through([], 1_000)


def test_prune_keeps_only_the_journal_rows_of_the_given_run(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {feature_backfill.ICEBERG_CATALOG}.gold")
    for table in feature_backfill.JOURNALS:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} (revision bigint, run_id string) USING iceberg")
        spark.sql(f"DELETE FROM {table}")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'old'), (2, 'new'), (3, 'new')")

    feature_backfill.prune(spark, "new")

    for table in feature_backfill.JOURNALS:
        assert sorted(row["run_id"] for row in spark.table(table).collect()) == ["new", "new"]
