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
