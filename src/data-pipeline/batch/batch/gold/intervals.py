from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def merge_intervals(frame: DataFrame, partition: list[str], start: str = "start", end: str = "end") -> DataFrame:
    """Union overlapping or touching [start, end) intervals within each partition."""
    ordered = Window.partitionBy(*partition).orderBy(start, end)
    reach = F.max(end).over(ordered.rowsBetween(Window.unboundedPreceding, -1))
    island = F.sum(F.when(reach.isNull() | (F.col(start) > reach), 1).otherwise(0)).over(
        ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return (
        frame.withColumn("_island", island)
        .groupBy(*partition, "_island")
        .agg(F.min(start).alias(start), F.max(end).alias(end))
        .drop("_island")
    )
