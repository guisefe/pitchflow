from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from streaming import gold


def test_retry_after_partial_commit(tmp_path, monkeypatch):
    for name in ("GOLD_STATE", "GOLD_XG"):
        monkeypatch.setattr(gold, name, str(tmp_path / name))
    builder = (SparkSession.builder.master("local[2]")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog",
                       "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.databricks.delta.snapshotPartitions", "2"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        def apply(batch, minute, partial=False):
            df = spark.createDataFrame([("A", minute, 0.25, "Goal")],
                                       ["team_name", "minute", "xg", "shot_outcome"])
            gold.write_xg_timeline(df, batch, spark)
            if not partial:
                gold.write_match_state(df, batch, spark)

        apply(0, 12)
        apply(1, 12, partial=True)
        apply(1, 12)
        apply(1, 12)
        apply(2, 9)
        state = spark.read.format("delta").load(gold.GOLD_STATE).first()
        assert (state.goals, state.xg_total, state.latest_minute) == (3, 0.75, 12)
        rows = spark.read.format("delta").load(gold.GOLD_XG).collect()
        assert sorted((r.minute, r.shots_total, r.xg_total) for r in rows) == [
            (9, 1, 0.25), (12, 2, 0.5)
        ]
    finally:
        spark.stop()
