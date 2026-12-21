from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(comment="Daily min, max and average power per turbine.")
def power_summary():
    return (
        spark.read.table("cleaned_readings")
        .groupBy(
            F.date_trunc("day", "timestamp").alias("period_start"), "turbine_id"
        )
        .agg(
            F.min("power_output").alias("min_power"),
            F.max("power_output").alias("max_power"),
            F.avg("power_output").alias("avg_power"),
            F.count("*").alias("reading_count"),
            F.sum(F.col("is_imputed").cast("int")).cast("bigint").alias("imputed_count")
        )
    )