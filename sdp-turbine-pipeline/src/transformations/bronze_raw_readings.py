from pyspark import pipelines as dp
from pyspark.sql import functions as F

RAW_PATH = spark.conf.get("raw_path")

expectations_to_drop = {
    "has_timestamp": "timestamp IS NOT NULL",
    "has_turbine_id": "turbine_id IS NOT NULL",
}

@dp.materialized_view(
    comment="Raw turbine readings from csv files with types applied."
)
@dp.expect_all_or_drop(expectations_to_drop)
@dp.expect("valid_power", "power_output >= 0")
@dp.expect("valid_wind_speed", "wind_speed BETWEEN 0 AND 40")
@dp.expect("valid_wind_direction", "wind_direction BETWEEN 0 AND 360")
def raw_readings():
    return(
        spark.read.option("header", True)
        .csv(f"{RAW_PATH}/data_group_*.csv")
        .select(
            F.expr("TRY_CAST(timestamp AS TIMESTAMP)").alias("timestamp"),
            F.expr("TRY_CAST(turbine_id AS INT)").alias("turbine_id"),
            F.expr("TRY_CAST(power_output AS DOUBLE)").alias("power_output"),
            F.expr("TRY_CAST(wind_speed AS DOUBLE)").alias("wind_speed"),
            F.expr("TRY_CAST(wind_direction AS DOUBLE)").alias("wind_direction"),
            F.col("_metadata.file_path").alias("source_file")
        )
    )