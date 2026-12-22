from datetime import datetime, time, timedelta

import pandas as pd
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from turbine_pipeline.clean import clean_turbine_window
from turbine_pipeline.config import PipelineConfig

CONFIG = PipelineConfig()

CLEAN_SCHEMA = (
    "timestamp TIMESTAMP, turbine_id INT, wind_speed DOUBLE, "
    "wind_direction DOUBLE, power_output DOUBLE, is_imputed BOOLEAN"
)

quality_contract = {
    "has_all_measurements": ("power_output IS NOT NULL AND wind_speed IS NOT NULL "
                             "AND wind_direction IS NOT NULL"),
    "valid_power": "power_output >= 0",
    "valid_wind_speed": "wind_speed BETWEEN 0 AND 40",
    "valid_wind_direction": "wind_direction BETWEEN 0 AND 360",
}

def clean_turbine_day(readings: pd.DataFrame) -> pd.DataFrame:
    """Runs once per group: all readings of ONE turbine on ONE day."""
    day_start = datetime.combine(readings["day"].iloc[0], time())
    return clean_turbine_window(
        readings,
        int(readings["turbine_id"].iloc[0]),
        day_start,
        day_start + timedelta(days=1),
        CONFIG,
    )


@dp.materialized_view(comment="Readings with bad values removed and short gaps filled.")
@dp.expect_all_or_fail(quality_contract)
def cleaned_readings():
    return (
        spark.read.table("raw_readings")
        .withColumn("day", F.to_date("timestamp"))
        .groupBy(["turbine_id", "day"])
        .applyInPandas(clean_turbine_day, schema=CLEAN_SCHEMA)
    )