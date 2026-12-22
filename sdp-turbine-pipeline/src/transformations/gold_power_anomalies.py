from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from turbine_pipeline.config import PipelineConfig

THRESHOLD = PipelineConfig().anomaly_std_threshold

fleet_day = Window.partitionBy("period_start")


@dp.materialized_view(
    comment=("Turbines more than 2 standard deviationsfrom the fleet's daily average.")
)
def power_anomalies():
    return (
        spark.read.table("power_summary")
        .withColumns(
            {
                "fleet_avg_power": F.avg("avg_power").over(fleet_day),
                "fleet_std_power": F.stddev_samp("avg_power").over(fleet_day),
                "z_score": F.expr("try_divide(avg_power - fleet_avg_power, fleet_std_power)"),
            }
        )
        .where(F.abs(F.col("z_score")) > THRESHOLD)
        .withColumn("direction", F.when(F.col("z_score") < 0, "below").otherwise("above"))
        .select(
            "period_start",
            "turbine_id",
            "avg_power",
            "fleet_avg_power",
            "fleet_std_power",
            "z_score",
            "direction",
        )
    )
