"""Databricks entry points: the same pipeline on Spark, with results in Delta tables.

Cleaning reuses `clean_turbine_window` unchanged. Spark splits the readings into one
group per turbine and day, and runs it on every group in parallel (applyInPandas), so
results match the local pipeline exactly. Summary statistics and anomaly detection
are plain Spark aggregations.
"""

import argparse
import shutil
from datetime import date, datetime, time, timedelta
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from turbine_pipeline.clean import clean_turbine_window
from turbine_pipeline.config import PipelineConfig

CLEAN_SCHEMA = (
    "timestamp TIMESTAMP, turbine_id INT, wind_speed DOUBLE, wind_direction DOUBLE,"
    " power_output DOUBLE, is_imputed BOOLEAN"
)

TABLES = {
    "cleaned_readings": (f"{CLEAN_SCHEMA}", "timestamp"),
    "power_summary": (
        "period_start TIMESTAMP, turbine_id INT, min_power DOUBLE, max_power DOUBLE,"
        " avg_power DOUBLE, reading_count INT, imputed_count INT",
        "period_start",
    ),
    "power_anomalies": (
        "period_start TIMESTAMP, turbine_id INT, avg_power DOUBLE, fleet_avg_power DOUBLE,"
        " fleet_std_power DOUBLE, z_score DOUBLE, direction STRING",
        "period_start",
    ),
}


def read_raw(spark: SparkSession, source: str, start: datetime, end: datetime) -> DataFrame:
    """Read the readings with start <= timestamp < end from the CSV files at `source`.

    Every column is read as text and converted with try_cast, so a malformed value
    becomes null (and is handled by cleaning) instead of failing the job.
    """
    raw = spark.read.option("header", True).csv(source)
    readings = raw.select(
        F.expr("try_cast(timestamp AS TIMESTAMP)").alias("timestamp"),
        F.expr("try_cast(turbine_id AS INT)").alias("turbine_id"),
        F.expr("try_cast(wind_speed AS DOUBLE)").alias("wind_speed"),
        F.expr("try_cast(wind_direction AS DOUBLE)").alias("wind_direction"),
        F.expr("try_cast(power_output AS DOUBLE)").alias("power_output"),
    )
    in_window = (F.col("timestamp") >= _ts(start)) & (F.col("timestamp") < _ts(end))
    return readings.where(in_window & F.col("turbine_id").isNotNull())


def clean_readings(raw: DataFrame, config: PipelineConfig) -> DataFrame:
    """Clean each turbine's readings one day at a time, as the local pipeline does."""

    def clean_turbine_day(readings: pd.DataFrame) -> pd.DataFrame:
        day_start = datetime.combine(readings["day"].iloc[0], time())
        return clean_turbine_window(
            readings.drop(columns="day"),
            int(readings["turbine_id"].iloc[0]),
            day_start,
            day_start + timedelta(days=1),
            config,
        )

    return (
        raw.withColumn("day", F.to_date("timestamp"))
        .groupBy("turbine_id", "day")
        .applyInPandas(clean_turbine_day, schema=CLEAN_SCHEMA)
    )


def summarise_power(cleaned: DataFrame) -> DataFrame:
    """Min, max and average power per turbine per day, with reading and imputed counts."""
    return cleaned.groupBy(
        F.date_trunc("day", "timestamp").alias("period_start"), "turbine_id"
    ).agg(
        F.min("power_output").alias("min_power"),
        F.max("power_output").alias("max_power"),
        F.avg("power_output").alias("avg_power"),
        F.count("*").cast("int").alias("reading_count"),
        F.sum(F.col("is_imputed").cast("int")).cast("int").alias("imputed_count"),
    )


def detect_anomalies(summary: DataFrame, std_threshold: float) -> DataFrame:
    """Turbines whose daily average is more than `std_threshold` sample standard
    deviations from the fleet's average for the same day."""
    fleet = Window.partitionBy("period_start")
    scored = (
        summary.withColumn("fleet_avg_power", F.avg("avg_power").over(fleet))
        .withColumn("fleet_std_power", F.stddev_samp("avg_power").over(fleet))
        # try_divide gives null when the fleet has no spread, so nothing is flagged.
        .withColumn("z_score", F.expr("try_divide(avg_power - fleet_avg_power, fleet_std_power)"))
    )
    return scored.where(F.abs("z_score") > std_threshold).select(
        "period_start",
        "turbine_id",
        "avg_power",
        "fleet_avg_power",
        "fleet_std_power",
        "z_score",
        F.when(F.col("z_score") < 0, "below").otherwise("above").alias("direction"),
    )


def replace_window(
    spark: SparkSession, schema: str, table: str, frame: DataFrame, start: datetime, end: datetime
) -> DataFrame:
    """Replace the table's rows for start <= time < end with `frame`, then return them.

    Re-runs never duplicate rows. The stored rows are read back so the next step builds
    on them instead of recomputing this one (serverless compute has no cache()).
    """
    columns, window_column = TABLES[table]
    name = f"{schema}.{table}"
    condition = f"{window_column} >= '{start}' AND {window_column} < '{end}'"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({columns})")
    frame.write.mode("overwrite").option("replaceWhere", condition).saveAsTable(name)
    return spark.table(name).where(condition)


def run_pipeline(
    spark: SparkSession, source: str, schema: str, first_day: date, last_day: date
) -> None:
    """Process every day from first_day to last_day (both included) in one Spark job."""
    config = PipelineConfig()
    start = datetime.combine(first_day, time())
    end = datetime.combine(last_day, time()) + timedelta(days=1)

    def save(table: str, frame: DataFrame) -> DataFrame:
        return replace_window(spark, schema, table, frame, start, end)

    cleaned = save("cleaned_readings", clean_readings(read_raw(spark, source, start, end), config))
    summary = save("power_summary", summarise_power(cleaned))
    anomalies = save("power_anomalies", detect_anomalies(summary, config.anomaly_std_threshold))

    print(
        f"{first_day} to {last_day}: {cleaned.count()} cleaned readings, "
        f"{anomalies.count()} anomalous turbine-days written to {schema}"
    )


def _ts(value: datetime):
    return F.lit(value.isoformat(sep=" ")).cast("timestamp")


def _get_spark() -> SparkSession:
    spark = SparkSession.builder.getOrCreate()
    # The CSV timestamps carry no timezone; UTC keeps them unchanged end to end.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def main() -> None:
    """Job task: run the pipeline for a date range."""
    parser = argparse.ArgumentParser(description="Process turbine readings on Spark.")
    parser.add_argument("--source", required=True, help="CSV path or glob, e.g. on a Volume")
    parser.add_argument("--schema", required=True, help="Target catalog.schema")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    if args.end < args.start:
        parser.error("--end is before --start")
    run_pipeline(_get_spark(), args.source, args.schema, args.start, args.end)


def load_sample_data() -> None:
    """Job task: copy the sample CSVs into the raw Volume, without overwriting files there."""
    parser = argparse.ArgumentParser(description="Copy sample CSVs into a Volume.")
    parser.add_argument("--sample-dir", type=Path, required=True)
    parser.add_argument("--volume-dir", type=Path, required=True)
    args = parser.parse_args()

    for csv in sorted(args.sample_dir.glob("data_group_*.csv")):
        target = args.volume_dir / csv.name
        if target.exists():
            print(f"{target} already exists, left unchanged")
        else:
            shutil.copyfile(csv, target)
            print(f"Copied {csv.name} to {target}")
