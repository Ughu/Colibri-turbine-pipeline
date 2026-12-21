"""The Spark version must give the same results as the local pandas pipeline.

Runs on a local SparkSession. Skipped when PySpark is not installed (pip install ".[spark]").
"""

import shutil
from datetime import datetime, timedelta

import pandas as pd
import pytest
from conftest import SAMPLE_DATA_DIR
from test_pipeline import FAULT_DAY, inject_faults

from turbine_pipeline.anomalies import detect_anomalies
from turbine_pipeline.clean import clean_readings
from turbine_pipeline.ingest import read_raw_window
from turbine_pipeline.stats import summarise_power

pytest.importorskip("pyspark")
pytest.importorskip("pyarrow")

from pyspark.sql import SparkSession  # noqa: E402

from turbine_pipeline import databricks_job  # noqa: E402

START = datetime.combine(FAULT_DAY, datetime.min.time())
END = START + timedelta(days=1)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def faulty_data(config):
    shutil.copytree(SAMPLE_DATA_DIR, config.data_dir)
    inject_faults(config.data_dir)
    return config


def spark_results(spark, config):
    source = str(config.data_dir / config.file_pattern)
    raw = databricks_job.read_raw(spark, source, START, END)
    cleaned = databricks_job.clean_readings(raw, config)
    summary = databricks_job.summarise_power(cleaned)
    anomalies = databricks_job.detect_anomalies(summary, config.anomaly_std_threshold)
    return cleaned.toPandas(), summary.toPandas(), anomalies.toPandas()


def local_results(config):
    cleaned = clean_readings(read_raw_window(config, START, END), START, END, config)
    summary = summarise_power(cleaned)
    return cleaned, summary, detect_anomalies(summary, config.anomaly_std_threshold)


def same_rows(left: pd.DataFrame, right: pd.DataFrame, keys: list[str]) -> None:
    columns = list(right.columns)
    left = left[columns].sort_values(keys, ignore_index=True)
    right = right.sort_values(keys, ignore_index=True)
    pd.testing.assert_frame_equal(left, right, check_dtype=False, check_exact=False, rtol=1e-9)


def test_spark_matches_local_pipeline_on_faulty_day(spark, faulty_data):
    spark_cleaned, spark_summary, spark_anomalies = spark_results(spark, faulty_data)
    cleaned, summary, anomalies = local_results(faulty_data)

    same_rows(spark_cleaned, cleaned, ["turbine_id", "timestamp"])
    same_rows(spark_summary, summary, ["turbine_id", "period_start"])
    same_rows(spark_anomalies, anomalies, ["turbine_id", "period_start"])
    assert spark_anomalies["turbine_id"].tolist() == [7]
