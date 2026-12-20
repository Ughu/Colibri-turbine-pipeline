"""End-to-end runs on the provided sample month, as is and with faults injected."""

import shutil
from datetime import date

import duckdb
import pandas as pd
import pytest
from conftest import SAMPLE_DATA_DIR

from turbine_pipeline.pipeline import run_day, run_range

FAULT_DAY = date(2022, 3, 10)


@pytest.fixture
def sample_data(config):
    shutil.copytree(SAMPLE_DATA_DIR, config.data_dir)
    return config


def query(config, sql):
    with duckdb.connect(str(config.database_path)) as connection:
        return connection.sql(sql).df()


def inject_faults(data_dir):
    """Damage the sample data the way the challenge describes: missing entries,
    missing values, outliers, and one turbine producing far less than the rest."""
    path = data_dir / "data_group_2.csv"
    raw = pd.read_csv(path, dtype=str)
    on_fault_day = raw["timestamp"].str.startswith(str(FAULT_DAY))

    def at(turbine, hour):
        return (
            on_fault_day
            & (raw["turbine_id"] == str(turbine))
            & raw["timestamp"].str.contains(f" {hour:02d}:00")
        )

    raw.loc[at(6, 3), "power_output"] = ""  # missing value
    raw.loc[at(6, 4), "wind_speed"] = "ERR"  # unreadable value
    raw.loc[at(8, 12), "power_output"] = "95.0"  # spike
    raw.loc[at(8, 13), "power_output"] = "-3.0"  # impossible value
    turbine_7 = on_fault_day & (raw["turbine_id"] == "7")
    raw.loc[turbine_7, "power_output"] = "0.3"  # underperforming all day

    missing_short = at(9, 20) | at(9, 21)  # 2-hour sensor outage
    missing_long = (
        on_fault_day & (raw["turbine_id"] == "10") & raw["timestamp"].str.contains(" 0[0-5]:00")
    )
    raw[~(missing_short | missing_long)].to_csv(path, index=False)


def test_valid_sample_month_is_stored_unchanged(sample_data):
    reports = run_range(date(2022, 3, 1), date(2022, 3, 31), sample_data)

    assert len(reports) == 31
    totals = query(
        sample_data, "SELECT count(*) AS n, sum(is_imputed::INT) AS imputed FROM cleaned_readings"
    )
    assert totals["n"].iloc[0] == 15 * 24 * 31
    assert totals["imputed"].iloc[0] == 0
    assert query(sample_data, "SELECT count(*) AS n FROM power_summary")["n"].iloc[0] == 15 * 31


def test_faulty_day_is_cleaned_and_anomaly_found(sample_data):
    inject_faults(sample_data.data_dir)

    report = run_day(FAULT_DAY, sample_data)

    assert report.anomalous_turbines == [7]

    summary = query(sample_data, "SELECT * FROM power_summary").set_index("turbine_id")
    assert summary.loc[8, "max_power"] < 10  # spike removed
    assert summary.loc[8, "min_power"] >= 0  # negative value removed
    assert summary.loc[6, "imputed_count"] == 2
    assert summary.loc[8, "imputed_count"] == 2
    assert summary.loc[9, "reading_count"] == 24  # short outage filled
    assert summary.loc[9, "imputed_count"] == 2
    assert summary.loc[10, "reading_count"] == 18  # 6-hour outage left out
    assert summary.loc[10, "imputed_count"] == 0

    anomaly = query(sample_data, "SELECT * FROM power_anomalies")
    assert anomaly["direction"].tolist() == ["below"]


def test_rerunning_a_day_gives_the_same_stored_result(sample_data):
    run_day(FAULT_DAY, sample_data)
    first = query(sample_data, "SELECT * FROM power_summary ORDER BY turbine_id")

    run_day(FAULT_DAY, sample_data)

    pd.testing.assert_frame_equal(
        first, query(sample_data, "SELECT * FROM power_summary ORDER BY turbine_id")
    )
