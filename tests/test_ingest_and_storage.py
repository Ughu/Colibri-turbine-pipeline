from datetime import datetime

import duckdb
import pandas as pd
import pytest
from conftest import DAY_END, DAY_START, turbine_day

from turbine_pipeline.anomalies import ANOMALY_COLUMNS
from turbine_pipeline.ingest import read_raw_window
from turbine_pipeline.stats import SUMMARY_COLUMNS
from turbine_pipeline.storage import save_results

CSV_HEADER = "timestamp,turbine_id,wind_speed,wind_direction,power_output\n"


def write_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(CSV_HEADER + "".join(row + "\n" for row in rows))


def test_reads_only_the_window_from_every_group_file(config):
    write_csv(
        config.data_dir / "data_group_1.csv",
        [
            "2022-02-28 23:00:00,1,10,100,2.0",
            "2022-03-01 00:00:00,1,10,100,2.5",
            "2022-03-02 00:00:00,1,10,100,3.0",
        ],
    )
    write_csv(config.data_dir / "data_group_2.csv", ["2022-03-01 05:00:00,6,11,200,3.5"])

    raw = read_raw_window(config, DAY_START, DAY_END)

    assert sorted(raw["turbine_id"].tolist()) == [1, 6]
    assert sorted(raw["power_output"].tolist()) == [2.5, 3.5]


def test_malformed_values_become_null_and_unusable_rows_are_dropped(config):
    write_csv(
        config.data_dir / "data_group_1.csv",
        [
            "2022-03-01 01:00:00,1,ERR,100,",
            "not-a-date,1,10,100,2.0",
            "2022-03-01 02:00:00,,10,100,2.0",
        ],
    )

    raw = read_raw_window(config, DAY_START, DAY_END)

    assert len(raw) == 1
    assert raw["wind_speed"].isna().all()
    assert raw["power_output"].isna().all()


def test_missing_files_raise_a_clear_error(config):
    with pytest.raises(FileNotFoundError, match="data_group"):
        read_raw_window(config, DAY_START, DAY_END)


def stored(config, table):
    with duckdb.connect(str(config.database_path)) as connection:
        return connection.sql(f"SELECT * FROM {table} ORDER BY ALL").df()


def results_for(day_start, power):
    readings = turbine_day(power=[power] * 24).assign(
        timestamp=lambda df: df["timestamp"] + (day_start - DAY_START), is_imputed=False
    )
    summary = pd.DataFrame([[day_start, 1, power, power, power, 24, 0]], columns=SUMMARY_COLUMNS)
    anomalies = pd.DataFrame(
        [[day_start, 1, power, 3.0, 0.5, -2.5, "below"]], columns=ANOMALY_COLUMNS
    )
    return readings, summary, anomalies


def test_rerunning_a_day_replaces_its_rows(config):
    save_results(config.database_path, DAY_START, DAY_END, *results_for(DAY_START, 1.0))
    readings, summary, _ = results_for(DAY_START, 2.0)
    no_anomalies = pd.DataFrame(columns=ANOMALY_COLUMNS)

    save_results(config.database_path, DAY_START, DAY_END, readings, summary, no_anomalies)

    assert len(stored(config, "cleaned_readings")) == 24
    assert (stored(config, "cleaned_readings")["power_output"] == 2.0).all()
    assert stored(config, "power_summary")["avg_power"].tolist() == [2.0]
    assert stored(config, "power_anomalies").empty


def test_saving_one_day_leaves_other_days_alone(config):
    next_day = datetime(2022, 3, 2)
    save_results(config.database_path, DAY_START, DAY_END, *results_for(DAY_START, 1.0))

    save_results(config.database_path, next_day, datetime(2022, 3, 3), *results_for(next_day, 2.0))

    assert stored(config, "power_summary")["avg_power"].tolist() == [1.0, 2.0]
    assert len(stored(config, "cleaned_readings")) == 48
