import numpy as np
import pandas as pd
import pytest
from conftest import DAY_END, DAY_START, turbine_day

from turbine_pipeline.clean import clean_readings, clean_turbine_window


def clean(readings, config, turbine_id=1):
    return clean_turbine_window(readings, turbine_id, DAY_START, DAY_END, config).set_index(
        "timestamp"
    )


def test_complete_valid_day_is_unchanged(config):
    readings = turbine_day(power=[2.0 + 0.1 * hour for hour in range(24)])

    result = clean(readings, config)

    assert len(result) == 24
    assert not result["is_imputed"].any()
    np.testing.assert_allclose(result["power_output"], readings["power_output"])


def test_duplicate_timestamp_keeps_last_reading(config):
    readings = turbine_day(power=[2.0 + 0.1 * hour for hour in range(24)])
    duplicate = readings.iloc[[5]].assign(power_output=3.3)
    readings = pd.concat([readings, duplicate])

    result = clean(readings, config)

    assert len(result) == 24
    assert result["power_output"].iloc[5] == 3.3


def test_missing_rows_are_interpolated_and_flagged(config):
    readings = turbine_day(power=[1.0 * hour for hour in range(24)]).drop(index=[10, 11])

    result = clean(readings, config)

    assert len(result) == 24
    assert result["power_output"].iloc[10] == pytest.approx(10.0)
    assert result["power_output"].iloc[11] == pytest.approx(11.0)
    assert result["is_imputed"].sum() == 2


def test_null_values_are_interpolated(config):
    readings = turbine_day()
    readings.loc[3, "wind_speed"] = np.nan

    result = clean(readings, config)

    assert result["wind_speed"].iloc[3] == pytest.approx(12.0)
    assert result["is_imputed"].iloc[3]


def test_gap_longer_than_limit_is_dropped_not_partly_filled(config):
    long_gap = list(range(8, 8 + config.max_gap_hours + 1))
    readings = turbine_day().drop(index=long_gap)

    result = clean(readings, config)

    assert len(result) == 24 - len(long_gap)
    assert not result["is_imputed"].any()


def test_gap_at_start_of_window_takes_nearest_value(config):
    readings = turbine_day(power=[2.0] * 24)
    readings.loc[2:, "power_output"] = 4.0
    readings = readings.drop(index=[0, 1, 2])

    result = clean(readings, config)

    assert len(result) == 24
    assert (result["power_output"].iloc[:3] == 4.0).all()


@pytest.mark.parametrize("bad_power", [-1.0, 500.0])
def test_impossible_or_extreme_power_is_replaced(config, bad_power):
    readings = turbine_day(power=[3.0 + 0.01 * hour for hour in range(24)])
    readings.loc[7, "power_output"] = bad_power

    result = clean(readings, config)

    assert result["power_output"].iloc[7] == pytest.approx(3.07)
    assert result["is_imputed"].iloc[7]


def test_out_of_range_wind_direction_is_replaced(config):
    readings = turbine_day(wind_direction=90.0)
    readings.loc[4, "wind_direction"] = 400.0

    result = clean(readings, config)

    assert result["wind_direction"].iloc[4] == pytest.approx(90.0)


def test_wind_direction_is_interpolated_across_north(config):
    readings = turbine_day()
    readings.loc[:9, "wind_direction"] = 350.0
    readings.loc[11:, "wind_direction"] = 10.0
    readings = readings.drop(index=[10])

    result = clean(readings, config)

    direction = result["wind_direction"].iloc[10]
    assert min(direction, 360 - direction) == pytest.approx(0.0, abs=1e-9)


def test_turbines_are_cleaned_independently(config):
    raw = pd.concat(
        [
            turbine_day(turbine_id=1, power=[1.0] * 24),
            turbine_day(turbine_id=2, power=[4.0] * 24).drop(index=[6]),
        ]
    )

    result = clean_readings(raw, DAY_START, DAY_END, config)

    assert result.groupby("turbine_id").size().to_dict() == {1: 24, 2: 24}
    turbine_2 = result[result["turbine_id"] == 2]
    assert (turbine_2["power_output"] == 4.0).all()
    assert turbine_2["is_imputed"].sum() == 1


def test_no_readings_gives_empty_result(config):
    empty = turbine_day().iloc[0:0]

    result = clean_readings(empty, DAY_START, DAY_END, config)

    assert result.empty
    assert "is_imputed" in result.columns
