import pandas as pd
import pytest
from conftest import turbine_day

from turbine_pipeline.anomalies import detect_anomalies
from turbine_pipeline.stats import summarise_power


def cleaned(turbine_id, power):
    return turbine_day(turbine_id=turbine_id, power=power).assign(is_imputed=False)


def summary_row(turbine_id, avg_power, period="2022-03-01"):
    return {"period_start": pd.Timestamp(period), "turbine_id": turbine_id, "avg_power": avg_power}


def test_summary_has_min_max_avg_and_counts_per_turbine():
    readings = pd.concat([cleaned(1, [1.0, 2.0, 3.0, 6.0]), cleaned(2, [4.0, 4.0])])
    readings.loc[1, "is_imputed"] = True

    summary = summarise_power(readings).set_index("turbine_id")

    assert summary.loc[1, ["min_power", "max_power", "avg_power"]].tolist() == [1.0, 6.0, 3.0]
    assert summary.loc[1, "reading_count"] == 4
    assert summary.loc[1, "imputed_count"] == 1
    assert summary.loc[2, "avg_power"] == 4.0


def test_summary_splits_readings_by_day():
    two_days = cleaned(1, [1.0] * 24 + [3.0] * 24)

    summary = summarise_power(two_days)

    assert summary["period_start"].dt.day.tolist() == [1, 2]
    assert summary["avg_power"].tolist() == [1.0, 3.0]


def test_turbine_far_below_fleet_is_flagged():
    fleet = [summary_row(turbine_id, 3.0 + 0.05 * (turbine_id % 3)) for turbine_id in range(1, 15)]
    summary = pd.DataFrame([*fleet, summary_row(15, 0.5)])

    anomalies = detect_anomalies(summary, std_threshold=2.0)

    assert anomalies["turbine_id"].tolist() == [15]
    assert anomalies["direction"].iloc[0] == "below"
    assert anomalies["z_score"].iloc[0] < -2.0


def test_turbine_far_above_fleet_is_flagged_as_above():
    fleet = [summary_row(turbine_id, 3.0 + 0.05 * (turbine_id % 3)) for turbine_id in range(1, 15)]
    summary = pd.DataFrame([*fleet, summary_row(15, 6.0)])

    anomalies = detect_anomalies(summary)

    assert anomalies["direction"].tolist() == ["above"]


def test_fleet_with_no_spread_has_no_anomalies():
    summary = pd.DataFrame([summary_row(turbine_id, 3.0) for turbine_id in range(1, 6)])

    assert detect_anomalies(summary).empty


def test_each_period_is_compared_with_its_own_fleet():
    normal_day = [summary_row(t, 3.0 + 0.1 * (t % 2), "2022-03-01") for t in range(1, 11)]
    low_day = [summary_row(t, 1.0 + 0.1 * (t % 2), "2022-03-02") for t in range(1, 11)]

    anomalies = detect_anomalies(pd.DataFrame(normal_day + low_day))

    # A whole fleet producing less on a calm day is not an anomaly.
    assert anomalies.empty


def test_z_score_uses_sample_standard_deviation():
    summary = pd.DataFrame([summary_row(t, p) for t, p in enumerate([1.0, 1.0, 1.0, 1.0, 5.0])])

    anomalies = detect_anomalies(summary, std_threshold=1.0)

    expected_std = pd.Series([1.0, 1.0, 1.0, 1.0, 5.0]).std()
    assert anomalies["fleet_std_power"].iloc[0] == pytest.approx(expected_std)
    assert anomalies["z_score"].iloc[0] == pytest.approx((5.0 - 1.8) / expected_std)
