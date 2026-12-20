"""Find turbines whose output for a period is far from the rest of the fleet."""

import numpy as np
import pandas as pd

ANOMALY_COLUMNS = [
    "period_start",
    "turbine_id",
    "avg_power",
    "fleet_avg_power",
    "fleet_std_power",
    "z_score",
    "direction",
]


def detect_anomalies(summary: pd.DataFrame, std_threshold: float = 2.0) -> pd.DataFrame:
    """Return the turbines whose average power is more than `std_threshold` standard
    deviations from the fleet's average for the same period.

    The fleet average and standard deviation are taken over the turbines' period
    averages (sample standard deviation). A period where every turbine has the same
    average has no spread, so nothing in it is flagged.
    """
    if summary.empty:
        return pd.DataFrame(columns=ANOMALY_COLUMNS)

    by_period = summary.groupby("period_start")["avg_power"]
    scored = summary.assign(
        fleet_avg_power=by_period.transform("mean"),
        fleet_std_power=by_period.transform("std"),
    )
    spread = scored["fleet_std_power"].replace(0.0, np.nan)
    scored["z_score"] = (scored["avg_power"] - scored["fleet_avg_power"]) / spread
    scored["direction"] = np.where(scored["z_score"] < 0, "below", "above")

    anomalies = scored[scored["z_score"].abs() > std_threshold]
    return anomalies[ANOMALY_COLUMNS].reset_index(drop=True)
