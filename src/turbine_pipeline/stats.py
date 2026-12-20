"""Summary statistics of power output for each turbine and period."""

import pandas as pd

SUMMARY_COLUMNS = [
    "period_start",
    "turbine_id",
    "min_power",
    "max_power",
    "avg_power",
    "reading_count",
    "imputed_count",
]


def summarise_power(cleaned: pd.DataFrame, period: str = "1D") -> pd.DataFrame:
    """Return min, max and average power per turbine for each period (daily by default).

    reading_count and imputed_count show how much of the period the figures are based
    on, so a day built mostly from filled-in values can be spotted.
    """
    if cleaned.empty:
        return pd.DataFrame(columns=SUMMARY_COLUMNS)

    summary = (
        cleaned.groupby(["turbine_id", pd.Grouper(key="timestamp", freq=period)])
        .agg(
            min_power=("power_output", "min"),
            max_power=("power_output", "max"),
            avg_power=("power_output", "mean"),
            reading_count=("power_output", "size"),
            imputed_count=("is_imputed", "sum"),
        )
        .reset_index()
        .rename(columns={"timestamp": "period_start"})
    )
    return summary[SUMMARY_COLUMNS].sort_values(["period_start", "turbine_id"], ignore_index=True)
