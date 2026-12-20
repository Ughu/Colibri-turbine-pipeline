"""Clean raw readings: remove bad values, then fill short gaps.

The work is done one turbine at a time by `clean_turbine_window`, which has no side
effects and only needs that turbine's readings for the window. That is the unit that
scales out: on Spark the same function can run per group with
`df.groupBy("turbine_id").applyInPandas(...)`.
"""

from datetime import datetime

import numpy as np
import pandas as pd

from turbine_pipeline.config import PipelineConfig

MEASUREMENT_COLUMNS = ["wind_speed", "wind_direction", "power_output"]
CLEAN_COLUMNS = ["timestamp", "turbine_id", *MEASUREMENT_COLUMNS, "is_imputed"]


def clean_readings(
    raw: pd.DataFrame, start: datetime, end: datetime, config: PipelineConfig
) -> pd.DataFrame:
    """Clean every turbine's readings for the window start <= timestamp < end."""
    cleaned = [
        clean_turbine_window(readings, turbine_id, start, end, config)
        for turbine_id, readings in raw.groupby("turbine_id")
    ]
    if not cleaned:
        return pd.DataFrame(columns=CLEAN_COLUMNS)
    return pd.concat(cleaned, ignore_index=True)


def clean_turbine_window(
    readings: pd.DataFrame,
    turbine_id: int,
    start: datetime,
    end: datetime,
    config: PipelineConfig,
) -> pd.DataFrame:
    """Clean one turbine's readings for one window.

    1. Keep the last reading when a timestamp appears more than once.
    2. Remove values outside the physically valid ranges.
    3. Remove statistical outliers (IQR rule) for this turbine.
    4. Add a row for every expected hour, so missing readings show up as gaps.
    5. Fill gaps of up to `max_gap_hours`; hours still missing a value are dropped.
    """
    series = (
        readings.drop_duplicates(subset="timestamp", keep="last")
        .set_index("timestamp")[MEASUREMENT_COLUMNS]
        .astype("float64")
    )
    series = remove_out_of_range(series, config)
    series = remove_outliers(series, config)

    expected_hours = pd.date_range(start, end, freq=config.reading_frequency, inclusive="left")
    series = series.reindex(expected_hours)
    had_gap = series.isna().any(axis=1)

    series = fill_short_gaps(series, config.max_gap_hours)

    result = series.assign(turbine_id=turbine_id, is_imputed=had_gap)
    result = result.rename_axis("timestamp").reset_index().dropna(subset=MEASUREMENT_COLUMNS)
    return result[CLEAN_COLUMNS]


def remove_out_of_range(readings: pd.DataFrame, config: PipelineConfig) -> pd.DataFrame:
    """Replace values outside their valid range with NaN."""
    readings = readings.copy()
    for column, valid in config.valid_ranges.items():
        lower = -np.inf if valid.min is None else valid.min
        upper = np.inf if valid.max is None else valid.max
        readings[column] = readings[column].where(readings[column].between(lower, upper))
    return readings


def remove_outliers(readings: pd.DataFrame, config: PipelineConfig) -> pd.DataFrame:
    """Replace values outside [Q1 - k*IQR, Q3 + k*IQR] with NaN, per column.

    IQR is used instead of a standard-deviation rule because a single large spike
    inflates the standard deviation and can hide itself.
    """
    readings = readings.copy()
    for column in config.outlier_columns:
        q1, q3 = readings[column].quantile([0.25, 0.75])
        margin = config.iqr_multiplier * (q3 - q1)
        readings[column] = readings[column].where(
            readings[column].between(q1 - margin, q3 + margin)
        )
    return readings


def fill_short_gaps(readings: pd.DataFrame, max_gap: int) -> pd.DataFrame:
    """Fill runs of at most `max_gap` missing values in each column.

    Wind speed and power are interpolated linearly. Wind direction is interpolated on
    the circle, so the gap between 350 and 10 degrees fills with ~0, not 180.
    Gaps at the start or end of the window take the nearest known value.
    """
    filled = readings.copy()
    for column in ["wind_speed", "power_output"]:
        filled[column] = _interpolate_short_gaps(readings[column], max_gap)

    radians = np.deg2rad(readings["wind_direction"])
    sin = _interpolate_short_gaps(np.sin(radians), max_gap)
    cos = _interpolate_short_gaps(np.cos(radians), max_gap)
    circular = np.rad2deg(np.arctan2(sin, cos)) % 360
    filled["wind_direction"] = readings["wind_direction"].fillna(circular)
    return filled


def _interpolate_short_gaps(values: pd.Series, max_gap: int) -> pd.Series:
    if values.notna().sum() == 0:
        return values
    interpolated = values.interpolate(method="time", limit_direction="both")
    return values.mask(_is_short_gap(values, max_gap), interpolated)


def _is_short_gap(values: pd.Series, max_gap: int) -> pd.Series:
    """True for each missing value that belongs to a run of at most `max_gap` missing values."""
    missing = values.isna()
    run_id = (~missing).cumsum()  # a run of NaNs shares the id of the value before it
    run_length = missing.groupby(run_id).transform("sum")
    return missing & (run_length <= max_gap)
