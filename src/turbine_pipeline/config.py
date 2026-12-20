"""Pipeline settings. Every threshold lives here so it can be tuned and tested in one place."""

from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class ValidRange:
    """Physically possible values for a sensor reading. None means no bound on that side."""

    min: float | None = None
    max: float | None = None


@dataclass(frozen=True)
class PipelineConfig:
    data_dir: Path = Path("data")
    file_pattern: str = "data_group_*.csv"
    database_path: Path = Path("turbines.duckdb")

    # Readings are expected once an hour for every turbine.
    reading_frequency: str = "1h"

    # Readings outside these ranges are sensor errors, not real measurements.
    valid_ranges: dict[str, ValidRange] = field(
        default_factory=lambda: {
            "wind_speed": ValidRange(min=0.0, max=40.0),  # m/s
            "wind_direction": ValidRange(min=0.0, max=360.0),  # degrees
            "power_output": ValidRange(min=0.0),  # MW, rated capacity unknown
        }
    )

    # Per-turbine statistical outliers: outside [Q1 - k*IQR, Q3 + k*IQR] within the day.
    # Wind direction is left out: it is circular and spread over the whole compass.
    outlier_columns: tuple[str, ...] = ("wind_speed", "power_output")
    # 3.0 is Tukey's "far out" fence: 1.5 flagged 0.3% of the valid sample month as outliers.
    iqr_multiplier: float = 3.0

    # Gaps up to this many consecutive hours are interpolated; longer gaps are left out.
    max_gap_hours: int = 3

    # A turbine is anomalous when its average output for the period is more than
    # this many standard deviations away from the fleet average.
    anomaly_std_threshold: float = 2.0
