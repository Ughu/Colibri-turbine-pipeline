from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from turbine_pipeline.config import PipelineConfig

SAMPLE_DATA_DIR = Path(__file__).resolve().parents[1] / "data"
DAY_START = datetime(2022, 3, 1)
DAY_END = datetime(2022, 3, 2)


def turbine_day(
    turbine_id: int = 1,
    power: list[float] | None = None,
    wind_speed: float = 12.0,
    wind_direction: float = 180.0,
) -> pd.DataFrame:
    """A full day (24 hourly rows) of readings for one turbine."""
    power = power if power is not None else [3.0] * 24
    return pd.DataFrame(
        {
            "timestamp": pd.date_range(DAY_START, periods=len(power), freq="1h"),
            "turbine_id": turbine_id,
            "wind_speed": wind_speed,
            "wind_direction": wind_direction,
            "power_output": power,
        }
    )


@pytest.fixture
def config(tmp_path: Path) -> PipelineConfig:
    return PipelineConfig(data_dir=tmp_path / "data", database_path=tmp_path / "test.duckdb")
