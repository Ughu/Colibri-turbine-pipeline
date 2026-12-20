"""Read one time window of raw readings from the appended CSV files.

DuckDB scans every group file in parallel and only the requested window reaches pandas,
so memory use depends on the window size, not on how large the files have grown.
"""

from datetime import datetime

import duckdb
import pandas as pd

from turbine_pipeline.config import PipelineConfig

RAW_COLUMNS = ["timestamp", "turbine_id", "wind_speed", "wind_direction", "power_output"]

# Everything is read as text and converted with TRY_CAST, so a malformed value becomes
# NULL (and is handled by cleaning) instead of failing the whole load.
_READ_WINDOW_SQL = """
    SELECT
        TRY_CAST(timestamp AS TIMESTAMP)      AS timestamp,
        TRY_CAST(turbine_id AS INTEGER)       AS turbine_id,
        TRY_CAST(wind_speed AS DOUBLE)        AS wind_speed,
        TRY_CAST(wind_direction AS DOUBLE)    AS wind_direction,
        TRY_CAST(power_output AS DOUBLE)      AS power_output
    FROM read_csv($files, header = true, all_varchar = true)
    WHERE TRY_CAST(timestamp AS TIMESTAMP) >= $start
      AND TRY_CAST(timestamp AS TIMESTAMP) <  $end
"""


def read_raw_window(config: PipelineConfig, start: datetime, end: datetime) -> pd.DataFrame:
    """Return the raw readings with start <= timestamp < end from all group files.

    Rows whose timestamp or turbine_id cannot be parsed are dropped, because they
    cannot be assigned to a turbine or an hour.
    """
    files = sorted(str(path) for path in config.data_dir.glob(config.file_pattern))
    if not files:
        raise FileNotFoundError(f"No files match {config.file_pattern} in {config.data_dir}")

    with duckdb.connect() as connection:
        raw = connection.execute(
            _READ_WINDOW_SQL, {"files": files, "start": start, "end": end}
        ).df()

    return raw.dropna(subset=["turbine_id"]).astype({"turbine_id": "int64"})[RAW_COLUMNS]
