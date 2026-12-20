"""Store processed results in DuckDB.

Writes replace the window being processed, inside one transaction, so re-running a day
(for example after late data arrives) gives the same result and never duplicates rows.
"""

from datetime import datetime
from pathlib import Path

import duckdb
import pandas as pd

_SCHEMA = """
    CREATE TABLE IF NOT EXISTS cleaned_readings (
        timestamp       TIMESTAMP NOT NULL,
        turbine_id      INTEGER   NOT NULL,
        wind_speed      DOUBLE    NOT NULL,
        wind_direction  DOUBLE    NOT NULL,
        power_output    DOUBLE    NOT NULL,
        is_imputed      BOOLEAN   NOT NULL,
        PRIMARY KEY (turbine_id, timestamp)
    );
    CREATE TABLE IF NOT EXISTS power_summary (
        period_start    TIMESTAMP NOT NULL,
        turbine_id      INTEGER   NOT NULL,
        min_power       DOUBLE    NOT NULL,
        max_power       DOUBLE    NOT NULL,
        avg_power       DOUBLE    NOT NULL,
        reading_count   INTEGER   NOT NULL,
        imputed_count   INTEGER   NOT NULL,
        PRIMARY KEY (turbine_id, period_start)
    );
    CREATE TABLE IF NOT EXISTS power_anomalies (
        period_start    TIMESTAMP NOT NULL,
        turbine_id      INTEGER   NOT NULL,
        avg_power       DOUBLE    NOT NULL,
        fleet_avg_power DOUBLE    NOT NULL,
        fleet_std_power DOUBLE    NOT NULL,
        z_score         DOUBLE    NOT NULL,
        direction       VARCHAR   NOT NULL,
        PRIMARY KEY (turbine_id, period_start)
    );
"""

# Table name -> column that places a row inside the processed window.
_WINDOW_COLUMN = {
    "cleaned_readings": "timestamp",
    "power_summary": "period_start",
    "power_anomalies": "period_start",
}


def save_results(
    database_path: Path,
    start: datetime,
    end: datetime,
    cleaned: pd.DataFrame,
    summary: pd.DataFrame,
    anomalies: pd.DataFrame,
) -> None:
    """Replace everything stored for start <= time < end with the new results."""
    frames = {
        "cleaned_readings": cleaned,
        "power_summary": summary,
        "power_anomalies": anomalies,
    }
    with duckdb.connect(str(database_path)) as connection:
        connection.execute(_SCHEMA)
        connection.begin()
        try:
            for table, frame in frames.items():
                column = _WINDOW_COLUMN[table]
                connection.execute(
                    f"DELETE FROM {table} WHERE {column} >= ? AND {column} < ?", [start, end]
                )
                if not frame.empty:
                    connection.register("incoming", frame)
                    connection.execute(f"INSERT INTO {table} BY NAME SELECT * FROM incoming")
                    connection.unregister("incoming")
            connection.commit()
        except Exception:
            connection.rollback()
            raise
