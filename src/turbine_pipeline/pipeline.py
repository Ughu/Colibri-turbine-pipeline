"""Run the pipeline one day at a time: ingest -> clean -> summarise -> detect -> store."""

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from turbine_pipeline.anomalies import detect_anomalies
from turbine_pipeline.clean import clean_readings
from turbine_pipeline.config import PipelineConfig
from turbine_pipeline.ingest import read_raw_window
from turbine_pipeline.stats import summarise_power
from turbine_pipeline.storage import save_results

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DayReport:
    day: date
    raw_rows: int
    cleaned_rows: int
    imputed_rows: int
    anomalous_turbines: list[int]


def run_day(day: date, config: PipelineConfig) -> DayReport:
    """Process the 24 hours of `day` and store the results.

    Days are processed separately so that a backfill gives exactly the same results
    as the daily runs did, and memory use does not grow with the history.
    """
    start = datetime.combine(day, datetime.min.time())
    end = start + timedelta(days=1)

    raw = read_raw_window(config, start, end)
    cleaned = clean_readings(raw, start, end, config)
    summary = summarise_power(cleaned, period="1D")
    anomalies = detect_anomalies(summary, config.anomaly_std_threshold)
    save_results(config.database_path, start, end, cleaned, summary, anomalies)

    report = DayReport(
        day=day,
        raw_rows=len(raw),
        cleaned_rows=len(cleaned),
        imputed_rows=int(cleaned["is_imputed"].sum()) if not cleaned.empty else 0,
        anomalous_turbines=sorted(anomalies["turbine_id"].tolist()),
    )
    logger.info(
        "%s: %d raw rows -> %d cleaned (%d imputed), anomalous turbines: %s",
        report.day,
        report.raw_rows,
        report.cleaned_rows,
        report.imputed_rows,
        report.anomalous_turbines or "none",
    )
    return report


def run_range(first_day: date, last_day: date, config: PipelineConfig) -> list[DayReport]:
    """Process every day from first_day to last_day, both included."""
    if last_day < first_day:
        raise ValueError(f"last_day {last_day} is before first_day {first_day}")
    days = (first_day + timedelta(days=offset) for offset in range((last_day - first_day).days + 1))
    return [run_day(day, config) for day in days]
