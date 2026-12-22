# Wind Turbine Data Pipeline

A daily batch pipeline that reads the raw turbine CSVs, cleans them, calculates power
statistics per turbine, flags turbines that deviate from the fleet, and stores the
results in DuckDB.

There are two implementations, sharing one cleaning module:

| | Where | Stack | Details |
|---|---|---|---|
| **Local** | this folder (`src/turbine_pipeline/`) | pandas and DuckDB | this README |
| **Databricks** | [`sdp-turbine-pipeline/`](sdp-turbine-pipeline/README.md) | Spark Declarative Pipelines, deployed as a Databricks Asset Bundle | [its README](sdp-turbine-pipeline/README.md) |

## Running it

Requires Python 3.10+.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Process one day (the normal daily run)
python -m turbine_pipeline --date 2022-03-10

# Backfill a range (each day is processed on its own)
python -m turbine_pipeline --start 2022-03-01 --end 2022-03-31

# Tests
pytest
```

Results are written to `turbines.duckdb` (change it with `--database`; the CSV folder
with `--data-dir`). To look at them:

```bash
python -c "import duckdb; print(duckdb.connect('turbines.duckdb').sql('SELECT * FROM power_anomalies'))"
```

## Design

```
data_group_*.csv ──► ingest ──► clean ──► summarise ──► detect anomalies ──► DuckDB
                     (DuckDB)   (pandas, per turbine)                         cleaned_readings
                                                                              power_summary
                                                                              power_anomalies
```

| Module | Responsibility |
|---|---|
| `ingest.py` | Reads one day from all group files with DuckDB. Values are converted with `TRY_CAST`, so malformed values become nulls instead of failing the load. |
| `clean.py` | Per turbine: removes duplicates, impossible values and outliers, adds a row for every expected hour, and fills short gaps. |
| `stats.py` | Min, max and average power per turbine per day, plus reading and imputed counts. |
| `anomalies.py` | Flags turbines whose daily average is more than 2 standard deviations from the fleet average. |
| `storage.py` | Replaces the day's rows in all three tables in one transaction. |
| `pipeline.py` | Runs the steps for a day or a range of days. |
| `config.py` | Every threshold in one place. |

Each step is a function that takes a DataFrame and returns a DataFrame. None of them
read files or write to the database, so each one is tested on small hand-built inputs.
Only `ingest` and `storage` do I/O.

### Cleaning, in order

1. **Duplicates**: when a turbine has two readings for the same hour, the last one is kept.
2. **Impossible values** become missing: negative power, wind speed outside 0–40 m/s,
   wind direction outside 0–360°.
3. **Outliers** become missing: values outside `[Q1 − 3·IQR, Q3 + 3·IQR]` for that
   turbine on that day (wind speed and power). The IQR is used because, unlike the
   standard deviation, a single large spike can't widen the limit enough to hide itself.
4. **Missing hours**: the readings are put on a complete hourly grid, so an entry the
   sensors never sent shows up as a gap rather than going unnoticed.
5. **Filling**: gaps of up to 3 consecutive hours are interpolated over time. Wind direction
   is interpolated around the circle (350° → 10° fills with 0°, not 180°). Longer gaps are
   left out rather than filled with made-up data. Filled rows have `is_imputed = true`.

### Outliers versus anomalies

These are kept apart on purpose:

- An **outlier** is a single bad reading, such as a sensor spike. It is removed during cleaning.
- An **anomaly** is a turbine whose whole day is out of line with the rest of the fleet.
  It is real behaviour, so it is kept in the data and reported.

Each turbine is compared with the fleet on the same day, not with its own history. A calm
day, when every turbine produces less, is therefore not an anomaly.

## Assumptions

- Readings are hourly, and a day runs from 00:00 to 24:00 with no timezone information.
- The turbines expected on a day are the ones that sent at least one reading that day.
  With a turbine registry, a turbine that sent nothing could be reported too.
- The turbines' rated capacity isn't given, so power has a lower limit (0 MW) but its
  upper limit comes only from the statistical outlier check.
- "Outside 2 standard deviations from the mean" is read as the turbine's daily average
  power compared with the fleet's daily average. It uses the sample standard deviation
  across the turbines.
- Gaps aren't filled across midnight. Because each day is processed on its own, a backfill
  gives exactly the same results as the daily runs did.
- Running a day again (for example after late data arrives) replaces that day's stored
  results; it never adds duplicates.

## Notes on the sample data

- The provided month is complete and clean: 744 hourly readings per turbine, with no gaps,
  nulls or impossible values. The tests therefore inject faults (missing rows, blank and
  unreadable values, spikes, negative values, a turbine underperforming all day) to show
  that cleaning and anomaly detection work. See `tests/test_pipeline.py`.
- With the usual 1.5·IQR fence, 38 valid readings (0.3%) in the sample month were flagged as
  outliers, so the fence is 3·IQR (Tukey's "far out" fence). It flags none of the valid
  month and still catches real spikes.
- Power output doesn't correlate with wind speed in the sample (r ≈ 0.00), so no
  power-curve model is used to estimate "expected" output. The fleet comparison is used instead.
- The values look like independent random numbers, so a 2σ rule flags about one turbine-day
  in twenty by chance: 17 turbine-days in the sample month. On real data, raising the
  threshold or requiring the deviation to persist across several days would reduce that.

## Running on Databricks

The repository root is also a Databricks Asset Bundle (`databricks.yml` and `resources/`).
It deploys a declarative pipeline that reuses `clean_turbine_window`, plus a job that loads
the sample CSVs and refreshes the pipeline:

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com
databricks bundle deploy
databricks bundle run turbine_sdp_job
```

See [`sdp-turbine-pipeline/README.md`](sdp-turbine-pipeline/README.md) for details.

## Scaling up

- **Locally**: DuckDB reads the CSVs in parallel and only loads the day being processed,
  so memory depends on one day of data, not on the size of the full history.
- **On Databricks**: the pipeline cleans each turbine-day as a separate group, so adding
  turbines or months of history adds parallel work rather than memory pressure on one
  machine.
- **Next steps for production**: run the job on a daily schedule with yesterday's date.
  Auto Loader is not a drop-in fit here: it picks up new files, but these CSVs are
  appended in place, so the batch read of a date range stays the simpler and correct
  choice. If the source could write one file per day instead, Auto Loader into a bronze
  table would be the next step.
