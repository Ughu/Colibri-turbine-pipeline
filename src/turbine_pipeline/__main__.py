"""Command line entry point.

python -m turbine_pipeline --date 2022-03-05
python -m turbine_pipeline --start 2022-03-01 --end 2022-03-31
"""

import argparse
import logging
from datetime import date
from pathlib import Path

from turbine_pipeline.config import PipelineConfig
from turbine_pipeline.pipeline import run_range


def main() -> None:
    parser = argparse.ArgumentParser(description="Process wind turbine readings.")
    parser.add_argument("--date", type=date.fromisoformat, help="Single day to process.")
    parser.add_argument("--start", type=date.fromisoformat, help="First day of a range.")
    parser.add_argument("--end", type=date.fromisoformat, help="Last day of a range (included).")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--database", type=Path, default=Path("turbines.duckdb"))
    args = parser.parse_args()

    if args.date and (args.start or args.end):
        parser.error("use either --date or --start/--end")
    first_day = args.date or args.start
    last_day = args.date or args.end
    if not (first_day and last_day):
        parser.error("give --date, or both --start and --end")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    config = PipelineConfig(data_dir=args.data_dir, database_path=args.database)
    run_range(first_day, last_day, config)


if __name__ == "__main__":
    main()
