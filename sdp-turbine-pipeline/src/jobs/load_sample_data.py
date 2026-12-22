"""Copy the sample CSVs into the raw Volume. Files already there are left unchanged."""

import argparse
import shutil
from pathlib import Path

def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample-dir", type=Path, required=True)
    parser.add_argument("--volume-dir", type=Path, required=True)
    args = parser.parse_args()

    for csv in sorted(args.sample_dir.glob("*.csv")):
        target = args.volume_dir / csv.name
        if target:
            print(f"{taget} already exists, no changes")
            continue
        shutil.copy(csv, target)
        print(f"copied {csv} to {target}")

if __name__ == "__main__":
    main()