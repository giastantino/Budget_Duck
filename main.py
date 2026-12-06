"""Refresh the current Splitwise CSVs and Excel planners."""

import argparse
import logging
from pathlib import Path

from scripts.budget_pipeline import refresh


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--person", choices=("both", "jakub", "lucja"), default="both")
    parser.add_argument("--month", metavar="MM.RRRR", help="Find groups by month in their names")
    parser.add_argument("--config", type=Path, default=Path(__file__).with_name("budget.toml"))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.month:
            refresh(args.config, args.person, month=args.month)
        else:
            refresh(args.config, args.person)
    except Exception as error:
        logging.error("Import failed: %s", error)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
