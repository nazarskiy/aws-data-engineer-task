"""CLI entrypoint: python -m app run --year 2025 --month 1"""

import argparse
import logging
import sys
from pathlib import Path

from app.pipeline import run_pipeline


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="app", description="NYC yellow taxi ETL")
    subparsers = parser.add_subparsers(dest="command", required=True)

    run = subparsers.add_parser("run", help="process one month of trip data")
    run.add_argument("--year", type=int, required=True)
    run.add_argument("--month", type=int, required=True, choices=range(1, 13), metavar="1-12")
    run.add_argument("--output", default="data/output", help="output directory")
    run.add_argument("--cache-dir", type=Path, default=Path("data/raw"))
    run.add_argument("--force", action="store_true", help="re-download cached source files")
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    args = build_parser().parse_args(argv)
    if args.year < 2009:  # yellow taxi records start in 2009
        print(f"error: no data before 2009 (got --year {args.year})", file=sys.stderr)
        return 2
    summary = run_pipeline(args.year, args.month, args.output, args.cache_dir, args.force)
    logging.getLogger(__name__).info("done: %s", summary)
    return 0
