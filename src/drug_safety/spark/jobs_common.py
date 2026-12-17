"""Shared CLI plumbing for the three spark-submit entry points."""

from __future__ import annotations

import argparse
import logging
import sys
import time

from drug_safety.ingest.quarters import quarter_key


def base_parser(description: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--quarter", required=True, help="e.g. 2025q2")
    parser.add_argument("--run-id", required=True, help="e.g. 20261215T103000")
    parser.add_argument("--lake", default=None, help="override LAKE_URI (s3://bucket or a path)")
    parser.add_argument("--master", default=None, help="Spark master, default local[*]")
    parser.add_argument("--driver-memory", default=None, help="e.g. 6g")
    return parser


def parse(parser: argparse.ArgumentParser, argv: list[str] | None) -> argparse.Namespace:
    args = parser.parse_args(argv)
    quarter_key(args.quarter)  # validates the format
    return args


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout,
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)


class Timer:
    def __enter__(self):
        self.start = time.perf_counter()
        return self

    def __exit__(self, *exc):
        self.seconds = round(time.perf_counter() - self.start, 1)
