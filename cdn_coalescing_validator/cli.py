"""Command-line entry point for deterministic acceptance validation."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import List, Optional

from .acceptance import write_reports
from .scenario import format_report, run_acceptance


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cdn-coalescing-validator",
        description="Validate version/range/condition-safe CDN origin coalescing.",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="Use fewer stable objects and cache-hit rounds.",
    )
    parser.add_argument(
        "--output",
        default="artifacts/cdn-origin-coalescing-report.json",
        help="JSON report path (default: artifacts/cdn-origin-coalescing-report.json).",
    )
    parser.add_argument(
        "--fail-on-failure",
        action="store_true",
        help="Return a non-zero exit code when any acceptance gate fails.",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    report = run_acceptance(quick=args.quick)
    paths = write_reports(report, Path(args.output))
    print(format_report(report))
    print(f"\nJSON report: {paths['report']}")
    print(f"Gate summary: {paths['result']}")
    if args.fail_on_failure and not report["passed"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
