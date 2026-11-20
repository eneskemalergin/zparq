"""Command line entry point."""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import traceback
from collections.abc import Sequence
from pathlib import Path

from .commands import cmd_clean, cmd_gc, cmd_history, cmd_status
from .constants import (
    DEFAULT_CACHE_DIR,
    DEFAULT_DATA_DIR,
    DEFAULT_PYTHON,
    DEFAULT_REPORT_DIR,
    DEFAULT_ZEBRAC,
    TIMING_LOCK,
)
from .model import HarnessError
from .run import cmd_run


def add_paths(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--cache-dir", type=Path, default=DEFAULT_CACHE_DIR)
    parser.add_argument("--report-dir", type=Path, default=DEFAULT_REPORT_DIR)

def add_selection(parser: argparse.ArgumentParser) -> None:
    """Which inputs and tools a command works on."""
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--manifest", type=Path, action="append", default=[], help="case manifest; repeatable")
    parser.add_argument("--python", type=Path, default=DEFAULT_PYTHON, help="the pinned peer Python")
    parser.add_argument("--tool", action="append", default=[], help="tool id; repeatable")
    parser.add_argument("--case", action="append", default=[], help="case id; repeatable")
    parser.add_argument("--tier", action="append", default=[], help="case tier filter; repeatable")

def add_output(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--verbose", "-v", action="count", default=0)
    parser.add_argument("--quiet", "-q", action="store_true")

def add_measurement(parser: argparse.ArgumentParser, *, from_environment: bool) -> None:
    default_repeats = int(os.environ.get("REPEATS", "3")) if from_environment else 3
    default_warmup = int(os.environ.get("WARMUP", "1")) if from_environment else 1
    default_min = int(os.environ.get("MIN_SAMPLES", "5")) if from_environment else 5
    default_max = int(os.environ.get("MAX_SAMPLES", "8")) if from_environment else 8
    default_duration = int(os.environ.get("DURATION", "2000")) if from_environment else 2000
    parser.add_argument("--repeats", type=int, default=default_repeats)
    parser.add_argument("--warmup", type=int, default=default_warmup)
    parser.add_argument("--min-samples", type=int, default=default_min)
    parser.add_argument("--max-samples", type=int, default=default_max)
    parser.add_argument("--duration", type=int, default=default_duration)

def add_build_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--rebuild", action="store_true", help="force tool rebuilds")
    parser.add_argument("--no-build", action="store_true", help="never build; skip stale tools")
    parser.add_argument(
        "--build-timeout",
        type=float,
        default=float(os.environ.get("BUILD_TIMEOUT", "1800")),
    )

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="build, check, time, and report")
    add_paths(run)
    add_selection(run)
    add_output(run)
    add_measurement(run, from_environment=True)
    add_build_options(run)
    run.add_argument("--zebrac", default=DEFAULT_ZEBRAC)
    run.add_argument(
        "--timing-lock",
        type=Path,
        default=TIMING_LOCK,
        help="the lock file each timed batch holds, shared with validation's timing stages",
    )
    run.add_argument("--timeout", type=float, default=float(os.environ.get("TIMEOUT", "900")))
    run.add_argument("--check-timeout", type=float, default=float(os.environ.get("CHECK_TIMEOUT", "180")))
    run.add_argument("--helper-timeout", type=float, default=float(os.environ.get("HELPER_TIMEOUT", "120")))
    run.add_argument("--force", action="store_true", help="ignore all result cache entries")
    run.add_argument("--force-tool", action="append", default=[], help="ignore result cache for a tool")
    run.add_argument("--force-case", action="append", default=[], help="ignore result cache for a case")
    run.add_argument("--check-only", action="store_true", help="check outputs without timing")
    run.add_argument("--dry-run", action="store_true", help="show build and case plan without running")
    run.add_argument("--build-only", action="store_true", help="build the selected tools and report their state; run nothing")
    run.add_argument("--no-cache", action="store_true", help="do not read or write result, check, or reference caches")
    run.add_argument("--ignore-host", action="store_true", help="omit host identity from result cache")
    run.add_argument("--max-load", type=float, default=None, help="refuse to run above this load1")
    run.add_argument("--require-all", action="store_true", help="exit nonzero if any selected result fails")

    status = sub.add_parser("status", help="show tools, cases, and capabilities without running")
    add_paths(status)
    add_selection(status)
    add_output(status)
    add_measurement(status, from_environment=False)

    history = sub.add_parser("history", help="show recent per-run reports")
    history.add_argument("--report-dir", type=Path, default=DEFAULT_REPORT_DIR)
    history.add_argument("--limit", type=int, default=20)

    clean = sub.add_parser("clean", help="remove the benchmark cache")
    clean.add_argument("--cache-dir", type=Path, default=DEFAULT_CACHE_DIR)
    clean.add_argument("--yes", action="store_true")

    gc = sub.add_parser("gc", help="remove old report directories and history lines")
    add_paths(gc)
    gc.add_argument("--python", type=Path, default=DEFAULT_PYTHON, help=argparse.SUPPRESS)
    gc.add_argument("--keep-runs", type=int, default=20)
    gc.add_argument("--yes", action="store_true")
    return parser

def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if hasattr(args, "python"):
        args.python = Path(args.python).absolute()
    if hasattr(args, "zebrac"):
        # The measured PATH is fixed, so a bare command name is resolved here, with the caller's PATH.
        args.zebrac = shutil.which(args.zebrac) or args.zebrac
    try:
        if args.command == "run":
            return cmd_run(args)
        if args.command == "status":
            return cmd_status(args)
        if args.command == "history":
            return cmd_history(args)
        if args.command == "gc":
            return cmd_gc(args)
        if args.command == "clean":
            return cmd_clean(args)
    except HarnessError as error:
        print(f"bench: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("bench: interrupted", file=sys.stderr)
        return 130
    except Exception as error:  # noqa: BLE001 - CLI boundary
        print(f"bench: {type(error).__name__}: {error}", file=sys.stderr)
        if getattr(args, "verbose", 0):
            traceback.print_exc()
        return 2
    return 2
