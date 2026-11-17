"""Status, clean, gc, and history commands."""

from __future__ import annotations

import argparse
import json
import os
import re
from pathlib import Path

from .cache import Cache
from .cases import discover_cases, runtime_versions
from .catalog import assign_eligibility, make_tools, select_tools
from .environment import bench_env, build_env, host_info
from .model import HarnessError
from .report import md_table
from .runner import prepare_tools
from .storage import read_history


def cmd_status(args: argparse.Namespace) -> int:
    host = host_info()
    args.no_build = True
    tools = select_tools(make_tools(args), args)
    cache = Cache(args.cache_dir)
    # Discovery also reads the peers' versions, so it runs first; when the
    # data cannot be read, the versions are asked for on their own.
    cases: list = []
    cases_error: str | None = None
    try:
        cases = discover_cases(args)
    except HarnessError as error:
        cases_error = str(error)
        runtime_versions(args)
    prepare_tools(tools, args, cache, bench_env(), build_env())
    if cases:
        assign_eligibility(cases, tools)
    print(f"Host: {host.hostname}  {host.cpu_model}  {host.cpu_count} CPUs")
    print(f"Measurement: repeats={args.repeats} warmup={args.warmup} samples={args.min_samples}-{args.max_samples} duration={args.duration}")
    print(f"Data: {args.data_dir}")
    print(f"Cache: {cache.inventory()}")
    print()
    print("Tools:")
    for tool in tools:
        detail = f"  ({tool.build_error})" if tool.build_error else ""
        print(f"  {tool.id:<20} {tool.build_status:<12} {tool.family:<22} {tool.output:<16} {tool.version or '-'}{detail}")
    print()
    print("Cases:")
    if cases_error:
        print(f"  unavailable: {cases_error}")
    for case in cases:
        print(f"  {case.id:<40} eligible={','.join(case.eligible) or 'none'}")
        for entry in case.excluded:
            print(f"    skip {entry['tool']}: {'; '.join(entry['reasons'])}")
    return 0 if not cases_error else 2

def cmd_clean(args: argparse.Namespace) -> int:
    cache = Cache(args.cache_dir)
    if not args.yes:
        # Only the files the cache wrote are listed; anything else in the directory stays.
        for path in cache.cache_files():
            print(f"  {path}")
        raise HarnessError(f"refusing to remove the cache at {cache.root} without --yes")
    with cache.lock():
        removed = cache.remove_files()
    print(f"removed {removed} cache file(s) from {cache.root}")
    return 0


def plan_removal(root: Path) -> list[Path]:
    """The entries under ROOT, ROOT last, for removing one by one. A symlink or any other
    kind of entry is refused before anything is deleted, so a refused run leaves no gap."""
    entries = [root, *sorted(root.rglob("*"))]
    for entry in entries:
        if entry.is_symlink() or not (entry.is_dir() or entry.is_file()):
            raise HarnessError(f"refusing to remove {root}: {entry} is not a plain file or directory")
    return entries


def remove_planned(entries: list[Path]) -> None:
    """Deletes the entries of plan_removal: files first, then each directory once it is empty."""
    for entry in reversed(entries):
        if entry.is_dir():
            entry.rmdir()
        else:
            entry.unlink()


RUN_DIR_RE = re.compile(r"^\d{8}T\d{6}Z")


def cmd_gc(args: argparse.Namespace) -> int:
    report_dir = args.report_dir
    if not report_dir.exists():
        print(f"no reports at {report_dir}")
        return 0
    cache = Cache(args.cache_dir)
    # The listing, the deletions, and the history rewrite all happen under the
    # lock, so a run that holds it is never picked for removal.
    with cache.lock():
        runs = sorted(
            (path for path in report_dir.iterdir() if path.is_dir() and RUN_DIR_RE.match(path.name)),
            key=lambda path: path.name,
        )
        valid_runs = [path for path in runs if (path / "report.json").exists()]
        invalid_runs = [path for path in runs if path not in valid_runs]
        keep = max(1, args.keep_runs)
        remove = invalid_runs + (valid_runs[:-keep] if len(valid_runs) > keep else [])
        if not args.yes:
            if not remove:
                print(f"no run directories to remove; {len(valid_runs)} run(s) retained")
            else:
                print(f"would remove {len(remove)} old run(s), retaining {min(len(valid_runs), keep)}:")
                for path in remove:
                    print(f"  {path.name}")
            print("pass --yes to remove them and to prune stale history and cache entries")
            return 0
        plans = [plan_removal(path) for path in remove]
        for entries in plans:
            remove_planned(entries)
        history = report_dir / "history.jsonl"
        entries = read_history(report_dir)
        kept = [entry for entry in entries if entry.get("report") and (report_dir / entry["report"]).exists()]
        dropped_history = len(entries) - len(kept)
        if history.exists():
            temporary = history.with_name(f".{history.name}.tmp-{os.getpid()}")
            lines = [json.dumps(entry, sort_keys=True) for entry in kept]
            temporary.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
            os.replace(temporary, history)
        build_keys = {tool.build_key or tool.id for tool in make_tools(args) if tool.build_cmd}
        stale_cache = cache.prune_stale(build_keys)
    print(
        f"removed {len(remove)} run(s), {dropped_history} stale history line(s), and "
        f"{stale_cache} stale cache file(s); {min(len(valid_runs), keep)} run(s) retained"
    )
    return 0


def cmd_history(args: argparse.Namespace) -> int:
    history = args.report_dir / "history.jsonl"
    if not history.exists():
        print(f"no history at {history}")
        return 0
    entries = read_history(args.report_dir)
    if not entries:
        print(f"no readable history at {history}")
        return 0
    entries = entries[-max(1, args.limit):]
    rows = [
        [
            entry.get("run_id", "-"),
            entry.get("status", "-"),
            entry.get("cases", "-"),
            entry.get("tools", "-"),
            entry.get("fresh", "-"),
            entry.get("cached", "-"),
            entry.get("checked", "-"),
            f"{entry.get('check_cached', '-')}/{entry.get('check_fresh', '-')}",
            entry.get("failed", "-"),
            entry.get("report", "-"),
        ]
        for entry in entries
    ]
    print(
        md_table(
            ["Run", "Status", "Cases", "Tools", "Fresh", "Cached", "Checked", "Checks reused/fresh", "Failed", "Report"],
            rows,
        )
    )
    return 0
