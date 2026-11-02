"""Build, status, clean, and history commands."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil

from .cache import Cache
from .cases import discover_cases
from .catalog import assign_eligibility, make_tools, select_tools
from .environment import bench_env, build_env, host_info, python_versions
from .model import HarnessError
from .report import md_table
from .runner import prepare_tools


def cmd_build(args: argparse.Namespace) -> int:
    env = bench_env(args)
    versions = python_versions(args.python, env)
    args.python_versions = versions
    build_environment = build_env(args)
    tools = select_tools(make_tools(args), args)
    cache = Cache(args.cache_dir)
    with cache.lock(not args.no_lock):
        prepare_tools(tools, args, cache, env, build_environment)
    for tool in tools:
        detail = tool.build_error or tool.notes
        print(f"{tool.id}: {tool.build_status}" + (f" ({detail})" if detail else ""))
    failed = [tool for tool in tools if tool.build_status in {"failed", "unavailable", "stale"}]
    return 1 if failed else 0

def cmd_status(args: argparse.Namespace) -> int:
    host = host_info()
    env = bench_env(args)
    versions = python_versions(args.python, env)
    args.python_versions = versions
    args.no_build = True
    build_environment = build_env(args)
    tools = select_tools(make_tools(args), args)
    cache = Cache(args.cache_dir)
    prepare_tools(tools, args, cache, env, build_environment)
    cases = discover_cases(args)
    assign_eligibility(cases, tools)
    print(f"Host: {host.hostname}  {host.cpu_model}  {host.cpu_count} CPUs")
    print(f"Measurement: repeats={args.repeats} warmup={args.warmup} samples={args.min_samples}-{args.max_samples} duration={args.duration}")
    print(f"Data: {args.data_dir}")
    print(f"Cache: {cache.inventory()}")
    print()
    print("Tools:")
    for tool in tools:
        detail = f"  ({tool.build_error})" if tool.build_error else ""
        print(f"  {tool.id:<16} {tool.build_status:<12} {tool.family:<22} {tool.output:<16} {tool.version or '-'}{detail}")
    print()
    print("Cases:")
    for case in cases:
        print(f"  {case.id:<40} eligible={','.join(case.eligible) or 'none'}")
        for entry in case.excluded:
            print(f"    skip {entry['tool']}: {'; '.join(entry['reasons'])}")
    return 0

def cmd_clean(args: argparse.Namespace) -> int:
    cache = Cache(args.cache_dir)
    if not args.yes:
        raise HarnessError("refusing to remove the cache without --yes")
    with cache.lock(not args.no_lock):
        if cache.root.exists():
            shutil.rmtree(cache.root)
    print(f"removed {cache.root}")
    return 0

RUN_DIR_RE = re.compile(r"^\d{8}T\d{6}Z")


def cmd_gc(args: argparse.Namespace) -> int:
    report_dir = args.report_dir
    if not report_dir.exists():
        print(f"no reports at {report_dir}")
        return 0
    runs = sorted(
        (path for path in report_dir.iterdir() if path.is_dir() and RUN_DIR_RE.match(path.name)),
        key=lambda path: path.name,
    )
    valid_runs = [path for path in runs if (path / "report.json").exists()]
    invalid_runs = [path for path in runs if path not in valid_runs]
    keep = max(1, args.keep_runs)
    remove = invalid_runs + (valid_runs[:-keep] if len(valid_runs) > keep else [])
    if not remove:
        print(f"no run directories to remove; {len(valid_runs)} run(s) retained")
        if not args.yes:
            print("pass --yes to prune stale history lines")
            return 0
    elif not args.yes:
        print(f"would remove {len(remove)} old run(s), retaining {min(len(valid_runs), keep)}:")
        for path in remove:
            print(f"  {path.name}")
        print("pass --yes to remove them")
        return 0
    cache = Cache(args.cache_dir)
    dropped_history = 0
    with cache.lock(not args.no_lock):
        for path in remove:
            shutil.rmtree(path)
        history = report_dir / "history.jsonl"
        if history.exists():
            lines = history.read_text(encoding="utf-8", errors="replace").splitlines()
            kept = []
            for line in lines:
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError:
                    continue
                report = entry.get("report")
                if report and (report_dir / report).exists():
                    kept.append(json.dumps(entry, sort_keys=True))
            dropped_history = len(lines) - len(kept)
            temporary = history.with_name(f".{history.name}.tmp-{os.getpid()}")
            temporary.write_text("\n".join(kept) + ("\n" if kept else ""), encoding="utf-8")
            os.replace(temporary, history)
    print(
        f"removed {len(remove)} run(s) and {dropped_history} stale history line(s); "
        f"{min(len(valid_runs), keep)} run(s) retained"
    )
    return 0
    if not args.yes:
        print(f"would remove {len(remove)} old run(s), retaining {min(len(runs), keep)}:")
        for path in remove:
            print(f"  {path.name}")
        print("pass --yes to remove them")
        return 0
    cache = Cache(args.cache_dir)
    with cache.lock(not args.no_lock):
        for path in remove:
            shutil.rmtree(path)
        history = report_dir / "history.jsonl"
        if history.exists():
            kept = []
            for line in history.read_text(encoding="utf-8", errors="replace").splitlines():
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError:
                    continue
                report = entry.get("report")
                if report and (report_dir / report).exists():
                    kept.append(json.dumps(entry, sort_keys=True))
            temporary = history.with_name(f".{history.name}.tmp-{os.getpid()}")
            temporary.write_text("\n".join(kept) + ("\n" if kept else ""), encoding="utf-8")
            os.replace(temporary, history)
    print(f"removed {len(remove)} old run(s); {min(len(valid_runs), keep)} retained")
    return 0


def cmd_history(args: argparse.Namespace) -> int:
    history = args.report_dir / "history.jsonl"
    if not history.exists():
        print(f"no history at {history}")
        return 0
    entries = []
    for line in history.read_text(encoding="utf-8", errors="replace").splitlines():
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(entry, dict):
            entries.append(entry)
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
