"""Build preparation, correctness checks, timing, and cache identities."""

from __future__ import annotations

import argparse
import dataclasses
import re
import shlex
import time
from pathlib import Path
from typing import Any

from .cache import Cache
from .constants import CHECKER_VERSION, ROOT, SCHEMA_VERSION
from .model import Case, HarnessError, HostInfo, Measurement, Tool
from .process import command_first_line, run_command
from .storage import (
    crc32_of,
    file_stamp,
    fingerprint_paths,
    fingerprint_summary,
    read_history,
    read_json,
)
from .versions import compose_version, receipt


def compiler_version(tool: Tool, env: dict[str, str]) -> str:
    if not tool.compiler_cmd:
        return ""
    return command_first_line(tool.compiler_cmd, cwd=tool.build_cwd, env=env, memo=True)

def prepare_tools(
    tools: list[Tool],
    args: argparse.Namespace,
    cache: Cache,
    env: dict[str, str],
    build_environment: dict[str, str],
    dry_run: bool = False,
) -> None:
    python_versions_value = getattr(args, "python_versions", {})
    rebuild = getattr(args, "rebuild", False)
    no_build = getattr(args, "no_build", False)
    build_timeout = getattr(args, "build_timeout", 1800)
    # Tools that share source paths (the zarrow modes) share one walk of them.
    fingerprints: dict[tuple[str, ...], dict[str, Any]] = {}
    for tool in tools:
        key = tuple(str(path) for path in tool.source_paths)
        if key not in fingerprints:
            fingerprints[key] = fingerprint_summary(fingerprint_paths(tool.source_paths))
        tool.source_summary = fingerprints[key]
        if tool.baseline:
            tool.binary_stamp = dataclasses.asdict(file_stamp(tool.binary)) if tool.binary and tool.binary.exists() else None
            if tool.binary_stamp is None:
                tool.build_status = "unavailable"
                tool.build_error = f"binary is missing: {tool.binary}"
            else:
                tool.build_status = "ready"
            # A baseline's id ends in its runtime: startup-native, startup-pyarrow, startup-duckdb.
            runtime = tool.id.removeprefix("startup-")
            runtime_version = python_versions_value.get(runtime) if runtime != "native" else None
            tool.version = f"{runtime} {runtime_version}" if runtime_version else runtime
            continue
        tool.compiler = compiler_version(tool, env)
        if tool.peer is not None:
            fields = receipt(tool.peer)
            tool.binary_stamp = dataclasses.asdict(file_stamp(tool.binary)) if tool.binary and tool.binary.exists() else None
            tool.source_summary = {**tool.source_summary, "receipt": fields.get("identity")}
            if tool.id in ("pyarrow", "duckdb"):
                tool.version = f"{tool.id} {python_versions_value.get(tool.id)}"
            else:
                version = fields.get("version", "")
                tool.version = f"{tool.peer} {version}" if version[:1].isdigit() else version
            missing = not fields or (tool.binary is not None and tool.binary_stamp is None)
            if tool.id in ("pyarrow", "duckdb") and python_versions_value.get(tool.id) is None:
                missing = True
            tool.build_status = "unavailable" if missing else "ready"
            if missing:
                tool.build_error = f"not installed; run: bash tools/install.sh build {tool.peer}"
            continue

        binary = tool.binary
        build_key = tool.build_key or tool.id
        tool.binary_stamp = dataclasses.asdict(file_stamp(binary)) if binary and binary.exists() else None
        build_identity = {
            "tool": build_key,
            "source": tool.source_summary,
            "compiler": tool.compiler,
            "command": tool.build_cmd,
            "cwd": str(tool.build_cwd),
            "env": build_environment,
        }
        cached = cache.read_build(build_key)
        cached_matches = bool(cached and cached.get("identity") == build_identity and tool.binary_stamp and cached.get("binary") == tool.binary_stamp)
        if cached_matches and not rebuild:
            tool.build_status = "cached"
            tool.version = compose_version(tool.compiler, tool.version)
            continue

        if dry_run:
            if no_build and tool.binary_stamp is None:
                tool.build_status = "unavailable"
                tool.build_error = f"binary is missing: {binary}"
            elif rebuild:
                tool.build_status = "would-rebuild"
            elif no_build:
                tool.build_status = "stale"
                tool.build_error = "a real --no-build run would skip this tool"
            else:
                tool.build_status = "would-build"
            tool.version = compose_version(tool.compiler, tool.version)
            continue

        if no_build:
            stale = False
            if tool.binary_stamp and tool.source_summary.get("latest_mtime_ns", 0) > tool.binary_stamp["mtime_ns"]:
                stale = True
            if tool.binary_stamp and not stale and cached is None:
                tool.build_status = "ready"
                tool.version = compose_version(tool.compiler, tool.version)
                continue
            tool.build_status = "stale" if tool.binary_stamp else "unavailable"
            tool.build_error = "source changed or binary missing; rerun without --no-build"
            continue

        started = time.monotonic()
        try:
            run_command(
                tool.build_cmd,
                cwd=tool.build_cwd,
                env=build_environment,
                timeout=build_timeout,
            )
        except HarnessError as error:
            tool.build_status = "failed"
            tool.build_error = str(error)
            tool.build_seconds = time.monotonic() - started
            continue
        tool.build_seconds = time.monotonic() - started
        tool.binary_stamp = dataclasses.asdict(file_stamp(binary)) if binary and binary.exists() else None
        if tool.binary is not None and tool.binary_stamp is None:
            tool.build_status = "failed"
            tool.build_error = f"build succeeded but binary is missing: {tool.binary}"
            continue
        tool.build_status = "built"
        tool.version = compose_version(tool.compiler, tool.version)
        cache.write_build(build_key, build_identity, tool.binary_stamp)

OUTPUT_RE = re.compile(r"rows=(\d+)\s+nulls=(\d+)\s+acc=(\d+)")

METRIC_KEYS = (
    "wall_time",
    "peak_rss",
    "minor_faults",
    "major_faults",
    "cpu_cycles",
    "instructions",
    "cache_references",
    "cache_misses",
    "branch_misses",
)


def compact_metrics(raw: dict[str, Any]) -> dict[str, Any]:
    """Keep the report-friendly summaries, not the full zebrac payload."""
    metrics: dict[str, Any] = {}
    for key in METRIC_KEYS:
        value = raw.get(key)
        if isinstance(value, dict):
            metrics[key] = {
                field: value[field]
                for field in ("mean", "median", "std_dev", "min", "max", "sample_count", "unit")
                if field in value
            }
    metrics["sample_count"] = int(raw.get("sample_count", 0) or 0)
    metrics["failed_sample_count"] = int(raw.get("failed_sample_count", 0) or 0)
    return metrics


def parse_output(text: str) -> dict[str, int] | None:
    match = OUTPUT_RE.search(text)
    if not match:
        return None
    return {"rows": int(match.group(1)), "nulls": int(match.group(2)), "acc": int(match.group(3))}

def run_tool_once(
    tool: Tool,
    case: Case,
    repeats: int,
    env: dict[str, str],
    timeout: float,
) -> dict[str, Any]:
    command = tool.command_for(case, repeats)
    try:
        result = run_command(command, cwd=ROOT, env=env, timeout=timeout, check=False)
    except HarnessError as error:
        return {"ok": False, "error": str(error), "command": command, "stdout": "", "stderr": ""}
    parsed = parse_output(result.stdout)
    if result.returncode != 0:
        return {
            "ok": False,
            "error": f"exit {result.returncode}: {(result.stderr or result.stdout).strip()[-2000:]}",
            "command": command,
            "stdout": result.stdout[-2000:],
            "stderr": result.stderr[-2000:],
        }
    if parsed is None:
        return {
            "ok": False,
            "error": f"unexpected output: {result.stdout.strip()[:500]}",
            "command": command,
            "stdout": result.stdout[-2000:],
            "stderr": result.stderr[-2000:],
        }
    return {"ok": True, "parsed": parsed, "command": command, "stdout": result.stdout[-2000:], "stderr": result.stderr[-2000:]}

def run_zebrac(
    case: Case,
    tools: list[Tool],
    measurement: Measurement,
    raw_path: Path,
    env: dict[str, str],
    args: argparse.Namespace,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    commands = [shlex.join(tool.command_for(case, measurement.repeats)) for tool in tools]
    command = [
        args.zebrac,
        "--duration",
        str(measurement.duration_ms),
        "--min-samples",
        str(measurement.min_samples),
        "--max-samples",
        str(measurement.max_samples),
        "--warmup",
        str(measurement.warmup),
        # A failing tool keeps its samples marked as failed instead of
        # stopping the batch; the failure then rejects only that tool's row.
        "--allow-failures",
        "--json",
        str(raw_path),
        "--",
        *commands,
    ]
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        result = run_command(command, cwd=ROOT, env=env, timeout=args.timeout, check=False)
    except HarnessError as error:
        return None, {"error": str(error), "command": command}
    if result.returncode != 0:
        return None, {
            "error": f"zebrac exit {result.returncode}: {(result.stderr or result.stdout).strip()[-4000:]}",
            "command": command,
            "stdout": result.stdout[-4000:],
            "stderr": result.stderr[-4000:],
        }
    raw = read_json(raw_path)
    if not isinstance(raw, dict) or not isinstance(raw.get("results"), list):
        return None, {
            "error": "zebrac did not write parseable JSON",
            "command": command,
            "stdout": result.stdout[-4000:],
            "stderr": result.stderr[-4000:],
        }
    if len(raw["results"]) != len(tools):
        return None, {
            "error": f"zebrac returned {len(raw['results'])} results for {len(tools)} tools",
            "command": command,
        }
    # Pair each result with its tool by the command string and check the argv
    # zebrac ran, so a reordered or foreign result is never credited to a tool.
    by_command = {
        result_entry.get("command"): result_entry
        for result_entry in raw["results"]
        if isinstance(result_entry, dict)
    }
    if len(by_command) != len(tools):
        return None, {"error": "zebrac returned duplicate or unexpected results", "command": command}
    ordered = []
    for tool, command_text in zip(tools, commands, strict=True):
        entry = by_command.get(command_text)
        expected_argv = tool.command_for(case, measurement.repeats)
        if entry is None:
            return None, {"error": f"zebrac returned no result for {tool.id}", "command": command}
        if entry.get("argv") != expected_argv:
            return None, {
                "error": f"zebrac ran argv {entry.get('argv')!r} for {tool.id}; expected {expected_argv!r}",
                "command": command,
            }
        ordered.append(entry)
    raw["results"] = ordered
    return raw, None

def measurement_from_args(args: argparse.Namespace, env: dict[str, str]) -> Measurement:
    timer_version = ""
    if not args.check_only:
        timer_version = command_first_line([args.zebrac, "--version"])
        if not timer_version:
            if getattr(args, "dry_run", False):
                timer_version = "unavailable"
            else:
                raise HarnessError(
                    f"cannot get zebrac version from {args.zebrac}; install zebrac or use --check-only"
                )
    return Measurement(
        repeats=args.repeats,
        warmup=args.warmup,
        min_samples=args.min_samples,
        max_samples=args.max_samples,
        duration_ms=args.duration,
        timer="zebrac" if not args.check_only else "none",
        timer_version=timer_version,
        env=dict(sorted(env.items())),
    )

def result_identity(
    tool: Tool,
    case: Case,
    measurement: Measurement,
    host: HostInfo,
    env: dict[str, str],
    args: argparse.Namespace,
) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "checker_version": CHECKER_VERSION,
        "case": case.identity(),
        "tool": tool.identity(),
        "measurement": measurement.identity(),
        "host": None if args.ignore_host else host.identity(),
        "bench_env": {key: env[key] for key in ("LC_ALL", "OMP_NUM_THREADS") if key in env},
    }

def find_previous_report(
    report_dir: Path,
    host: HostInfo,
    measurement: Measurement,
    case_ids: set[str],
) -> dict[str, Any] | None:
    for entry in reversed(read_history(report_dir)):
        if entry.get("host_fingerprint") != crc32_of(host.identity()):
            continue
        if entry.get("measurement_fingerprint") != crc32_of(measurement.identity()):
            continue
        report_json = entry.get("report_json")
        if not report_json:
            continue
        path = Path(report_json)
        if not path.is_absolute():
            path = report_dir / path
        data = read_json(path)
        if not isinstance(data, dict):
            continue
        previous_cases = {case.get("id") for case in data.get("cases", [])}
        if not case_ids.issubset(previous_cases):
            continue
        return data
    return None

def log(args: argparse.Namespace, message: str) -> None:
    if not getattr(args, "quiet", False):
        print(message, flush=True)

def acceptance_error(case: Case, parsed: dict[str, int]) -> str | None:
    if case.expected is None:
        return "independent reference unavailable; refusing to time unchecked output"
    expected = case.expected
    if parsed["rows"] != expected["rows"] or parsed["nulls"] != expected["nulls"] or parsed["acc"] != expected["acc"]:
        return (
            f"reference mismatch: got {parsed}, expected "
            f"rows={expected['rows']} nulls={expected['nulls']} acc={expected['acc']}"
        )
    return None


def cached_result_error(case: Case, cached: dict[str, Any]) -> str | None:
    """Check a cached timing row against the reference of this run before reuse."""
    parsed = cached.get("parsed")
    if not isinstance(parsed, dict):
        return "cached result has no checked output"
    error = acceptance_error(case, parsed)
    return None if error is None else f"cached result: {error}"
