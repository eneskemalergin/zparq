"""Main benchmark run orchestration.

A run goes through four steps, each one a function below: look up cached
rows, check the tools' output against the reference, time the checked rows
in one zebrac batch per case, and write the report.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import traceback
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from .cache import Cache
from .cases import check_identity, discover_cases, load_expected_batch, runtime_versions
from .catalog import assign_eligibility, make_tools, select_tools
from .environment import bench_env, build_env, host_info
from .model import Case, HarnessError, HostInfo, Measurement, Tool
from .process import timing_lock
from .report import fmt_seconds, write_report
from .runner import (
    acceptance_error,
    cached_result_error,
    compact_metrics,
    find_previous_report,
    log,
    measurement_from_args,
    prepare_tools,
    result_identity,
    run_tool_once,
    run_zebrac,
)
from .storage import crc32_of, run_id_now, safe_name, utc_now
from .versions import pinned_version_warnings

UNUSABLE_STATES = frozenset({"failed", "unavailable", "stale"})


@dataclass
class Pending:
    """A tool's row for one case, waiting for its check or its timing."""

    tool: Tool
    identity: dict[str, Any]
    identity_crc: str
    parsed: dict[str, int] | None = None
    check_state: str = "none"


def load1() -> float:
    try:
        return os.getloadavg()[0]
    except OSError:
        return 0.0


class Session:
    """One run's settings, cache, and the rows it has produced so far."""

    def __init__(
        self,
        args: argparse.Namespace,
        host: HostInfo,
        env: dict[str, str],
        measurement: Measurement,
        tools: list[Tool],
        cache: Cache,
    ) -> None:
        self.args = args
        self.host = host
        self.env = env
        self.measurement = measurement
        self.tools = tools
        self.cache = cache
        self.results: list[dict[str, Any]] = []
        self.builds: list[dict[str, Any]] = []
        self.warnings: list[str] = []

    def identity(self, case: Case, tool: Tool) -> dict[str, Any]:
        return result_identity(tool, case, self.measurement, self.host, self.env, self.args)

    def reuse_allowed(self, case_id: str, tool_id: str) -> bool:
        return (
            not self.args.no_cache
            and not self.args.force
            and tool_id not in self.args.force_tool
            and case_id not in self.args.force_case
        )

    def fail(self, case: Case, tool: Tool, identity_crc: str, error: str, state: str = "fresh") -> None:
        self.results.append(
            {
                "case": case.id,
                "tool": tool.id,
                "status": "failed",
                "state": state,
                "output": tool.output,
                "identity_crc": identity_crc,
                "error": error,
            }
        )

    def record_builds(self) -> None:
        for tool in self.tools:
            self.builds.append(
                {
                    "tool": tool.id,
                    "status": tool.build_status,
                    "seconds": tool.build_seconds,
                    "error": tool.build_error,
                }
            )
            if tool.build_status in UNUSABLE_STATES:
                self.warnings.append(f"{tool.id}: {tool.build_status}: {tool.build_error or 'unavailable'}")

    def cached_result(self, case: Case, tool: Tool, identity: dict[str, Any]) -> dict[str, Any] | None:
        """A cached timing row that has enough samples, or None."""
        if self.args.check_only or not self.reuse_allowed(case.id, tool.id):
            return None
        cached = self.cache.read_result(case.id, tool.id, identity)
        if cached is None:
            return None
        metrics = cached.get("metrics") or compact_metrics(cached.get("raw") or {})
        failed_samples = int(metrics.get("failed_sample_count", 0) or 0)
        sample_count = int(metrics.get("sample_count", 0) or 0)
        if failed_samples or sample_count < self.measurement.min_samples:
            return None
        return cached


def new_report_dir(report_root: Path) -> Path:
    report_dir = report_root / run_id_now()
    suffix = 1
    while report_dir.exists():
        report_dir = report_root / f"{run_id_now()}-{suffix:02d}"
        suffix += 1
    return report_dir


def plan_run(
    args: argparse.Namespace,
    host: HostInfo,
    tools: list[Tool],
    cache: Cache,
    env: dict[str, str],
    build_environment: dict[str, str],
    measurement: Measurement,
) -> int:
    args.discovery_warnings = []
    cases = discover_cases(args)
    prepare_tools(tools, args, cache, env, build_environment, dry_run=True)
    assign_eligibility(cases, tools)
    load_expected_batch(
        [case for case in cases if case.eligible],
        args,
        cache,
        [],
        use_cache=not args.no_cache,
        write_cache=not args.no_cache,
    )
    result_hits = 0
    check_hits = 0
    would_check = 0
    timed_only = 0
    build_tools: set[str] = set()
    blocked_tools: set[str] = set()
    print("Tool build plan:")
    for tool in tools:
        print(f"  {tool.id:<18} {tool.build_status:<14} {tool.version or '-'}")
    print("Case plan:")
    for case in cases:
        for tool in tools:
            if tool.id not in case.eligible:
                continue
            if tool.build_status in {"would-build", "would-rebuild"}:
                build_tools.add(tool.id)
                continue
            if tool.build_status in UNUSABLE_STATES:
                blocked_tools.add(tool.id)
                continue
            identity = result_identity(tool, case, measurement, host, env, args)
            cached = None
            if not args.check_only and not args.no_cache:
                cached = cache.read_result(case.id, tool.id, identity)
            if tool.baseline:
                if cached is not None:
                    result_hits += 1
                else:
                    timed_only += 1
            elif cached is not None and cached_result_error(case, cached) is None:
                result_hits += 1
            elif not args.no_cache and cache.read_check(
                case.id, tool.id, check_identity(case, tool, host, measurement.repeats)
            ):
                check_hits += 1
            else:
                would_check += 1
        print(
            f"  {case.id:<46} tier={case.tier:<8} eligible={len(case.eligible):<3} "
            f"excluded={len(case.excluded):<3}"
        )
    print(
        f"Summary: {len(cases)} case(s); {result_hits} result cache hit(s), "
        f"{check_hits} check cache hit(s), {would_check} check(s) needed, "
        f"{timed_only} baseline timing(s) without a check, "
        f"{len(build_tools)} tool build(s) needed, {len(blocked_tools)} blocked tool(s)."
    )
    return 0


def build_only(args: argparse.Namespace, tools: list[Tool], cache: Cache, env: dict[str, str]) -> int:
    runtime_versions(args)
    with cache.lock():
        prepare_tools(tools, args, cache, env, build_env())
    for tool in tools:
        detail = tool.build_error or tool.notes
        print(f"{tool.id}: {tool.build_status}" + (f" ({detail})" if detail else ""))
    failed = [tool for tool in tools if tool.build_status in {"failed", "unavailable", "stale"}]
    return 1 if failed else 0


def lookup_results(session: Session, cases: list[Case]) -> dict[str, list[Pending]]:
    """Rows reused from the result cache, failed builds, and the rows still to produce."""
    missing: dict[str, list[Pending]] = {}
    for case in cases:
        for tool in session.tools:
            if tool.id not in case.eligible:
                continue
            identity = session.identity(case, tool)
            identity_crc = crc32_of(identity)
            cached = session.cached_result(case, tool, identity)
            if cached is not None:
                metrics = cached.get("metrics") or compact_metrics(cached.get("raw") or {})
                # A baseline has no output to check, so its cached row is reused as it is.
                error_message = None if tool.baseline else cached_result_error(case, cached)
                if error_message:
                    session.fail(case, tool, identity_crc, error_message, state="cached")
                    continue
                session.results.append(
                    {
                        "case": case.id,
                        "tool": tool.id,
                        "status": "ok",
                        "state": "cached",
                        "output": tool.output,
                        "identity_crc": identity_crc,
                        "created_at": cached.get("created_at"),
                        "check_state": "result-cache",
                        "parsed": cached.get("parsed"),
                        "metrics": metrics,
                        "rss_mean": (metrics.get("peak_rss") or {}).get("mean"),
                        "sample_count": metrics.get("sample_count"),
                    }
                )
                continue
            if tool.build_status in UNUSABLE_STATES:
                session.fail(
                    case,
                    tool,
                    identity_crc,
                    f"{tool.build_status}: {tool.build_error or 'unavailable'}",
                    state="unavailable",
                )
                continue
            missing.setdefault(case.id, []).append(Pending(tool, identity, identity_crc))
    return missing


def check_missing(session: Session, cases: list[Case], missing: dict[str, list[Pending]]) -> dict[str, list[Pending]]:
    """Check each row against the reference before it can be timed.

    A check is cached apart from timing, because correctness depends on the
    case, tool, host, and repeat count, not on the sample settings. The check
    runs the timed command with the same repeat count. Baselines have no
    output to check.
    """
    to_time: dict[str, list[Pending]] = {}
    args = session.args
    for case in cases:
        for pending in missing.get(case.id, []):
            tool = pending.tool
            if tool.baseline:
                to_time.setdefault(case.id, []).append(pending)
                continue
            current = check_identity(case, tool, session.host, session.measurement.repeats)
            cached_check = session.cache.read_check(case.id, tool.id, current) if session.reuse_allowed(case.id, tool.id) else None
            if cached_check is not None and isinstance(cached_check.get("parsed"), dict):
                parsed = cached_check["parsed"]
                check_state = "cached"
                error_message = acceptance_error(case, parsed)
                if error_message:
                    session.fail(case, tool, pending.identity_crc, "cached check: " + error_message)
                    continue
                log(args, f"[check] {case.id} / {tool.id} (cached)")
            else:
                log(args, f"[check] {case.id} / {tool.id}")
                checked = run_tool_once(tool, case, session.measurement.repeats, session.env, args.check_timeout)
                if not checked["ok"]:
                    session.fail(case, tool, pending.identity_crc, checked["error"])
                    continue
                parsed = checked["parsed"]
                error_message = acceptance_error(case, parsed)
                if error_message:
                    session.fail(case, tool, pending.identity_crc, error_message)
                    continue
                if not args.no_cache:
                    session.cache.write_check(case.id, tool.id, current, parsed)
                check_state = "fresh"
            to_time.setdefault(case.id, []).append(
                replace(pending, parsed=parsed, check_state=check_state)
            )
    return to_time


def check_only_results(session: Session, cases: list[Case], to_time: dict[str, list[Pending]]) -> None:
    for case in cases:
        for pending in to_time.get(case.id, []):
            if pending.tool.baseline:
                continue
            session.results.append(
                {
                    "case": case.id,
                    "tool": pending.tool.id,
                    "status": "ok",
                    "state": "check",
                    "check_state": pending.check_state,
                    "output": pending.tool.output,
                    "identity_crc": pending.identity_crc,
                    "parsed": pending.parsed,
                    "raw": None,
                    "rss_mean": None,
                    "sample_count": 0,
                }
            )


def time_batches(session: Session, cases: list[Case], to_time: dict[str, list[Pending]], report_dir: Path) -> None:
    """Time one zebrac batch per case, holding every row of that case that needs timing.

    Each batch holds the machine-wide timing lock, so it never overlaps another
    timed run on the machine; a lock that stays busy fails the run. The batch's
    load is read before and after it, so a report can show whether the machine
    changed during the batch.
    """
    args = session.args
    measurement = session.measurement
    for case in cases:
        items = to_time.get(case.id, [])
        if not items:
            continue
        log(args, f"[time] {case.id} / {', '.join(item.tool.id for item in items)}")
        raw_path = report_dir / "raw" / f"{safe_name(case.id)}.json"
        # The wait for the lock is outside the batch's timeout and its load readings.
        with timing_lock(args.timing_lock):
            load_before = load1()
            raw, zebrac_error = run_zebrac(
                case,
                [item.tool for item in items],
                measurement,
                raw_path,
                session.env,
                args,
            )
            load_after = load1()
        if raw is None:
            for item in items:
                session.fail(
                    case,
                    item.tool,
                    item.identity_crc,
                    zebrac_error.get("error") if zebrac_error else "zebrac failed",
                )
            continue
        for item, raw_result in zip(items, raw["results"], strict=True):
            tool = item.tool
            failed_samples = int(raw_result.get("failed_sample_count", 0) or 0)
            sample_count = int(raw_result.get("sample_count", 0) or 0)
            if failed_samples or sample_count < measurement.min_samples:
                session.fail(
                    case,
                    tool,
                    item.identity_crc,
                    (
                        f"unreliable timing: {sample_count} samples, "
                        f"{failed_samples} failed, minimum {measurement.min_samples}"
                    ),
                )
                continue
            metrics = compact_metrics(raw_result)
            entry = {
                "status": "ok",
                "state": "fresh",
                "output": tool.output,
                "identity_crc": item.identity_crc,
                "created_at": utc_now(),
                "check_state": item.check_state,
                "parsed": item.parsed,
                "metrics": metrics,
                "raw_file": str(raw_path.relative_to(report_dir)),
                "rss_mean": (metrics.get("peak_rss") or {}).get("mean"),
                "sample_count": metrics.get("sample_count"),
                "load1_before": load_before,
                "load1_after": load_after,
            }
            if not args.no_cache:
                session.cache.write_result(case.id, tool.id, item.identity, entry)
            session.results.append({"case": case.id, "tool": tool.id, **entry})


def summarize(results: list[dict[str, Any]], require_all: bool) -> tuple[str, str | None]:
    """The run's status and error. A case with no eligible tool is a capability gap, not a tool failure."""
    if not results:
        return "failed", "no eligible tool produced a result"
    failed = any(result["status"] == "failed" for result in results)
    if require_all and failed:
        return "failed", None
    return ("partial" if failed else "ok"), None


def cmd_run(args: argparse.Namespace) -> int:
    started = utc_now()
    start_clock = time.monotonic()
    host = host_info()
    env = bench_env()
    if args.max_load is not None and host.load1 > args.max_load:
        raise HarnessError(
            f"load1 {host.load1:.2f} exceeds --max-load {args.max_load:.2f}; refusing to benchmark"
        )
    measurement = measurement_from_args(args, env)
    tools = select_tools(make_tools(args), args)
    cache = Cache(args.cache_dir)
    build_environment = build_env()
    if getattr(args, "dry_run", False):
        with cache.lock():
            return plan_run(args, host, tools, cache, env, build_environment, measurement)
    if getattr(args, "build_only", False):
        return build_only(args, tools, cache, env)

    # Selection errors (unknown case, unreadable data) raise here, before any
    # report directory exists, so a usage error leaves no failed run behind.
    args.discovery_warnings = []
    cases = discover_cases(args)
    warnings = pinned_version_warnings(args.python_versions, host, args.python)
    warnings.extend(args.discovery_warnings)
    session = Session(args, host, env, measurement, tools, cache)

    error: str | None = None
    # Set to "ok" only once the results are summarized; an interrupt before that leaves this.
    status = "interrupted"
    previous: dict[str, Any] | None = None
    with cache.lock():
        report_dir = new_report_dir(args.report_dir)
        report_dir.mkdir(parents=True, exist_ok=True)
        try:
            prepare_tools(tools, args, cache, env, build_environment)
            session.record_builds()
            previous = find_previous_report(args.report_dir, host, measurement, {case.id for case in cases})
            # The reference loads before any cache lookup, because every reused
            # row is checked against it. One reference per eligible case, even
            # when every tool result comes from the cache, so the report always
            # shows the expected values.
            assign_eligibility(cases, tools)
            load_expected_batch(
                [case for case in cases if case.eligible],
                args,
                cache,
                warnings,
                use_cache=not args.no_cache,
                write_cache=not args.no_cache,
            )
            missing = lookup_results(session, cases)
            to_time = check_missing(session, cases, missing)
            if args.check_only:
                check_only_results(session, cases, to_time)
            else:
                time_batches(session, cases, to_time, report_dir)
            status, error = summarize(session.results, args.require_all)
        except Exception as caught:  # noqa: BLE001 - report partial results at the orchestration boundary
            error = f"{type(caught).__name__}: {caught}"
            status = "failed"
            session.warnings.append(error)
            if args.verbose:
                traceback.print_exc()
        finally:
            warnings.extend(session.warnings)
            finished = utc_now()
            duration = time.monotonic() - start_clock
            report_path = write_report(
                report_dir,
                started=started,
                finished=finished,
                host=host,
                measurement=measurement,
                tools=tools,
                cases=cases,
                results=session.results,
                builds=session.builds,
                previous=previous,
                warnings=warnings,
                cache_inventory=cache.inventory(),
                args=args,
                status=status,
                error=error,
            )
            log(args, f"[report] {report_path}  ({fmt_seconds(duration)})")
            if error:
                print(f"[error] {error}", file=sys.stderr)
    return 0 if status == "ok" else 1
