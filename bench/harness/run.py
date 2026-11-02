"""Main benchmark run orchestration."""

from __future__ import annotations

import argparse
import sys
import time
import traceback
from typing import Any

from .cache import Cache
from .cases import check_identity, discover_cases, load_expected_batch
from .catalog import assign_eligibility, make_tools, select_tools
from .environment import bench_env, build_env, host_info, python_versions
from .model import HarnessError, Tool
from .report import fmt_seconds, write_report
from .runner import (
    acceptance_error,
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


def plan_run(
    args: argparse.Namespace,
    host,
    tools,
    cache: Cache,
    env: dict[str, str],
    build_environment: dict[str, str],
    measurement,
    warnings: list[str],
) -> int:
    prepare_tools(tools, args, cache, env, build_environment, dry_run=True)
    args.discovery_warnings = []
    cases = discover_cases(args)
    warnings.extend(args.discovery_warnings)
    assign_eligibility(cases, tools)
    load_expected_batch(
        [case for case in cases if case.eligible],
        args,
        cache,
        warnings,
        use_cache=not args.no_cache,
        write_cache=False,
    )
    result_hits = 0
    check_hits = 0
    would_check = 0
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
            if tool.build_status in {"failed", "unavailable", "stale"}:
                blocked_tools.add(tool.id)
                continue
            identity = result_identity(tool, case, measurement, host, env, args)
            if not args.check_only and not args.no_cache and cache.read_result(case.id, tool.id, identity):
                result_hits += 1
            elif not args.no_cache and cache.read_check(case.id, tool.id, check_identity(case, tool, host)):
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
        f"{len(build_tools)} tool build(s) needed, {len(blocked_tools)} blocked tool(s)."
    )
    return 0

def cmd_run(args: argparse.Namespace) -> int:
    started = utc_now()
    start_clock = time.monotonic()
    host = host_info()
    env = bench_env(args)
    versions = python_versions(args.python, env)
    warnings = pinned_version_warnings(versions, host, args.python)
    if args.max_load is not None and host.load1 > args.max_load:
        raise HarnessError(
            f"load1 {host.load1:.2f} exceeds --max-load {args.max_load:.2f}; refusing to benchmark"
        )
    args.python_versions = versions
    build_environment = build_env(args)
    measurement = measurement_from_args(args, env)
    tools = select_tools(make_tools(args), args)
    cache = Cache(args.cache_dir)
    if getattr(args, "dry_run", False):
        with cache.lock(not args.no_lock):
            return plan_run(args, host, tools, cache, env, build_environment, measurement, warnings)
    report_dir = args.report_dir / run_id_now()
    suffix = 1
    while report_dir.exists():
        report_dir = args.report_dir / f"{run_id_now()}-{suffix:02d}"
        suffix += 1
    report_dir.mkdir(parents=True, exist_ok=True)
    results: list[dict[str, Any]] = []
    builds: list[dict[str, Any]] = []
    error: str | None = None
    status = "ok"
    previous: dict[str, Any] | None = None

    try:
        with cache.lock(not args.no_lock):
            prepare_tools(tools, args, cache, env, build_environment)
            for tool in tools:
                builds.append(
                    {
                        "tool": tool.id,
                        "status": tool.build_status,
                        "seconds": tool.build_seconds,
                        "error": tool.build_error,
                    }
                )
                if tool.build_status in {"failed", "unavailable", "stale"}:
                    warnings.append(f"{tool.id}: {tool.build_status}: {tool.build_error or 'unavailable'}")
            args.discovery_warnings = []
            cases = discover_cases(args)
            warnings.extend(args.discovery_warnings)
            if args.case:
                requested_cases = set(args.case)
                cases = [case for case in cases if case.id in requested_cases]
                if not cases:
                    raise HarnessError("no cases matched --case")
            previous = find_previous_report(
                args.report_dir,
                host,
                measurement,
                {case.id for case in cases},
            )

            force_tools = set(args.force_tool)
            force_cases = set(args.force_case)

            missing: dict[str, list[tuple[Tool, dict[str, Any], str]]] = {}
            # Eligibility and cache lookup. A valid cached result is used even
            # when an unrelated rebuild failed, because the identity includes
            # the exact source and binary that produced the result.
            assign_eligibility(cases, tools)
            for case in cases:
                for tool in tools:
                    if tool.id not in case.eligible:
                        continue
                    identity = result_identity(tool, case, measurement, host, env, args)
                    identity_crc = crc32_of(identity)
                    cached = None
                    if not args.no_cache and not args.force and tool.id not in force_tools and case.id not in force_cases:
                        cached = cache.read_result(case.id, tool.id, identity)
                    if cached is not None:
                        metrics = cached.get("metrics") or compact_metrics(cached.get("raw") or {})
                        failed_samples = int(metrics.get("failed_sample_count", 0) or 0)
                        sample_count = int(metrics.get("sample_count", 0) or 0)
                        if failed_samples or sample_count < measurement.min_samples:
                            cached = None
                    if cached is not None:
                        metrics = cached.get("metrics") or compact_metrics(cached.get("raw") or {})
                        results.append(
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
                    if tool.build_status in {"failed", "unavailable", "stale"}:
                        results.append(
                            {
                                "case": case.id,
                                "tool": tool.id,
                                "status": "failed",
                                "state": "unavailable",
                                "output": tool.output,
                                "error": f"{tool.build_status}: {tool.build_error or 'unavailable'}",
                                "identity_crc": identity_crc,
                            }
                        )
                        continue
                    missing.setdefault(case.id, []).append((tool, identity, identity_crc))

            # One reference reduction per eligible case, even when every tool
            # result comes from the cache, so the report always shows the
            # expected values and the correctness basis. Cases that share a
            # file are read once by the PyArrow helper.
            load_expected_batch(
                [case for case in cases if case.eligible],
                args,
                cache,
                warnings,
                use_cache=not args.no_cache,
                write_cache=not args.no_cache,
            )

            # Correctness before timing. A check result is cached separately
            # from timing because correctness depends on the case, tool, and
            # host, not on repeats or sample settings.
            to_time: dict[str, list[tuple[Tool, dict[str, Any], str, dict[str, int], str]]] = {}
            for case in cases:
                items = missing.get(case.id, [])
                if not items:
                    continue
                case_outputs: list[tuple[str, dict[str, int]]] = []
                for result in results:
                    if result["case"] == case.id and result["status"] == "ok" and result.get("parsed"):
                        case_outputs.append((result["tool"], result["parsed"]))

                for tool, identity, identity_crc in items:
                    current_check_identity = check_identity(case, tool, host)
                    cached_check = None
                    if not args.no_cache and not args.force and tool.id not in force_tools and case.id not in force_cases:
                        cached_check = cache.read_check(case.id, tool.id, current_check_identity)
                    if cached_check is not None and isinstance(cached_check.get("parsed"), dict):
                        parsed = cached_check["parsed"]
                        error_message = acceptance_error(case, case_outputs, parsed)
                        if error_message:
                            results.append(
                                {
                                    "case": case.id,
                                    "tool": tool.id,
                                    "status": "failed",
                                    "state": "fresh",
                                    "output": tool.output,
                                    "identity_crc": identity_crc,
                                    "error": "cached check: " + error_message,
                                }
                            )
                            continue
                        log(args, f"[check] {case.id} / {tool.id} (cached)")
                        case_outputs.append((tool.id, parsed))
                        to_time.setdefault(case.id, []).append(
                            (tool, identity, identity_crc, parsed, "cached")
                        )
                        continue

                    log(args, f"[check] {case.id} / {tool.id}")
                    checked = run_tool_once(tool, case, 1, env, args.check_timeout)
                    if not checked["ok"]:
                        results.append(
                            {
                                "case": case.id,
                                "tool": tool.id,
                                "status": "failed",
                                "state": "fresh",
                                "output": tool.output,
                                "identity_crc": identity_crc,
                                "error": checked["error"],
                            }
                        )
                        continue
                    parsed = checked["parsed"]
                    error_message = acceptance_error(case, case_outputs, parsed)
                    if error_message:
                        results.append(
                            {
                                "case": case.id,
                                "tool": tool.id,
                                "status": "failed",
                                "state": "fresh",
                                "output": tool.output,
                                "identity_crc": identity_crc,
                                "error": error_message,
                            }
                        )
                        continue
                    if not args.no_cache:
                        cache.write_check(case.id, tool.id, current_check_identity, parsed)
                    case_outputs.append((tool.id, parsed))
                    to_time.setdefault(case.id, []).append(
                        (tool, identity, identity_crc, parsed, "fresh")
                    )

            if args.check_only:
                for case in cases:
                    for tool, identity, identity_crc, parsed, check_state in to_time.get(case.id, []):
                        results.append(
                            {
                                "case": case.id,
                                "tool": tool.id,
                                "status": "ok",
                                "state": "check",
                                "check_state": check_state,
                                "output": tool.output,
                                "identity_crc": identity_crc,
                                "parsed": parsed,
                                "raw": None,
                                "rss_mean": None,
                                "sample_count": 0,
                            }
                        )
            else:
                for case in cases:
                    items = to_time.get(case.id, [])
                    if not items:
                        continue
                    log(args, f"[time] {case.id} / {', '.join(tool.id for tool, *_ in items)}")
                    raw_path = report_dir / "raw" / f"{safe_name(case.id)}.json"
                    raw, zebrac_error = run_zebrac(
                        case,
                        [tool for tool, *_ in items],
                        measurement,
                        raw_path,
                        env,
                        args,
                    )
                    if raw is None:
                        for tool, identity, identity_crc, parsed, check_state in items:
                            results.append(
                                {
                                    "case": case.id,
                                    "tool": tool.id,
                                    "status": "failed",
                                    "state": "fresh",
                                    "output": tool.output,
                                    "identity_crc": identity_crc,
                                    "error": zebrac_error.get("error") if zebrac_error else "zebrac failed",
                                }
                            )
                        continue
                    for (tool, identity, identity_crc, parsed, check_state), raw_result in zip(
                        items, raw["results"], strict=True
                    ):
                        failed_samples = int(raw_result.get("failed_sample_count", 0) or 0)
                        sample_count = int(raw_result.get("sample_count", 0) or 0)
                        if failed_samples or sample_count < measurement.min_samples:
                            results.append(
                                {
                                    "case": case.id,
                                    "tool": tool.id,
                                    "status": "failed",
                                    "state": "fresh",
                                    "output": tool.output,
                                    "identity_crc": identity_crc,
                                    "error": (
                                        f"unreliable timing: {sample_count} samples, "
                                        f"{failed_samples} failed, minimum {measurement.min_samples}"
                                    ),
                                }
                            )
                            continue
                        metrics = compact_metrics(raw_result)
                        entry = {
                            "status": "ok",
                            "state": "fresh",
                            "output": tool.output,
                            "identity_crc": identity_crc,
                            "created_at": utc_now(),
                            "check_state": check_state,
                            "parsed": parsed,
                            "metrics": metrics,
                            "raw_file": str(raw_path.relative_to(report_dir)),
                            "rss_mean": (metrics.get("peak_rss") or {}).get("mean"),
                            "sample_count": metrics.get("sample_count"),
                        }
                        if not args.no_cache:
                            cache.write_result(case.id, tool.id, identity, entry)
                        results.append({"case": case.id, "tool": tool.id, **entry})

            # A case with no eligible tool is a capability gap, not a tool
            # failure. It stays in the report with the exclusion reasons.
            if not results:
                status = "failed"
                error = "no eligible tool produced a result"
            elif any(result["status"] == "failed" for result in results):
                status = "partial"
            if args.require_all and any(result["status"] == "failed" for result in results):
                status = "failed"
    except Exception as caught:  # noqa: BLE001 - report partial results at the orchestration boundary
        error = f"{type(caught).__name__}: {caught}"
        status = "failed"
        warnings.append(error)
        if args.verbose:
            traceback.print_exc()
        cases = locals().get("cases", [])
        if not isinstance(cases, list):
            cases = []
    finally:
        finished = utc_now()
        duration = time.monotonic() - start_clock
        if not isinstance(locals().get("cases"), list):
            cases = []
        report_path = write_report(
            report_dir,
            started=started,
            finished=finished,
            host=host,
            measurement=measurement,
            tools=tools,
            cases=cases,
            results=results,
            builds=builds,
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
