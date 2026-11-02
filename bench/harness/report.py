"""Human and machine readable run reports."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from .constants import SCHEMA_VERSION
from .environment import vcs_info
from .model import Case, HostInfo, Measurement, Tool
from .storage import crc32_of, write_json


def fmt_ms(nanoseconds: float | None) -> str:
    if nanoseconds is None:
        return "-"
    return f"{float(nanoseconds) / 1e6:.1f}"

def fmt_mb(bytes_value: float | None) -> str:
    if bytes_value is None:
        return "-"
    return f"{float(bytes_value) / 1e6:.1f}"

def fmt_seconds(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    if seconds < 60:
        return f"{seconds:.1f}s"
    return f"{seconds / 60:.1f}m"

def md_cell(value: Any) -> str:
    return str(value).replace("|", "\\|").replace("\n", " ")

def md_table(headers: Sequence[str], rows: Sequence[Sequence[Any]]) -> str:
    lines = ["| " + " | ".join(md_cell(header) for header in headers) + " |"]
    lines.append("|" + "|".join("---" for _ in headers) + "|")
    for row in rows:
        lines.append("| " + " | ".join(md_cell(cell) for cell in row) + " |")
    return "\n".join(lines)

def result_map(results: list[dict[str, Any]]) -> dict[tuple[str, str], dict[str, Any]]:
    return {(result["case"], result["tool"]): result for result in results}

def previous_lookup(previous: dict[str, Any] | None) -> dict[tuple[str, str], dict[str, Any]]:
    if not previous:
        return {}
    return result_map(previous.get("results", []))

def result_mean_ns(result: dict[str, Any]) -> float | None:
    metrics = result.get("metrics") or {}
    wall = metrics.get("wall_time") or (result.get("raw") or {}).get("wall_time") or {}
    mean = wall.get("mean")
    return float(mean) if isinstance(mean, (int, float)) else None

def render_case_section(
    case: Case,
    tools_by_id: dict[str, Tool],
    results: list[dict[str, Any]],
    previous: dict[tuple[str, str], dict[str, Any]],
) -> list[str]:
    lines: list[str] = [f"### `{case.id}`", ""]
    lines.append(
        f"File: `{case.file}`  \n"
        f"Rows: {case.rows:,} in {case.row_groups} row group(s); "
        f"tier: `{case.tier}`; requested output: `{case.requested_output or 'any'}`; "
        f"physical type: `{case.physical_type}`; "
        f"codecs: {', '.join(case.required_codecs) or 'none'}; "
        f"encodings: {', '.join(case.required_encodings) or 'none'}"
    )
    if case.expected:
        expected = case.expected
        lines.append(
            f"Reference: `rows={expected['rows']} nulls={expected['nulls']} acc={expected['acc']}` "
            f"({expected.get('method', 'pyarrow')})"
        )
    else:
        lines.append("Reference: unavailable; results are checked against other tools when possible.")

    case_results = [result for result in results if result["case"] == case.id]
    ok_results = [result for result in case_results if result["status"] == "ok" and result_mean_ns(result) is not None]
    group_fastest: dict[str, float] = {}
    for result in ok_results:
        output = result.get("output", "unknown")
        mean = result_mean_ns(result)
        if mean is not None:
            group_fastest[output] = min(group_fastest.get(output, float("inf")), mean)
    if case_results:
        rows: list[list[Any]] = []
        for result in sorted(
            case_results,
            key=lambda item: (
                item.get("output", ""),
                result_mean_ns(item) if result_mean_ns(item) is not None else float("inf"),
                item["tool"],
            ),
        ):
            tool = tools_by_id.get(result["tool"])
            mean = result_mean_ns(result)
            output = result.get("output", tool.output if tool else "unknown")
            if mean is None or not group_fastest.get(output):
                vs_group = "-"
            else:
                pct = (mean - group_fastest[output]) / group_fastest[output] * 100
                vs_group = "0%" if abs(pct) < 0.05 else f"{pct:+.0f}%"
            prior = previous.get((case.id, result["tool"]))
            prior_mean = result_mean_ns(prior) if prior else None
            if prior is None:
                delta = "-"
            elif prior.get("identity_crc") != result.get("identity_crc"):
                delta = "new"
            elif prior_mean:
                pct = (mean - prior_mean) / prior_mean * 100 if mean is not None else 0
                delta = f"{pct:+.1f}%"
            else:
                delta = "-"
            state = result.get("state", "?")
            if state == "cached" and result.get("created_at"):
                state = f"cached {result['created_at'][:10]}"
            rows.append(
                [
                    tool.label if tool else result["tool"],
                    tool.family if tool else "-",
                    output,
                    fmt_ms(mean),
                    fmt_mb(result.get("rss_mean")),
                    result.get("sample_count") or "-",
                    vs_group,
                    fmt_ms(prior_mean) if prior_mean is not None else "-",
                    delta,
                    state,
                ]
            )
        lines.append(
            md_table(
                ["Tool", "Family", "Output", "ms", "RSS MB", "n", "vs group", "prev ms", "delta", "state"],
                rows,
            )
        )
        if group_fastest:
            group_bits = ", ".join(
                f"{output} {fmt_ms(value)} ms" for output, value in sorted(group_fastest.items())
            )
            lines.append(f"Fastest per output group: {group_bits}.")
    else:
        lines.append("No eligible tool produced a result.")

    if case.excluded:
        lines.append("")
        lines.append("Excluded:")
        for entry in case.excluded:
            lines.append(f"- `{entry['tool']}`: {'; '.join(entry['reasons'])}")
    lines.append("")
    return lines

def write_report(
    report_dir: Path,
    *,
    started: str,
    finished: str,
    host: HostInfo,
    measurement: Measurement,
    tools: list[Tool],
    cases: list[Case],
    results: list[dict[str, Any]],
    builds: list[dict[str, Any]],
    previous: dict[str, Any] | None,
    warnings: list[str],
    cache_inventory: dict[str, Any],
    args: argparse.Namespace,
    status: str,
    error: str | None = None,
) -> Path:
    report_dir.mkdir(parents=True, exist_ok=True)
    tools_by_id = {tool.id: tool for tool in tools}
    previous_results = previous_lookup(previous)
    result_counts = {
        "ok": sum(1 for result in results if result["status"] == "ok"),
        "cached": sum(1 for result in results if result.get("state") == "cached"),
        "fresh": sum(1 for result in results if result.get("state") == "fresh"),
        "checked": sum(1 for result in results if result.get("state") == "check"),
        "check_cached": sum(1 for result in results if result.get("check_state") == "cached"),
        "check_fresh": sum(1 for result in results if result.get("check_state") == "fresh"),
        "failed": sum(1 for result in results if result["status"] == "failed"),
    }
    payload = {
        "schema_version": SCHEMA_VERSION,
        "run": {
            "id": report_dir.name,
            "started": started,
            "finished": finished,
            "status": status,
            "error": error,
            "report_dir": str(report_dir),
        },
        "host": host.as_dict(),
        "vcs": vcs_info(),
        "measurement": measurement.identity(),
        "tools": {
            tool.id: {
                **tool.identity(),
                "label": tool.label,
                "build_status": tool.build_status,
                "build_error": tool.build_error,
                "build_seconds": tool.build_seconds,
                "notes": tool.notes,
            }
            for tool in tools
        },
        "cases": [
            {
                **case.identity(),
                "tier": case.tier,
                "eligible": case.eligible,
                "excluded": case.excluded,
                "expected": case.expected,
            }
            for case in cases
        ],
        "results": results,
        "builds": builds,
        "warnings": warnings,
        "cache": cache_inventory,
        "arguments": {
            "data_dir": str(args.data_dir),
            "manifest": [str(path) for path in args.manifest],
            "tier": list(args.tier),
            "repeats": args.repeats,
            "warmup": args.warmup,
            "min_samples": args.min_samples,
            "max_samples": args.max_samples,
            "duration": args.duration,
            "check_only": args.check_only,
        },
        "summary": result_counts,
    }
    write_json(report_dir / "report.json", payload)
    write_json(report_dir / "environment.json", {
        "host": host.as_dict(),
        "vcs": payload["vcs"],
        "measurement": measurement.identity(),
        "tools": payload["tools"],
        "warnings": warnings,
    })
    write_json(report_dir / "cases.json", payload["cases"])

    lines: list[str] = [
        "# Parquet reader benchmark report",
        "",
        f"Run: `{report_dir.name}`  ",
        f"Started: {started}  ",
        f"Finished: {finished}  ",
        f"Status: **{status}**  ",
        f"Host: {host.hostname}, {host.cpu_model}, {host.cpu_count} CPUs, {host.memory_bytes / 1e9:.1f} GB  ",
        f"Kernel: {host.kernel}  ",
        f"Governor: {host.governor or 'unknown'}  ",
        f"Load: {host.load1:.2f} / {host.load5:.2f} / {host.load15:.2f}  ",
        (
            f"Measurement: repeats={measurement.repeats}, warmup={measurement.warmup}, "
            f"samples={measurement.min_samples}-{measurement.max_samples}, "
            f"duration={measurement.duration_ms} ms, "
            f"timer={measurement.timer} {measurement.timer_version}  "
        ),
        f"Data: `{args.data_dir}`  ",
        f"Cache: `{cache_inventory['path']}` ({cache_inventory['files']} files, {fmt_mb(cache_inventory['bytes'])} MB)  ",
        "",
        "## Summary",
        "",
        f"- Cases: {len(cases)}; selected tools: {len(tools)}",
        (
            f"- Results: {result_counts['ok']} ok ({result_counts['cached']} cached, "
            f"{result_counts['fresh']} fresh, {result_counts['checked']} checked), "
            f"{result_counts['failed']} failed"
        ),
        (
            f"- Checks: {result_counts['check_cached']} reused, "
            f"{result_counts['check_fresh']} fresh"
        ),
        (
            f"- Builds: {sum(1 for tool in tools if tool.build_status == 'built')} built, "
            f"{sum(1 for tool in tools if tool.build_status == 'cached')} reused, "
            f"{sum(1 for tool in tools if tool.build_status == 'ready')} ready, "
            f"{sum(1 for tool in tools if tool.build_status in {'failed', 'unavailable', 'stale'})} unavailable"
        ),
        f"- Warnings: {len(warnings)}",
    ]
    if error:
        lines.append(f"- Error: {error}")
    lines.extend(["", "## Environment", ""])
    lines.append(
        md_table(
            ["Item", "Value"],
            [
                ["Host", host.hostname],
                ["Platform", host.platform],
                ["Kernel", host.kernel],
                ["CPU", host.cpu_model],
                ["CPU count", host.cpu_count],
                ["Memory", f"{host.memory_bytes / 1e9:.1f} GB"],
                ["Governor", host.governor or "unknown"],
                ["Load 1/5/15", f"{host.load1:.2f} / {host.load5:.2f} / {host.load15:.2f}"],
                ["VCS", payload["vcs"].get("commit") or payload["vcs"].get("reason", "unknown")],
                ["Data", str(args.data_dir)],
                ["Timer", f"{measurement.timer} {measurement.timer_version}"],
            ],
        )
    )
    lines.extend(["", "## Tools", ""])
    lines.append(
        md_table(
            ["Tool", "Family", "Output", "Version", "Build", "Capabilities", "Notes"],
            [
                [
                    tool.label,
                    tool.family,
                    tool.output,
                    tool.version or "-",
                    tool.build_status,
                    f"{len(tool.capabilities.codecs)} codecs, {len(tool.capabilities.encodings)} encodings",
                    tool.notes,
                ]
                for tool in tools
            ],
        )
    )
    lines.extend(["", "## Cases", ""])
    lines.append(
        md_table(
            ["Case", "Tier", "Rows", "File MB", "Physical", "Req output", "Codecs", "Encodings", "Eligible tools"],
            [
                [
                    case.id,
                    case.tier,
                    f"{case.rows:,}",
                    f"{case.file_stamp.size / 1e6:.1f}",
                    case.physical_type,
                    case.requested_output or "-",
                    ", ".join(case.required_codecs) or "-",
                    ", ".join(case.required_encodings) or "-",
                    ", ".join(case.eligible) or "none",
                ]
                for case in cases
            ],
        )
    )
    lines.extend(["", "## Results", ""])
    for case in cases:
        lines.extend(render_case_section(case, tools_by_id, results, previous_results))

    failures = [result for result in results if result["status"] == "failed"]
    if failures:
        lines.extend(["## Failures", ""])
        for result in failures:
            lines.append(
                f"- `{result['case']}` / `{result['tool']}`: {result.get('error', 'unknown failure')}"
            )
        lines.append("")

    if builds:
        lines.extend(["## Builds", ""])
        lines.append(
            md_table(
                ["Tool", "Status", "Seconds", "Error"],
                [
                    [entry["tool"], entry["status"], f"{entry.get('seconds', 0):.1f}", entry.get("error") or "-"]
                    for entry in builds
                ],
            )
        )
        lines.append("")

    lines.extend(["## Fairness notes", ""])
    lines.extend(
        [
            "- Times are whole-process wall time from zebrac, including startup, input load, metadata parsing, decode, and the reduction. They are not decoder-only timings.",
            "- Output groups distinguish dense batches, spaced leaf values, dense leaf values with definition levels, Arrow arrays/tables, and SQL. The physical_column manifest filter selects both physical representations; it does not establish equal output work. Input modes and lifecycle must also match before attributing decoder costs.",
            "- All selected tools are built in release mode and run single-threaded. Python tools include interpreter startup; DuckDB includes Python startup and SQL planning.",
            "- Measured runs use a controlled environment; inherited PYTHONPATH, PYTHONHOME, LD_PRELOAD, and compiler flags are not passed to the measured process. Build identities record build-relevant environment separately.",
            "- Input modes differ. DuckDB and the native file/reuse variants read the path or selected chunks positionally; the other tools preload the file before decoding. RSS includes retained input. Compare buffer/preload variants for decoder work and file variants for application I/O.",
            "- Native verifies available page checksums by default. Peer defaults are not silently changed.",
            "- No CPU pinning, cache dropping, or machine setting changes were performed. Host load and governor are recorded above.",
            "- Cached rows were measured in an earlier run with the same host, tool, data, and measurement identity. The state column shows the cache date.",
            "- These are reduction checks, not full physical-value equality checks. Use `validation/run.sh` and `tools/peers/smoke.py` for broader correctness.",
        ]
    )
    if warnings:
        lines.extend(["", "## Warnings", ""])
        lines.extend(f"- {warning}" for warning in warnings)
    lines.append("")
    (report_dir / "report.md").write_text("\n".join(lines), encoding="utf-8")

    history_entry = {
        "schema_version": SCHEMA_VERSION,
        "run_id": report_dir.name,
        "started": started,
        "finished": finished,
        "status": status,
        "host_fingerprint": crc32_of(host.identity()),
        "measurement_fingerprint": crc32_of(measurement.identity()),
        "host": host.hostname,
        "report": str((report_dir / "report.md").relative_to(report_dir.parent)),
        "report_json": str((report_dir / "report.json").relative_to(report_dir.parent)),
        "cases": len(cases),
        "tools": len(tools),
        "fresh": result_counts["fresh"],
        "cached": result_counts["cached"],
        "checked": result_counts["checked"],
        "check_cached": result_counts["check_cached"],
        "check_fresh": result_counts["check_fresh"],
        "failed": result_counts["failed"],
        "warnings": len(warnings),
    }
    history = report_dir.parent / "history.jsonl"
    with history.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(history_entry, sort_keys=True) + "\n")
    return report_dir / "report.md"
