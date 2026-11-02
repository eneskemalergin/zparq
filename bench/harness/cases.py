"""Parquet case discovery and reference reductions."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from .cache import Cache
from .constants import CHECKER_VERSION, DEFAULT_COLUMNS, DEFAULT_REDUCTIONS
from .environment import bench_env
from .model import Case, HarnessError, HostInfo, Tool
from .process import run_command
from .storage import file_stamp, read_json, safe_name

PYARROW_METADATA_SCRIPT = r"""
import json, sys
import pyarrow.parquet as pq

payload = json.loads(sys.argv[1])
out = []
for item in payload:
    path = item["file"]
    try:
        pf = pq.ParquetFile(path)
        schema = pf.schema
        metadata = pf.metadata
        for column in item["columns"]:
            index = None
            for i in range(metadata.num_columns):
                leaf = schema.column(i)
                if column in (leaf.name, leaf.path):
                    index = i
                    break
            if index is None:
                out.append({"file": path, "column": column, "error": "column not found"})
                continue
            leaf = schema.column(index)
            codecs = set()
            encodings = set()
            for group in range(metadata.num_row_groups):
                chunk = metadata.row_group(group).column(index)
                codecs.add(str(chunk.compression).upper())
                encodings.update(str(value).upper() for value in chunk.encodings)
            out.append({
                "file": path,
                "column": column,
                "rows": metadata.num_rows,
                "row_groups": metadata.num_row_groups,
                "physical_type": str(leaf.physical_type).upper(),
                "max_repetition_level": int(leaf.max_repetition_level),
                "max_definition_level": int(leaf.max_definition_level),
                "codecs": sorted(codecs),
                "encodings": sorted(encodings),
            })
    except Exception as error:
        out.append({"file": path, "column": None, "error": str(error)})
print(json.dumps(out))
"""

PYARROW_EXPECTED_SCRIPT = r"""
import json, struct, sys
import pyarrow as pa
import pyarrow.parquet as pq

payload = json.loads(sys.argv[1])
out = []
for group in payload.get("files", []):
    path = group["file"]
    cases = group["cases"]
    columns = sorted({case["column"] for case in cases})
    try:
        table = pq.read_table(path, columns=columns, use_threads=False)
    except Exception as error:
        for case in cases:
            out.append({"id": case["id"], "error": str(error)})
        continue
    for case in cases:
        try:
            column = case["column"]
            reduction = case["reduction"]
            array = table.column(column)
            if pa.types.is_dictionary(array.type):
                array = array.dictionary_decode()
            if isinstance(array, pa.ChunkedArray):
                array = array.combine_chunks()
            values = array.to_pylist()
            if reduction == "sum_i64_mod64":
                acc = sum(int(value) for value in values if value is not None) & ((1 << 64) - 1)
            elif reduction == "sum_f64_bits":
                total = 0.0
                for value in values:
                    if value is not None:
                        total += float(value)
                acc = struct.unpack("<Q", struct.pack("<d", total))[0]
            elif reduction == "utf8_bytes":
                total = 0
                for value in values:
                    if value is None:
                        continue
                    total += len(value.encode("utf-8")) if isinstance(value, str) else len(value)
                acc = total
            elif reduction == "true_count":
                acc = sum(1 for value in values if value is True)
            else:
                raise SystemExit(f"unsupported reduction {reduction}")
            out.append({
                "id": case["id"],
                "expected": {
                    "rows": table.num_rows,
                    "nulls": array.null_count,
                    "acc": int(acc),
                    "method": "pyarrow-py-reduction",
                },
            })
        except Exception as error:
            out.append({"id": case["id"], "error": str(error)})
print(json.dumps({"results": out}))
"""

def run_python_json(
    python: Path,
    code: str,
    arguments: Sequence[Any],
    *,
    timeout: float = 120,
    env: dict[str, str] | None = None,
) -> Any:
    result = run_command(
        [str(python), "-c", code, *map(str, arguments)],
        timeout=timeout,
        check=True,
        env=env,
    )
    text = result.stdout.strip()
    if not text:
        raise HarnessError("Python helper returned no output")
    try:
        return json.loads(text)
    except json.JSONDecodeError as error:
        raise HarnessError(f"Python helper returned invalid JSON: {text[:500]}") from error

def _auto_case_id(file: Path, column: str, data_dir: Path) -> str:
    try:
        relative = file.resolve().relative_to(data_dir).with_suffix("")
        parts = relative.parts
        if len(parts) >= 2 and parts[0] == "pyarrow" and parts[1] == "v1":
            parts = parts[2:]
        return "-".join([*parts, column])
    except ValueError:
        return f"{safe_name(file.stem)}-{column}"


def _manifest_cases(path: Path, fallback_data_dir: Path) -> list[dict[str, Any]]:
    manifest = read_json(path)
    if not isinstance(manifest, dict):
        raise HarnessError(f"cannot read manifest: {path}")
    schema_version = manifest.get("schema_version")
    if schema_version is not None and schema_version != 1:
        raise HarnessError(
            f"unsupported manifest schema_version {schema_version!r} in {path}; expected 1"
        )
    entries = manifest.get("cases")
    if not isinstance(entries, list):
        raise HarnessError(f"manifest must contain a 'cases' list: {path}")
    manifest_data_dir = manifest.get("data_dir")
    data_dir = fallback_data_dir
    if isinstance(manifest_data_dir, str):
        data_dir = Path(manifest_data_dir)
        if not data_dir.is_absolute():
            data_dir = (path.parent / data_dir).resolve()
    result = []
    for entry in entries:
        if not isinstance(entry, dict) or "file" not in entry or "column" not in entry:
            raise HarnessError(f"each manifest case needs 'file' and 'column': {path}")
        file = Path(entry["file"])
        if not file.is_absolute():
            file = data_dir / file
        result.append({**entry, "file": file.resolve(), "column": str(entry["column"]), "manifest": str(path)})
    return result


def discover_cases(args: argparse.Namespace) -> list[Case]:
    data_dir = args.data_dir.resolve()
    if not data_dir.exists():
        raise HarnessError(f"data directory does not exist: {data_dir}")

    manifests = list(getattr(args, "manifest", []) or [])
    requested: list[dict[str, Any]] = []
    if manifests:
        for manifest in manifests:
            requested.extend(_manifest_cases(Path(manifest), data_dir))
    else:
        files = sorted(data_dir.rglob("benches_*.parquet"))
        if not files:
            raise HarnessError(
                f"no benches_*.parquet files under {data_dir}; run tools/.local/venv/bin/python bench/generate.py"
            )
        for file in files:
            for column in DEFAULT_COLUMNS:
                requested.append(
                    {
                        "file": file.resolve(),
                        "column": column,
                        "tier": "default",
                        "manifest": None,
                    }
                )

    if not requested:
        raise HarnessError("no cases were selected")

    unique_pairs = sorted(
        {(str(item["file"]), str(item["column"])) for item in requested},
    )
    file_to_columns: dict[str, set[str]] = {}
    for file, column in unique_pairs:
        file_to_columns.setdefault(file, set()).add(column)
    payload = [
        {"file": file, "columns": sorted(columns)}
        for file, columns in sorted(file_to_columns.items())
    ]
    metadata = run_python_json(
        args.python,
        PYARROW_METADATA_SCRIPT,
        [json.dumps(payload)],
        env=bench_env(args),
    )
    metadata_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for entry in metadata:
        if entry.get("error"):
            continue
        metadata_by_key[(entry["file"], entry["column"])] = entry
    missing = [
        f"{file}:{column}"
        for file, column in unique_pairs
        if (file, column) not in metadata_by_key
    ]
    if missing:
        message = "unreadable or missing cases: " + ", ".join(missing[:20])
        if len(missing) > 20:
            message += f" (and {len(missing) - 20} more)"
        if manifests:
            raise HarnessError(message)
        discovery_warnings = getattr(args, "discovery_warnings", None)
        if isinstance(discovery_warnings, list):
            discovery_warnings.append(message)
        else:
            print(f"bench: {message}", file=sys.stderr)

    cases: list[Case] = []
    seen_ids: set[str] = set()
    for item in requested:
        file = Path(item["file"])
        column = str(item["column"])
        info = metadata_by_key.get((str(file), column))
        if info is None:
            continue
        entry = item
        reduction = str(entry.get("reduction")) if entry.get("reduction") else DEFAULT_REDUCTIONS.get(column)
        if not reduction:
            reduction = "unknown"
        requested_output = entry.get("output")
        if requested_output is not None:
            requested_output = str(requested_output)
        tier = str(entry.get("tier", "default"))
        notes = str(entry.get("notes", ""))
        case_id = entry.get("id")
        if case_id:
            case_id = str(case_id)
        else:
            case_id = _auto_case_id(file, column, data_dir)
            if entry.get("manifest"):
                suffix = f"-{reduction}"
                if requested_output:
                    suffix += f"-{requested_output}"
                case_id += suffix
        if case_id in seen_ids:
            raise HarnessError(f"duplicate case id: {case_id}")
        seen_ids.add(case_id)
        cases.append(
            Case(
                id=case_id,
                file=file,
                column=column,
                reduction=reduction,
                physical_type=info["physical_type"],
                required_codecs=tuple(info["codecs"]),
                required_encodings=tuple(info["encodings"]),
                max_repetition_level=int(info["max_repetition_level"]),
                rows=int(info["rows"]),
                row_groups=int(info["row_groups"]),
                file_stamp=file_stamp(file),
                requested_output=requested_output,
                notes=notes,
                tier=tier,
            )
        )

    cases.sort(key=lambda case: (case.id, case.column))
    if not cases:
        raise HarnessError("no readable Parquet cases were discovered")
    tiers = set(getattr(args, "tier", []) or [])
    if tiers:
        cases = [case for case in cases if case.tier in tiers]
    if args.case:
        selected = set(args.case)
        cases = [case for case in cases if case.id in selected]
    if not cases:
        raise HarnessError("no cases matched the selected filters")
    return cases

def load_expected_batch(
    cases: list[Case],
    args: argparse.Namespace,
    cache: Cache,
    warnings: list[str],
    use_cache: bool,
    write_cache: bool = True,
) -> None:
    pending: dict[Path, list[Case]] = {}
    reference_version = getattr(args, "python_versions", {}).get("pyarrow")
    for case in cases:
        cached = (
            cache.read_expected(case, expected_identity(case, reference_version))
            if use_cache
            else None
        )
        if cached is not None:
            case.expected = cached
            continue
        pending.setdefault(case.file, []).append(case)
    if not pending:
        return
    payload = {
        "files": [
            {
                "file": str(file),
                "cases": [
                    {"id": case.id, "column": case.column, "reduction": case.reduction}
                    for case in file_cases
                ],
            }
            for file, file_cases in sorted(pending.items(), key=lambda item: str(item[0]))
        ]
    }
    try:
        result = run_python_json(
            args.python,
            PYARROW_EXPECTED_SCRIPT,
            [json.dumps(payload)],
            timeout=max(args.helper_timeout, 60 * len(pending)),
            env=bench_env(args),
        )
    except HarnessError as error:
        for file_cases in pending.values():
            for case in file_cases:
                warnings.append(f"{case.id}: reference output unavailable: {error}")
        return
    by_id: dict[str, dict[str, Any]] = {}
    if isinstance(result, dict):
        for entry in result.get("results", []):
            if isinstance(entry, dict) and entry.get("id"):
                by_id[entry["id"]] = entry
    for file_cases in pending.values():
        for case in file_cases:
            entry = by_id.get(case.id)
            if not entry or entry.get("error") or "expected" not in entry:
                detail = entry.get("error") if entry else "missing result"
                warnings.append(f"{case.id}: reference output unavailable: {detail}")
                case.expected = None
                continue
            expected = {
                "rows": int(entry["expected"]["rows"]),
                "nulls": int(entry["expected"]["nulls"]),
                "acc": int(entry["expected"]["acc"]),
                "method": entry["expected"].get("method", "pyarrow"),
            }
            case.expected = expected
            if write_cache:
                cache.write_expected(case, expected_identity(case, reference_version), expected)

def expected_identity(case: Case, reference_version: str | None) -> dict[str, Any]:
    return {
        "checker_version": CHECKER_VERSION,
        "pyarrow": reference_version,
        "case": case.identity(),
    }

def check_identity(case: Case, tool: Tool, host: HostInfo) -> dict[str, Any]:
    return {
        "checker_version": CHECKER_VERSION,
        "case": case.identity(),
        "expected": case.expected,
        "tool": tool.identity(),
        "host": host.identity(),
    }
