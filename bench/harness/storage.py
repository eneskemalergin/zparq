"""JSON, naming, and source fingerprint helpers."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import zlib
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from .constants import EXCLUDED_DIR_NAMES, ROOT
from .model import FileStamp, HarnessError


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

def run_id_now() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")

def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)

def crc32_of(value: Any) -> str:
    return f"{zlib.crc32(canonical_json(value).encode('utf-8')) & 0xFFFFFFFF:08x}"

def safe_name(value: str) -> str:
    result = re.sub(r"[^A-Za-z0-9._-]+", "-", value).strip("-")
    return result[:120] or "unnamed"

def id_dir(value: str) -> str:
    return f"{safe_name(value)}-{crc32_of(value)}"

def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    os.replace(temporary, path)

def read_json(path: Path) -> Any | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return None

def read_history(report_dir: Path) -> list[dict[str, Any]]:
    """The JSON objects in history.jsonl, oldest first. Unreadable lines are skipped."""
    try:
        lines = (report_dir / "history.jsonl").read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    entries: list[dict[str, Any]] = []
    for line in lines:
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(entry, dict):
            entries.append(entry)
    return entries

def file_stamp(path: Path) -> FileStamp:
    """Size and mtime of a file whose identity may be rebuilt by its own tool, such as a scanner binary."""
    stat = path.stat()
    return FileStamp(path=str(path), size=stat.st_size, mtime_ns=stat.st_mtime_ns)

def parquet_footer_crc32(path: Path) -> str:
    """CRC32 of a Parquet file's footer, the thrift metadata, read with two small reads.

    The footer holds the schema, row-group and page offsets, sizes, and
    statistics. It does not cover page bytes: a data-only change that keeps
    the footer is not seen. Writers that rewrite a file change the footer too.
    """
    with path.open("rb") as handle:
        handle.seek(0, os.SEEK_END)
        size = handle.tell()
        if size < 12:
            raise HarnessError(f"not a Parquet file: {path}")
        handle.seek(size - 8)
        tail = handle.read(8)
        footer_length = int.from_bytes(tail[:4], "little")
        if tail[4:] != b"PAR1" or footer_length > size - 12:
            raise HarnessError(f"not a Parquet file: {path}")
        handle.seek(size - 8 - footer_length)
        footer = handle.read(footer_length)
    return f"{zlib.crc32(footer) & 0xFFFFFFFF:08x}"

def iter_source_files(path: Path) -> Iterable[Path]:
    if path.is_file():
        yield path
        return
    if not path.is_dir():
        return
    for root, dirs, files in os.walk(path):
        dirs[:] = sorted(d for d in dirs if d not in EXCLUDED_DIR_NAMES)
        for name in sorted(files):
            candidate = Path(root) / name
            if candidate.is_file():
                yield candidate

def fingerprint_paths(paths: Sequence[Path]) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    seen: set[str] = set()
    for path in paths:
        if not path.exists():
            entries.append({"path": str(path), "missing": True})
            continue
        for file_path in iter_source_files(path):
            key = str(file_path.resolve())
            if key in seen:
                continue
            seen.add(key)
            try:
                stat = file_path.stat()
            except OSError:
                continue
            entries.append(
                {
                    "path": str(file_path.relative_to(ROOT)) if file_path.is_relative_to(ROOT) else str(file_path),
                    "size": stat.st_size,
                    "mtime_ns": stat.st_mtime_ns,
                }
            )
    entries.sort(key=lambda entry: entry["path"])
    return entries

def fingerprint_summary(entries: list[dict[str, Any]]) -> dict[str, Any]:
    existing = [entry for entry in entries if not entry.get("missing")]
    return {
        "files": len(existing),
        "missing": sum(1 for entry in entries if entry.get("missing")),
        "bytes": sum(int(entry["size"]) for entry in existing),
        "latest_mtime_ns": max((int(entry["mtime_ns"]) for entry in existing), default=0),
        "crc32": crc32_of(entries),
    }
