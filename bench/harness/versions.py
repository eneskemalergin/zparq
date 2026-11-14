"""Version checks before a run: the compiler pin and the peers' receipts."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from .constants import INSTALLS, ZIG_VERSION
from .model import HostInfo
from .process import command_first_line


def receipt(peer: str) -> dict[str, str]:
    """The fields of the receipt tools/install.sh wrote for the current installation."""
    path = INSTALLS / peer / "current" / "receipt.tsv"
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return {}
    fields: dict[str, str] = {}
    for line in lines:
        key, _, value = line.partition("\t")
        fields.setdefault(key, value)
    return fields

def compose_version(compiler: str, note: str) -> str:
    if compiler and note:
        return f"{compiler}; {note}"
    return compiler or note

def pinned_version_warnings(
    python_versions_value: dict[str, Any], host: HostInfo, python_path: Path
) -> list[str]:
    warnings: list[str] = []
    # The compiler that builds bench/scan: ZPARQ_ZIG, zig by default.
    zig = os.environ.get("ZPARQ_ZIG", "zig")
    zig_version = command_first_line([zig, "version"], memo=True)
    if zig_version and zig_version != ZIG_VERSION:
        warnings.append(f"Zig {zig_version} differs from pinned {ZIG_VERSION}")
    if python_versions_value.get("python") is None:
        warnings.append(f"Python environment is not usable: {python_path}; run: bash tools/install.sh build python")
    if host.load1 > max(1.0, host.cpu_count * 0.5):
        warnings.append(
            f"host load is high before the run: load1={host.load1:.2f}, cpu_count={host.cpu_count}"
        )
    return warnings
