"""Benchmark data model."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .constants import BENCH, REDUCTION_BYTES


class HarnessError(RuntimeError):
    """A user-facing harness error."""

@dataclass(frozen=True)
class FileStamp:
    path: str
    size: int
    mtime_ns: int

@dataclass(frozen=True)
class DataStamp:
    """A Parquet input's identity: its size and the CRC32 of its footer. Its mtime is not part of it."""

    path: str
    size: int
    footer_crc32: str

@dataclass(frozen=True)
class Capabilities:
    codecs: frozenset[str] = frozenset()
    encodings: frozenset[str] = frozenset()
    physical_types: frozenset[str] = frozenset()
    columns: frozenset[str] = frozenset()
    reductions: frozenset[str] = frozenset()
    max_repetition_level: int = 0

    def as_dict(self) -> dict[str, Any]:
        return {
            "codecs": sorted(self.codecs),
            "encodings": sorted(self.encodings),
            "physical_types": sorted(self.physical_types),
            "columns": sorted(self.columns),
            "reductions": sorted(self.reductions),
            "max_repetition_level": self.max_repetition_level,
        }

@dataclass
class Tool:
    id: str
    label: str
    family: str
    output: str
    capabilities: Capabilities
    command_prefix: list[str]
    binary: Path | None
    source_paths: list[Path]
    build_cmd: list[str] | None = None
    build_key: str | None = None
    build_cwd: Path = BENCH
    compiler_cmd: list[str] | None = None
    peer: str | None = None
    # A baseline measures process startup. It has no output to check and no rank.
    baseline: bool = False
    version: str = ""
    compiler: str = ""
    source_summary: dict[str, Any] = field(default_factory=dict)
    binary_stamp: dict[str, Any] | None = None
    build_status: str = "unknown"
    build_error: str | None = None
    build_seconds: float = 0.0
    notes: str = ""

    def command_for(self, case: Case, repeats: int) -> list[str]:
        # Readers infer every other reduction from the column's type. The bytes
        # reduction is not implied by a byte-array column, so it is passed here.
        flags = ["--reduction", REDUCTION_BYTES] if case.reduction == REDUCTION_BYTES else []
        return [*self.command_prefix, *flags, str(case.file), case.column, str(repeats)]

    def identity(self) -> dict[str, Any]:
        build = {"build": self.build_cmd, "build_cwd": str(self.build_cwd)} if self.build_cmd else {}
        return {
            "id": self.id,
            "family": self.family,
            "output": self.output,
            "version": self.version,
            "compiler": self.compiler,
            "source": self.source_summary,
            "binary": self.binary_stamp,
            "command": self.command_prefix,
            **build,
            "peer": self.peer,
            "capabilities": self.capabilities.as_dict(),
        }

@dataclass
class Case:
    id: str
    file: Path
    column: str
    reduction: str
    physical_type: str
    required_codecs: tuple[str, ...]
    required_encodings: tuple[str, ...]
    max_repetition_level: int
    rows: int
    row_groups: int
    file_stamp: DataStamp
    requested_output: str | None = None
    notes: str = ""
    tier: str = "default"
    expected: dict[str, Any] | None = None
    eligible: list[str] = field(default_factory=list)
    excluded: list[dict[str, Any]] = field(default_factory=list)
    # Tool id to the reason the manifest gives for leaving that tool out of this case.
    exclude: dict[str, str] = field(default_factory=dict)

    def identity(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "file": str(self.file),
            "file_stamp": dataclasses.asdict(self.file_stamp),
            "column": self.column,
            "reduction": self.reduction,
            "requested_output": self.requested_output,
            "physical_type": self.physical_type,
            "codecs": list(self.required_codecs),
            "encodings": list(self.required_encodings),
            "max_repetition_level": self.max_repetition_level,
            "rows": self.rows,
            "row_groups": self.row_groups,
        }

@dataclass(frozen=True)
class Measurement:
    repeats: int
    warmup: int
    min_samples: int
    max_samples: int
    duration_ms: int
    timer: str
    timer_version: str
    env: dict[str, str]

    def identity(self) -> dict[str, Any]:
        return {
            "repeats": self.repeats,
            "warmup": self.warmup,
            "min_samples": self.min_samples,
            "max_samples": self.max_samples,
            "duration_ms": self.duration_ms,
            "timer": self.timer,
            "timer_version": self.timer_version,
            "env": self.env,
        }

@dataclass
class HostInfo:
    hostname: str
    platform: str
    kernel: str
    cpu_model: str
    cpu_count: int
    memory_bytes: int
    governor: str | None
    load1: float
    load5: float
    load15: float
    timestamp: str

    def identity(self) -> dict[str, Any]:
        return {
            "hostname": self.hostname,
            "platform": self.platform,
            "kernel": self.kernel,
            "cpu_model": self.cpu_model,
            "cpu_count": self.cpu_count,
            "memory_bytes": self.memory_bytes,
            "governor": self.governor,
        }

    def as_dict(self) -> dict[str, Any]:
        result = self.identity()
        result.update(
            {
                "load1": self.load1,
                "load5": self.load5,
                "load15": self.load15,
                "timestamp": self.timestamp,
            }
        )
        return result
