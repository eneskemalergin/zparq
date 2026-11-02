"""Reader tool catalog and capability matching."""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from .constants import (
    ALL_REDUCTIONS,
    BENCH,
    DEFAULT_COLUMNS,
    PEERS,
    PHYSICAL_TYPES,
    ROOT,
    STANDARD_CODECS,
    STANDARD_ENCODINGS,
    TOOLS_BIN,
)
from .model import Capabilities, Case, HarnessError, Tool


def capabilities(
    *,
    codecs: Iterable[str] = (),
    encodings: Iterable[str] = (),
    physical_types: Iterable[str] = (),
    columns: Iterable[str] = (),
    reductions: Iterable[str] = (),
    max_repetition_level: int = 0,
) -> Capabilities:
    return Capabilities(
        codecs=frozenset(codecs),
        encodings=frozenset(encodings),
        physical_types=frozenset(physical_types),
        columns=frozenset(columns),
        reductions=frozenset(reductions),
        max_repetition_level=max_repetition_level,
    )

def peer_tool(tool_id: str, label: str, family: str, output: str, caps: Capabilities, program: str, peer: str, notes: str) -> Tool:
    """A scanner that tools/install.sh built, checked, and published in tools/bin."""
    binary = TOOLS_BIN / program
    return Tool(id=tool_id, label=label, family=family, output=output, capabilities=caps,
                command_prefix=[str(binary)], binary=binary, source_paths=[], peer=peer, notes=notes)


def make_tools(args: argparse.Namespace) -> list[Tool]:
    py = Path(args.python)

    native_caps = capabilities(
        codecs={"UNCOMPRESSED", "SNAPPY", "GZIP", "ZSTD"},
        encodings={"PLAIN", "PLAIN_DICTIONARY", "RLE_DICTIONARY", "RLE", "BIT_PACKED", "BYTE_STREAM_SPLIT", "DELTA_BINARY_PACKED", "DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY"},
        physical_types=PHYSICAL_TYPES,
        columns=DEFAULT_COLUMNS,
        reductions=ALL_REDUCTIONS,
    )
    zig_caps = capabilities(
        codecs=STANDARD_CODECS - {"LZ4"},
        encodings=STANDARD_ENCODINGS,
        physical_types=PHYSICAL_TYPES,
        columns=DEFAULT_COLUMNS,
        reductions=ALL_REDUCTIONS,
    )
    lib_caps = capabilities(
        codecs=STANDARD_CODECS,
        encodings=STANDARD_ENCODINGS,
        physical_types=PHYSICAL_TYPES,
        columns=DEFAULT_COLUMNS,
        reductions=ALL_REDUCTIONS,
    )

    native_binary = BENCH / "scan" / "zig-out" / "bin" / "parquet_scan"
    native_build = ["zig", "build", "-Doptimize=ReleaseFast"]
    native_cwd = BENCH / "scan"
    native_sources = [
        ROOT / "src",
        ROOT / "build.zig",
        ROOT / "build.zig.zon",
        BENCH / "scan" / "src",
        BENCH / "scan" / "build.zig",
        BENCH / "scan" / "build.zig.zon",
    ]

    tools: list[Tool] = [
        Tool(
            id="zarrow-arrow",
            label="zarrow owned Arrow/file",
            family="pure Zig",
            output="arrow_array",
            capabilities=native_caps,
            command_prefix=[str(native_binary), "--source", "file", "--reader", "arrow"],
            binary=native_binary,
            build_cmd=native_build,
            build_key="zarrow",
            build_cwd=native_cwd,
            compiler_cmd=["zig", "version"],
            source_paths=native_sources,
            notes="Primitive physical Arrow arrays with independent release, positional input, reused metadata; strings export as binary.",
        ),
        Tool(
            id="zarrow",
            label="zarrow dense/buffer/reopen",
            family="pure Zig",
            output="dense_batch",
            capabilities=native_caps,
            command_prefix=[str(native_binary)],
            binary=native_binary,
            build_cmd=native_build,
            build_key="zarrow",
            build_cwd=native_cwd,
            compiler_cmd=["zig", "version"],
            source_paths=native_sources,
            notes="Dense aggregate, preloaded buffer, Reader reopened per scan, per-value Boolean reducer.",
        ),
        Tool(
            id="zarrow-reuse",
            label="zarrow dense/file/reuse",
            family="pure Zig",
            output="dense_batch",
            capabilities=native_caps,
            command_prefix=[
                str(native_binary),
                "--layout",
                "dense",
                "--source",
                "file",
                "--reader",
                "reuse",
                "--bool-reduce",
                "packed",
            ],
            binary=native_binary,
            build_cmd=native_build,
            build_key="zarrow",
            build_cwd=native_cwd,
            compiler_cmd=["zig", "version"],
            source_paths=native_sources,
            notes="Dense aggregate, positional file, Reader and Batch reused, packed Boolean reducer.",
        ),
        Tool(
            id="zarrow-spaced",
            label="zarrow spaced/file/reuse",
            family="pure Zig",
            output="spaced_leaf",
            capabilities=native_caps,
            command_prefix=[
                str(native_binary),
                "--layout",
                "spaced",
                "--source",
                "file",
                "--reader",
                "reuse",
                "--bool-reduce",
                "packed",
            ],
            binary=native_binary,
            build_cmd=native_build,
            build_key="zarrow",
            build_cwd=native_cwd,
            compiler_cmd=["zig", "version"],
            source_paths=native_sources,
            notes="Spaced physical values, positional file, Reader and Batch reused, packed Boolean reducer.",
        ),
        Tool(
            id="zarrow-spaced-buffer",
            label="zarrow spaced/buffer/reuse",
            family="pure Zig",
            output="spaced_leaf",
            capabilities=native_caps,
            command_prefix=[
                str(native_binary),
                "--layout",
                "spaced",
                "--source",
                "buffer",
                "--reader",
                "reuse",
                "--bool-reduce",
                "packed",
            ],
            binary=native_binary,
            build_cmd=native_build,
            build_key="zarrow",
            build_cwd=native_cwd,
            compiler_cmd=["zig", "version"],
            source_paths=native_sources,
            notes="Spaced physical values, preloaded buffer, Reader and Batch reused, packed Boolean reducer.",
        ),
        Tool(
            id="zarrow-stream",
            label="zarrow spaced/file/page cursor",
            family="pure Zig",
            output="spaced_leaf",
            capabilities=native_caps,
            command_prefix=[str(native_binary), "--source", "file", "--reader", "stream"],
            binary=native_binary,
            build_cmd=native_build,
            build_key="zarrow",
            build_cwd=native_cwd,
            compiler_cmd=["zig", "version"],
            source_paths=native_sources,
            notes="Borrowed spaced page slices, positional input, packed Boolean reduction; page buffers reused across groups and scans.",
        ),
        peer_tool("arrow-cpp-batches", "Apache Arrow C++ file batches", "Apache C++", "arrow_array", lib_caps, "arrow-cpp-batches", "arrow-cpp",
                  "Owned Arrow batches, positional input, reused metadata, 65536-row request, page checksums enabled."),
        peer_tool("zig-parquet", "zig-parquet (pure Zig codecs)", "pure Zig", "arrow_array", zig_caps, "zig-parquet-scan", "zig-parquet",
                  "zig-parquet reader with its pure-Zig codec path."),
        peer_tool("zig-parquet-c", "zig-parquet (C codecs)", "pure Zig + C codecs", "arrow_array", zig_caps, "zig-parquet-c-scan", "zig-parquet",
                  "zig-parquet reader with its C codecs."),
        peer_tool("parquet-rs", "parquet-rs", "Rust", "arrow_array", lib_caps, "parquet-rs-scan", "parquet-rs",
                  "parquet-rs and arrow-rs, projected record batches."),
        peer_tool("arrow-cpp-zig", "Arrow C++ libparquet from Zig", "Apache C++ via Zig", "dense_leaf_levels", lib_caps, "arrow-cpp-zig-scan", "arrow-cpp-zig",
                  "TypedColumnReader::ReadBatch from the PyArrow libparquet, driven from Zig."),
        peer_tool("arrow-cpp", "Apache Arrow C++", "Apache C++", "dense_leaf_levels", lib_caps, "arrow-cpp-scan", "arrow-cpp",
                  "libparquet column reader, one thread."),
        peer_tool("parquet-glib", "parquet-glib", "Apache C", "arrow_table", lib_caps, "parquet-glib-scan", "parquet-glib",
                  "parquet-glib Arrow table reader, one thread."),
        Tool(
            id="pyarrow",
            label="PyArrow",
            family="Python API",
            output="arrow_table",
            capabilities=lib_caps,
            command_prefix=[str(py), str(PEERS / "py" / "arrow_scan.py")],
            binary=None,
            source_paths=[PEERS / "py" / "arrow_scan.py"],
            peer="python",
            notes="PyArrow table read with use_threads=False.",
        ),
        Tool(
            id="duckdb",
            label="DuckDB",
            family="SQL engine",
            output="sql",
            capabilities=lib_caps,
            command_prefix=[str(py), str(PEERS / "py" / "duckdb_scan.py")],
            binary=None,
            source_paths=[PEERS / "py" / "duckdb_scan.py"],
            peer="python",
            notes="SQL aggregate, SET threads=1, DuckDB opens the path itself.",
        ),
    ]

    return tools

def tool_supports(tool: Tool, case: Case) -> list[str]:
    reasons: list[str] = []
    caps = tool.capabilities
    scanner_types = {"int64": "INT64", "float64": "DOUBLE", "string": "BYTE_ARRAY", "bool": "BOOLEAN"}
    expected_type = scanner_types.get(case.column)
    if expected_type is not None and case.physical_type != expected_type:
        reasons.append(f"scanner column {case.column} requires {expected_type}")
    physical_family = case.requested_output == "physical_column" and tool.output in {"spaced_leaf", "dense_leaf_levels"}
    if case.requested_output is not None and case.requested_output != tool.output and not physical_family:
        reasons.append(
            f"requested output {case.requested_output} is not produced by {tool.output}"
        )
    if case.column not in caps.columns:
        reasons.append(f"column {case.column} is outside the scanner")
    if case.reduction not in caps.reductions:
        reasons.append(f"reduction {case.reduction} is not supported")
    if case.physical_type not in caps.physical_types:
        reasons.append(f"physical type {case.physical_type} is not supported")
    if case.max_repetition_level > caps.max_repetition_level:
        reasons.append(
            f"repetition level {case.max_repetition_level} exceeds {caps.max_repetition_level}"
        )
    missing_codecs = sorted(set(case.required_codecs) - caps.codecs)
    if missing_codecs:
        reasons.append("unsupported codec(s): " + ", ".join(missing_codecs))
    missing_encodings = sorted(set(case.required_encodings) - caps.encodings)
    if missing_encodings:
        reasons.append("unsupported encoding(s): " + ", ".join(missing_encodings))
    return reasons

def assign_eligibility(cases: list[Case], tools: list[Tool]) -> None:
    for case in cases:
        case.eligible = []
        case.excluded = []
        for tool in tools:
            reasons = tool_supports(tool, case)
            if reasons:
                case.excluded.append({"tool": tool.id, "reasons": reasons})
            else:
                case.eligible.append(tool.id)


def select_tools(tools: list[Tool], args: argparse.Namespace) -> list[Tool]:
    if not args.tool:
        return tools
    requested = set(args.tool)
    known = {tool.id for tool in tools}
    unknown = requested - known
    if unknown:
        raise HarnessError(f"unknown tool(s): {', '.join(sorted(unknown))}; known: {', '.join(sorted(known))}")
    return [tool for tool in tools if tool.id in requested]
