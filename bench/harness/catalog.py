"""Reader tool catalog and capability matching."""

from __future__ import annotations

import argparse
import os
import subprocess
from collections.abc import Iterable
from dataclasses import replace
from pathlib import Path

from .constants import (
    ALL_REDUCTIONS,
    ANY_COLUMN,
    BENCH,
    DEFAULT_COLUMNS,
    PEERS,
    PHYSICAL_TYPES,
    REDUCTION_RECORDS,
    ROOT,
    SCALAR_REDUCTIONS,
    STANDARD_CODECS,
    STANDARD_ENCODINGS,
    TOOLS_BIN,
    ZPARQ_LAUNCHER,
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

def peer_tool(tool_id: str, label: str, family: str, output: str, caps: Capabilities, program: str, peer: str, notes: str,
              flags: tuple[str, ...] = ()) -> Tool:
    """A scanner that tools/install.sh built, checked, and published in tools/bin."""
    binary = TOOLS_BIN / program
    return Tool(id=tool_id, label=label, family=family, output=output, capabilities=caps,
                command_prefix=[str(binary), *flags], binary=binary, source_paths=[], peer=peer, notes=notes)

def baseline_tool(tool_id: str, label: str, binary: Path, command_prefix: list[str], notes: str) -> Tool:
    """A process that does no reading: its wall time is the startup cost of its runtime."""
    return Tool(id=tool_id, label=label, family="baseline", output="startup",
                capabilities=capabilities(), command_prefix=command_prefix, binary=binary,
                source_paths=[], baseline=True, notes=notes)


def fast_mode(zig: str) -> str:
    """The `-Doptimize` name of the fast release mode: Zig 0.17 says `fast`, Zig 0.16 `ReleaseFast`."""
    minor = int(subprocess.run([zig, "version"], capture_output=True, text=True, check=True).stdout.split(".")[1])
    return "fast" if minor >= 17 else "ReleaseFast"


def make_tools(args: argparse.Namespace) -> list[Tool]:
    py = Path(args.python)
    # The Zig command that builds bench/scan: ZPARQ_ZIG, zig by default.
    zig = os.environ.get("ZPARQ_ZIG", "zig")

    # The readers below take each column's reading from its physical and Arrow
    # types, so any column name is in their scope. DuckDB names its columns in SQL.
    native_caps = capabilities(
        codecs=STANDARD_CODECS,
        encodings={"PLAIN", "PLAIN_DICTIONARY", "RLE_DICTIONARY", "RLE", "BIT_PACKED", "BYTE_STREAM_SPLIT", "DELTA_BINARY_PACKED", "DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY"},
        physical_types=PHYSICAL_TYPES,
        columns={ANY_COLUMN},
        reductions=ALL_REDUCTIONS,
    )
    zig_caps = capabilities(
        codecs=STANDARD_CODECS - {"LZ4"},
        encodings=STANDARD_ENCODINGS,
        physical_types=PHYSICAL_TYPES,
        columns={ANY_COLUMN},
        reductions=ALL_REDUCTIONS,
    )
    lib_caps = capabilities(
        codecs=STANDARD_CODECS,
        encodings=STANDARD_ENCODINGS,
        physical_types=PHYSICAL_TYPES,
        columns={ANY_COLUMN},
        reductions=ALL_REDUCTIONS,
    )
    # DuckDB's SQL names the four standard columns and has no aggregate that sums
    # the bytes of a value, so it takes only the scalar reductions.
    duckdb_caps = capabilities(
        codecs=STANDARD_CODECS,
        encodings=STANDARD_ENCODINGS,
        physical_types=PHYSICAL_TYPES,
        columns=DEFAULT_COLUMNS,
        reductions=SCALAR_REDUCTIONS,
    )

    native_binary = BENCH / "scan" / "zig-out" / "bin" / "parquet_scan"
    native_build = [zig, "build", f"-Doptimize={fast_mode(zig)}"]
    native_cwd = BENCH / "scan"
    native_sources = [
        ROOT / "src",
        ROOT / "build.zig",
        ROOT / "build.zig.zon",
        BENCH / "scan" / "src",
        BENCH / "scan" / "build.zig",
        BENCH / "scan" / "build.zig.zon",
    ]

    records_native = replace(native_caps, reductions=frozenset({REDUCTION_RECORDS}))
    records_lib = replace(lib_caps, reductions=frozenset({REDUCTION_RECORDS}))

    def scan_tool(tool_id: str, label: str, output: str, flags: list[str], notes: str,
                  caps: Capabilities = native_caps) -> Tool:
        """One zparq mode of bench/scan. All modes share one binary and one build."""
        return Tool(
            id=tool_id,
            label=label,
            family="pure Zig",
            output=output,
            capabilities=caps,
            command_prefix=[*ZPARQ_LAUNCHER, str(native_binary), *flags],
            binary=native_binary,
            build_cmd=native_build,
            build_key="zparq",
            build_cwd=native_cwd,
            compiler_cmd=[zig, "version"],
            source_paths=native_sources,
            notes=notes,
        )

    tools: list[Tool] = [
        scan_tool(
            "zparq-arrow", "zparq owned Arrow/file", "arrow_array",
            ["--source", "file", "--reader", "arrow"],
            "Primitive physical Arrow arrays with independent release, positional input, reused metadata; strings export as binary.",
        ),
        scan_tool(
            "zparq", "zparq dense/buffer/reopen", "dense_batch", ["--bool-reduce", "packed"],
            "Dense aggregate, preloaded buffer, Reader reopened per scan, packed Boolean reducer.",
        ),
        scan_tool(
            "zparq-reuse", "zparq dense/file/reuse", "dense_batch",
            ["--layout", "dense", "--source", "file", "--reader", "reuse", "--bool-reduce", "packed"],
            "Dense aggregate, positional file, Reader and ColumnChunk reused, packed Boolean reducer.",
        ),
        scan_tool(
            "zparq-spaced", "zparq spaced/file/reuse", "spaced_leaf",
            ["--layout", "spaced", "--source", "file", "--reader", "reuse", "--bool-reduce", "packed"],
            "Spaced physical values, positional file, Reader and ColumnChunk reused, packed Boolean reducer.",
        ),
        scan_tool(
            "zparq-spaced-buffer", "zparq spaced/buffer/reuse", "spaced_leaf",
            ["--layout", "spaced", "--source", "buffer", "--reader", "reuse", "--bool-reduce", "packed"],
            "Spaced physical values, preloaded buffer, Reader and ColumnChunk reused, packed Boolean reducer.",
        ),
        scan_tool(
            "zparq-stream", "zparq spaced/file/page cursor", "spaced_leaf",
            ["--source", "file", "--reader", "stream"],
            "Borrowed spaced page slices, positional input, packed Boolean reduction; page buffers reused across groups and scans.",
        ),
        scan_tool(
            "zparq-records", "zparq records/file", "record_batch",
            ["--source", "file", "--reader", "records"],
            "Top-level fields read into one owned Arrow record per row group, positional input.",
            caps=records_native,
        ),
        scan_tool(
            "zparq-fields", "zparq fields/file stream", "record_batch",
            ["--source", "file", "--reader", "fields"],
            "One record stream over the selected fields per file, exported and fully read; positional input.",
            caps=records_native,
        ),
        peer_tool("arrow-cpp-batches", "Apache Arrow C++ file batches", "Apache C++", "arrow_array", lib_caps, "arrow-cpp-batches", "arrow-cpp",
                  "Owned Arrow batches, positional input, reused metadata, 65536-row request, page checksums enabled."),
        peer_tool("arrow-cpp-batches-records", "Apache Arrow C++ record batches", "Apache C++", "record_batch", records_lib,
                  "arrow-cpp-batches", "arrow-cpp",
                  "Owned record batches of the top-level fields, positional input.", flags=("--records",)),
        peer_tool("zig-parquet", "zig-parquet (pure Zig codecs)", "pure Zig", "arrow_array", zig_caps, "zig-parquet-scan", "zig-parquet",
                  "zig-parquet reader with its pure-Zig codec path."),
        peer_tool("zig-parquet-c", "zig-parquet (C codecs)", "pure Zig + C codecs", "arrow_array", zig_caps, "zig-parquet-c-scan", "zig-parquet",
                  "zig-parquet reader with its C codecs."),
        peer_tool("parquet-rs", "parquet-rs", "Rust", "arrow_array", lib_caps, "parquet-rs-scan", "parquet-rs",
                  "parquet-rs and arrow-rs, projected record batches."),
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
            notes="PyArrow table read with use_threads=False, one CPU thread and one I/O thread.",
        ),
        Tool(
            id="duckdb",
            label="DuckDB",
            family="SQL engine",
            output="sql",
            capabilities=duckdb_caps,
            command_prefix=[str(py), str(PEERS / "py" / "duckdb_scan.py")],
            binary=None,
            source_paths=[PEERS / "py" / "duckdb_scan.py"],
            peer="python",
            notes="SQL aggregate, SET threads=1, DuckDB opens the path itself.",
        ),
        baseline_tool(
            "startup-native", "startup: native process", Path("/bin/true"), ["/bin/true"],
            "Exec of a program that returns at once. The startup share of every native row.",
        ),
        baseline_tool(
            "startup-zparq", "startup: zparq launcher", Path("/bin/true"), [*ZPARQ_LAUNCHER, "/bin/true"],
            "The launcher that sets zparq's environment, then an exec of a program that returns at once. The startup share of every zparq row.",
        ),
        baseline_tool(
            "startup-pyarrow", "startup: Python with PyArrow", py, [str(py), "-c", "import pyarrow.parquet, pyarrow.compute"],
            "Interpreter start and the PyArrow imports that arrow_scan.py makes. The startup share of the PyArrow row.",
        ),
        baseline_tool(
            "startup-duckdb", "startup: Python with DuckDB", py, [str(py), "-c", "import duckdb"],
            "Interpreter start and the DuckDB import that duckdb_scan.py makes. The startup share of the DuckDB row.",
        ),
    ]

    return tools

def tool_supports(tool: Tool, case: Case) -> list[str]:
    if tool.baseline:
        return []
    reasons: list[str] = []
    caps = tool.capabilities
    scanner_types = {"int64": "INT64", "float64": "DOUBLE", "string": "BYTE_ARRAY", "bool": "BOOLEAN"}
    # A record case lists its fields; the physical types are in the same order.
    fields = case.column.split(",") if case.reduction == REDUCTION_RECORDS else [case.column]
    physical_types = case.physical_type.split(",")
    for field, physical in zip(fields, physical_types, strict=True):
        expected_type = scanner_types.get(field)
        if expected_type is not None and physical != expected_type:
            reasons.append(f"scanner column {field} requires {expected_type}")
        if ANY_COLUMN not in caps.columns and field not in caps.columns:
            reasons.append(f"column {field} is outside the scanner")
    physical_family = case.requested_output == "physical_column" and tool.output in {"spaced_leaf", "dense_leaf_levels"}
    if case.requested_output is not None and case.requested_output != tool.output and not physical_family:
        reasons.append(
            f"requested output {case.requested_output} is not produced by {tool.output}"
        )
    if case.reduction not in caps.reductions:
        reasons.append(f"reduction {case.reduction} is not supported")
    for physical in dict.fromkeys(physical_types):
        if physical not in caps.physical_types:
            reasons.append(f"physical type {physical} is not supported")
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
            if tool.id in case.exclude:
                reasons = reasons + [case.exclude[tool.id]]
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
