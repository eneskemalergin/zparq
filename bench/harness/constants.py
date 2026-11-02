"""Shared constants for the benchmark harness."""

from __future__ import annotations

import shutil
from pathlib import Path

SCHEMA_VERSION = 1

CHECKER_VERSION = 2

MASK64 = (1 << 64) - 1

ROOT = Path(__file__).resolve().parent.parent.parent

BENCH = ROOT / "bench"

PEERS = ROOT / "tools" / "peers"

TOOLS_BIN = ROOT / "tools" / "bin"

INSTALLS = ROOT / "tools" / ".local" / "installs"

DEFAULT_DATA_DIR = ROOT / "data" / "bench"

DEFAULT_CACHE_DIR = ROOT / "tmp" / "bench" / "cache"

DEFAULT_REPORT_DIR = ROOT / "tmp" / "bench" / "reports"

DEFAULT_PYTHON = TOOLS_BIN / "peer-python"

DEFAULT_ZEBRAC = shutil.which("zebrac") or "zebrac"

REDUCTION_INT64 = "sum_i64_mod64"

REDUCTION_FLOAT64 = "sum_f64_bits"

REDUCTION_STRING = "utf8_bytes"

REDUCTION_BOOL = "true_count"

DEFAULT_COLUMNS = ("int64", "float64", "string", "bool")

DEFAULT_REDUCTIONS = {
    "int64": REDUCTION_INT64,
    "float64": REDUCTION_FLOAT64,
    "string": REDUCTION_STRING,
    "bool": REDUCTION_BOOL,
}

ALL_REDUCTIONS = frozenset(DEFAULT_REDUCTIONS.values())

PINNED_ZIG = "0.16.0"

EXCLUDED_DIR_NAMES = {
    ".git",
    ".zig-cache",
    "__pycache__",
    ".venv",
    "node_modules",
    "target",
    "zig-out",
    "zig-pkg",
}

STANDARD_CODECS = frozenset(
    {"UNCOMPRESSED", "SNAPPY", "GZIP", "ZSTD", "LZ4_RAW", "BROTLI", "LZ4"}
)

STANDARD_ENCODINGS = frozenset(
    {
        "PLAIN",
        "PLAIN_DICTIONARY",
        "RLE",
        "BIT_PACKED",
        "DELTA_BINARY_PACKED",
        "DELTA_LENGTH_BYTE_ARRAY",
        "DELTA_BYTE_ARRAY",
        "RLE_DICTIONARY",
        "BYTE_STREAM_SPLIT",
    }
)

PHYSICAL_TYPES = frozenset(
    {
        "BOOLEAN",
        "INT32",
        "INT64",
        "INT96",
        "FLOAT",
        "DOUBLE",
        "BYTE_ARRAY",
        "FIXED_LEN_BYTE_ARRAY",
    }
)

BUILD_ENV_KEYS = (
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "TMPDIR",
    "TEMP",
    "TMP",
    "RUSTFLAGS",
    "CARGO_HOME",
    "RUSTUP_HOME",
    "CFLAGS",
    "CXXFLAGS",
    "CPPFLAGS",
    "LDFLAGS",
    "CC",
    "CXX",
    "AR",
    "PKG_CONFIG_PATH",
    "ZIG_GLOBAL_CACHE_DIR",
    "ZIG_LOCAL_CACHE_DIR",
)
