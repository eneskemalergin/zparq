"""Shared constants for the benchmark harness."""

from __future__ import annotations

import shutil
from pathlib import Path

SCHEMA_VERSION = 1

CHECKER_VERSION = 4

ROOT = Path(__file__).resolve().parent.parent.parent

BENCH = ROOT / "bench"

PEERS = ROOT / "tools" / "peers"

TOOLS_BIN = ROOT / "tools" / "bin"

INSTALLS = ROOT / "tools" / ".local" / "installs"

DEFAULT_DATA_DIR = ROOT / "data" / "bench"

DEFAULT_CACHE_DIR = ROOT / "tmp" / "bench" / "cache"

DEFAULT_REPORT_DIR = ROOT / "tmp" / "bench" / "reports"

DEFAULT_PYTHON = TOOLS_BIN / "peer-python"

# The only PATH a measured process sees; see environment.bench_env.
MEASURED_PATH = "/usr/local/bin:/usr/bin:/bin"

# The prefix of every zarrow reader's command. zebrac has no per-command
# environment, so env sets glibc's allocator tunables (huge pages and a 32 MiB mmap
# threshold) and then execs the reader.
# The peers run without it. See bench/README.md.
ZARROW_LAUNCHER = ["/usr/bin/env", "GLIBC_TUNABLES=glibc.malloc.hugetlb=1:glibc.malloc.mmap_threshold=33554432"]

DEFAULT_ZEBRAC = shutil.which("zebrac") or "zebrac"

REDUCTION_INT64 = "sum_i64_mod64"

REDUCTION_FLOAT64 = "sum_f64_bit_patterns"

REDUCTION_STRING = "utf8_bytes"

REDUCTION_BOOL = "true_count"

# The sum of every byte of the non-null values of a binary or string column,
# modulo 2**64. Unlike utf8_bytes, which sums the lengths, it reads the bytes.
REDUCTION_BYTES = "bytes_sum_mod64"

# A record case reads several top-level fields as one record batch. Its column
# is the comma-separated field list.
REDUCTION_RECORDS = "record_fields"

DEFAULT_COLUMNS = ("int64", "float64", "string", "bool")

DEFAULT_REDUCTIONS = {
    "int64": REDUCTION_INT64,
    "float64": REDUCTION_FLOAT64,
    "string": REDUCTION_STRING,
    "bool": REDUCTION_BOOL,
}

# The column-name key of a reader that takes its reading from the column's
# physical type and Arrow type, so any column name works.
ANY_COLUMN = "*"

# Reductions a reader infers from the column's type. The bytes reduction is the
# one a type does not imply, so the harness passes it as a flag.
SCALAR_REDUCTIONS = frozenset(DEFAULT_REDUCTIONS.values())

ALL_REDUCTIONS = SCALAR_REDUCTIONS | {REDUCTION_BYTES}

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
    "ZIG_GLOBAL_CACHE_DIR",
    "ZIG_LOCAL_CACHE_DIR",
)
