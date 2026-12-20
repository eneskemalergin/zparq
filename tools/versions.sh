# shellcheck shell=bash disable=SC2034
# Pinned peers. Each download is checked against the digest recorded here; the
# Fedora packages are checked against the signatures of the system's keys.
# Changing a pin changes the recipe identity, so tools/install.sh rebuilds that
# peer (and the peers that depend on it) into a new directory.

# The CPython series that runs the python peer, found on PATH as python3.14.
# The wheel digests in python-requirements.txt are for this series; another
# one fails their check.
PYTHON_VERSION=3.14
PYARROW_VERSION=25.0.1
DUCKDB_VERSION=1.5.5

# parquet-rs is pinned by tools/peers/parquet-rs/Cargo.lock.
PARQUET_RS_VERSION=60.2.0

# The Zig release that zparq is built with. bench/ warns when another one builds it.
ZIG_VERSION=0.16.0

ZIG_PARQUET_VERSION=0.3.0
ZIG_PARQUET_COMMIT=c5e0fdffdd471bc8ecb6262e7a87ade597b384e0
ZIG_PARQUET_SOURCE="https://github.com/akeating/zig-parquet/archive/$ZIG_PARQUET_COMMIT.tar.gz"
ZIG_PARQUET_SHA256=2809f202f7eed7096ceb04398bbd5d8282e985a3feb42471343989458a02b701
# The Zig release that builds zig-parquet and its adapter. Another release fails the build.
ZIG_PARQUET_ZIG_VERSION=0.17.1

# The conformance corpus: Apache's shared Parquet test files.
PARQUET_TESTING_COMMIT=dd09f3582a7aa86ad6cc6d8445972c845b7b9698
PARQUET_TESTING_SOURCE="https://github.com/apache/parquet-testing/archive/$PARQUET_TESTING_COMMIT.tar.gz"
PARQUET_TESTING_SHA256=309a7f3e060ce68a7335197f8e436adbc59a41f39e73e7ce2788fbb87eeae9c6

# ClickHouse's local mode, from the release binary of an LTS line. The tarball's
# published SHA-512 was checked against this download; the pin is its SHA-256.
CLICKHOUSE_VERSION=26.8.46.6
CLICKHOUSE_SOURCE="https://github.com/ClickHouse/ClickHouse/releases/download/v$CLICKHOUSE_VERSION-lts/clickhouse-common-static-$CLICKHOUSE_VERSION-amd64.tgz"
CLICKHOUSE_SHA256=412238232ed780fb667ceb66f896dc0d56bee30ddd3c7cf64150623a627e63bd

# Coverage of the unit tests. kcov builds against the system's libdw; the
# headers come from the matching Fedora package, extracted, not installed.
KCOV_VERSION=43
KCOV_SOURCE="https://github.com/SimonKagstrom/kcov/archive/refs/tags/v$KCOV_VERSION.tar.gz"
KCOV_SHA256=4cbba86af11f72de0c7514e09d59c7927ed25df7cebdad087f6d3623213b95bf
KCOV_ELFUTILS_RPMS=(
  elfutils-devel-0.197-1.fc44.x86_64
  elfutils-libelf-devel-0.197-1.fc44.x86_64
)

# The codec libraries of Fedora for ARM64, and the C library that they run with. The versions are
# those of the release repository, which keeps them.
ARM64_RPMS=(
  brotli-devel-1.2.1-1.fc45.aarch64
  glibc-2.44-1.fc45.aarch64
  libbrotli-1.2.1-1.fc45.aarch64
  libdeflate-1.26-1.fc45.aarch64
  libdeflate-devel-1.26-1.fc45.aarch64
  libzstd-1.5.7-6.fc45.aarch64
  libzstd-devel-1.5.7-6.fc45.aarch64
  lz4-devel-1.10.0-5.fc45.aarch64
  lz4-libs-1.10.0-5.fc45.aarch64
)

# The real-world corpus (its files, pins, and tiers) is tools/peers/real-data/corpus.tsv.
