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
PARQUET_RS_VERSION=57.3.1

# The Zig release that zparq is built with. bench/ warns when another one builds it.
ZIG_VERSION=0.16.0

ZIG_PARQUET_VERSION=0.3.0
ZIG_PARQUET_COMMIT=c5e0fdffdd471bc8ecb6262e7a87ade597b384e0
ZIG_PARQUET_SOURCE="https://github.com/akeating/zig-parquet/archive/$ZIG_PARQUET_COMMIT.tar.gz"
ZIG_PARQUET_SHA256=2809f202f7eed7096ceb04398bbd5d8282e985a3feb42471343989458a02b701
# The Zig release that builds zig-parquet and its adapter. Another release fails the build.
ZIG_PARQUET_ZIG_VERSION=0.17.1

PARQUET_GLIB_VERSION=23.0.1
PARQUET_GLIB_RPMS=(
  libarrow-23.0.1-1.fc44.x86_64
  parquet-libs-23.0.1-1.fc44.x86_64
  parquet-libs-devel-23.0.1-1.fc44.x86_64
  libarrow-glib-libs-23.0.1-1.fc44.x86_64
  libarrow-glib-devel-23.0.1-1.fc44.x86_64
  parquet-glib-libs-23.0.1-1.fc44.x86_64
  parquet-glib-devel-23.0.1-1.fc44.x86_64
  libarrow-acero-libs-23.0.1-1.fc44.x86_64
  libarrow-compute-libs-23.0.1-1.fc44.x86_64
  liborc2-2.2.2-2.fc44.x86_64
  thrift-0.20.0-9.fc44.x86_64
  protobuf-3.19.6-20.fc44.x86_64
  utf8proc-2.11.3-2.fc44.x86_64
)

# The conformance corpus: Apache's shared Parquet test files.
PARQUET_TESTING_COMMIT=0e00127a431f83388d38eebb22cf644d06e86a15
PARQUET_TESTING_SOURCE="https://github.com/apache/parquet-testing/archive/$PARQUET_TESTING_COMMIT.tar.gz"
PARQUET_TESTING_SHA256=f7bebef4e76db1cd2ac0ef56f848450a719c36956af6d85d5b055a0fa150cb63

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

# The real-world corpus (its files, pins, and tiers) is tools/peers/real-data/corpus.tsv.
