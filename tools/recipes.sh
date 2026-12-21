# shellcheck shell=bash
# One recipe per peer: its version, the peers it needs, the programs it
# publishes in tools/bin, how it builds into PREFIX, and the smoke check that
# must pass before it is published. A recipe builds only inside PREFIX and the
# work directory it is given; it never writes into tools/peers/.
#
# Function names: recipe_<peer>_{version,depends,programs,adapter,pins,build,smoke},
# with dashes in the peer name written as underscores.

PEERS=(python check-python parquet-rs arrow-cpp zig-parquet clickhouse parquet-testing kcov arm64 real-data)

recipe_fn() { printf 'recipe_%s_%s' "${1//-/_}" "$2"; }
recipe() { local fn; fn=$(recipe_fn "$1" "$2"); shift 2; "$fn" "$@"; }
# Peers that only the smoke check runs. They are built first but are not part of the identity.
check_depends_of() { local fn; fn=$(recipe_fn "$1" check_depends); if declare -F "$fn" >/dev/null; then "$fn"; fi; }

peer_python() { printf '%s/bin/peer-python' "$(installed_prefix python)"; }

copy_adapter() {
  local name=$1 destination=$2 file
  mkdir -p -- "$destination"
  while IFS= read -r file; do
    mkdir -p -- "$destination/$(dirname -- "$file")"
    cp -p -- "$PEERS_DIR/$name/$file" "$destination/$file"
  done < <(adapter_files "$name")
}

pyarrow_dir() { "$(peer_python)" -c 'import pathlib, pyarrow; print(pathlib.Path(pyarrow.__file__).resolve().parent)'; }

# Runs tools/peers/stream_smoke.py with PYTHON: each --stream NAME COMMAND must
# print the digests PyArrow gives for the same file (tools/peers/stream_smoke.py).
stream_smoke_run() {
  local python=$1 work=$2 name=$3
  shift 3
  "$python" -B "$PEERS_DIR/stream_smoke.py" --fixture-dir "$work/stream-$name" "$@" >"$work/stream-$name.log" 2>&1 \
    || { cat -- "$work/stream-$name.log" >&2; return 1; }
}

# --- python: PyArrow and DuckDB, the reference readers and fixture writers.
recipe_python_version() { printf 'pyarrow %s, duckdb %s' "$PYARROW_VERSION" "$DUCKDB_VERSION"; }
recipe_python_depends() { :; }
recipe_python_programs() { printf 'peer-python\n'; }
# The stream adapters in peers/py run from the source tree, and are no input of a build.
recipe_python_adapter() { :; }
recipe_python_pins() { printf '%s\n' "$PYARROW_VERSION" "$DUCKDB_VERSION"; "python$PYTHON_VERSION" --version; cat -- "$TOOLS_DIR/python-requirements.txt"; }
recipe_python_build() {
  local prefix=$1 python=python$PYTHON_VERSION
  require "$python"
  "$python" -m venv "$prefix/venv"
  PIP_CACHE_DIR="$SOURCES_DIR/pip" "$prefix/venv/bin/python" -m pip install -q --disable-pip-version-check --no-input \
    --require-hashes -r "$TOOLS_DIR/python-requirements.txt"
  mkdir -p -- "$prefix/bin"
  # A wrapper, not a link: Python finds its venv from the path it was started by.
  printf '#!/bin/sh\nexec "%s/venv/bin/python" "$@"\n' "$prefix" >"$prefix/bin/peer-python"
  chmod +x "$prefix/bin/peer-python"
}
recipe_python_smoke() {
  local prefix=$1 work=$2
  "$prefix/bin/peer-python" -B - "$PYARROW_VERSION" "$DUCKDB_VERSION" "$work/python.parquet" <<'EOF'
import sys
import duckdb, pyarrow as pa, pyarrow.parquet as pq
want_arrow, want_duckdb, path = sys.argv[1:]
assert pa.__version__ == want_arrow, pa.__version__
assert duckdb.__version__ == want_duckdb, duckdb.__version__
pq.write_table(pa.table({"x": [1, None, 3]}), path)
assert duckdb.sql(f"select count(x), sum(x) from '{path}'").fetchone() == (2, 4)
EOF
  # The stream adapters of the real-data peers: PyArrow, DuckDB, Polars, and DataFusion, as Arrow batches.
  stream_smoke_run "$prefix/bin/peer-python" "$work" python-streams \
    --stream pyarrow "$prefix/bin/peer-python $PEERS_DIR/py/pyarrow_stream.py" \
    --stream duckdb "$prefix/bin/peer-python $PEERS_DIR/py/duckdb_stream.py" \
    --stream polars "$prefix/bin/peer-python $PEERS_DIR/py/polars_stream.py" \
    --stream datafusion "$prefix/bin/peer-python $PEERS_DIR/py/datafusion_stream.py"
}

# --- check-python: newer releases of the same libraries, for the checks alone. The generated files
# and the benchmarks keep those of `python`, on which their digests and numbers depend.
recipe_check_python_version() { sed -n 's/^\(pyarrow\|duckdb\|polars\|datafusion\)==\([^ ]*\).*/\1 \2/p' "$TOOLS_DIR/check-requirements.txt" | paste -sd ' '; }
recipe_check_python_depends() { :; }
recipe_check_python_programs() { printf 'check-python\n'; }
recipe_check_python_adapter() { :; }
recipe_check_python_pins() { "python$PYTHON_VERSION" --version; cat -- "$TOOLS_DIR/check-requirements.txt"; }
recipe_check_python_build() {
  local prefix=$1 python=python$PYTHON_VERSION
  require "$python"
  "$python" -m venv "$prefix/venv"
  PIP_CACHE_DIR="$SOURCES_DIR/pip" "$prefix/venv/bin/python" -m pip install -q --disable-pip-version-check --no-input \
    --require-hashes -r "$TOOLS_DIR/check-requirements.txt"
  mkdir -p -- "$prefix/bin"
  printf '#!/bin/sh\nexec "%s/venv/bin/python" "$@"\n' "$prefix" >"$prefix/bin/check-python"
  chmod +x "$prefix/bin/check-python"
}
recipe_check_python_smoke() {
  local prefix=$1 work=$2
  "$prefix/bin/check-python" -B - "$work/check-python.parquet" <<'EOF'
import sys
import duckdb, polars as pl, pyarrow as pa, pyarrow.parquet as pq
pq.write_table(pa.table({"x": [1, None, 3]}), sys.argv[1])
assert duckdb.execute(f"select count(x), sum(x) from '{sys.argv[1]}'").fetchone() == (2, 4)
assert pl.read_parquet(sys.argv[1])["x"].to_list() == [1, None, 3]
EOF
}

# --- parquet-rs: an independent decoder, the second value oracle.
recipe_parquet_rs_version() { printf '%s' "$PARQUET_RS_VERSION"; }
recipe_parquet_rs_depends() { :; }
recipe_parquet_rs_check_depends() { printf 'python\n'; }
recipe_parquet_rs_programs() { printf 'parquet-rs-dump\nparquet-rs-stream\nparquet-rs-table\n'; }
recipe_parquet_rs_adapter() { printf 'parquet-rs'; }
recipe_parquet_rs_pins() { printf '%s\n' "$PARQUET_RS_VERSION"; rustc --version; }
recipe_parquet_rs_build() {
  local prefix=$1 work=$2
  require cargo
  grep -Fq "name = \"parquet\""$'\n'"version = \"$PARQUET_RS_VERSION\"" "$PEERS_DIR/parquet-rs/Cargo.lock" \
    || fail "tools/peers/parquet-rs/Cargo.lock does not pin parquet $PARQUET_RS_VERSION"
  copy_adapter parquet-rs "$work/adapter"
  (cd -- "$work/adapter" && CARGO_TARGET_DIR="$work/target" cargo build -q --release --locked -j "$JOBS")
  mkdir -p -- "$prefix/bin"
  cp -- "$work/target/release/parquet-rs-dump" "$work/target/release/parquet-rs-stream" "$work/target/release/parquet-rs-table" "$prefix/bin/"
}
recipe_parquet_rs_smoke() {
  local prefix=$1 work=$2 out
  stream_smoke_run "$(peer_python)" "$work" parquet-rs --stream parquet-rs "$prefix/bin/parquet-rs-stream" || return 1
  # The fixture is written here, so the check reads nothing from the source tree: eight plain-encoded INT32 values.
  "$(peer_python)" -B -c '
import sys
import pyarrow as pa, pyarrow.parquet as pq
pq.write_table(pa.table({"i32": pa.array([1, -2, 3, -4, 5, -6, 7, -8], pa.int32())}), sys.argv[1], compression="NONE", use_dictionary=False)
' "$work/i32_plain.parquet" || return 1
  out=$("$prefix/bin/parquet-rs-dump" "$work/i32_plain.parquet") || return 1
  "$(peer_python)" -B -c '
import json, sys
columns = {tuple(c["path"]): c for c in map(json.loads, sys.stdin.read().splitlines())}
i32 = columns[("i32",)]
assert i32["physical"] == 1 and i32["rows"] == 8, i32
assert i32["values"] == ["01000000", "feffffff", "03000000", "fcffffff", "05000000", "faffffff", "07000000", "f8ffffff"], i32
' <<<"$out" || return 1
  printf 'not parquet' >"$work/broken.parquet"
  ! "$prefix/bin/parquet-rs-dump" "$work/broken.parquet" >/dev/null 2>&1
}

# --- arrow-cpp: Apache Arrow C++ libparquet from the PyArrow wheel.
recipe_arrow_cpp_version() { printf 'libparquet %s' "$PYARROW_VERSION"; }
recipe_arrow_cpp_depends() { printf 'python\n'; }
recipe_arrow_cpp_programs() { printf 'arrow-cpp-stream\n'; }
recipe_arrow_cpp_adapter() { printf 'arrow-cpp'; }
recipe_arrow_cpp_pins() { printf '%s\n' "$PYARROW_VERSION"; g++ --version | head -1; }
recipe_arrow_cpp_build() {
  local prefix=$1 pyarrow
  require g++
  pyarrow=$(pyarrow_dir)
  mkdir -p -- "$prefix/bin"
  g++ -O3 -std=c++20 -DNDEBUG -I"$pyarrow/include" "$PEERS_DIR/arrow-cpp/stream.cpp" -o "$prefix/bin/arrow-cpp-stream" \
    -L"$pyarrow" -l:libparquet.so.2500 -l:libarrow.so.2500 -Wl,-rpath,"$pyarrow" -pthread
}
recipe_arrow_cpp_smoke() {
  local prefix=$1 work=$2
  stream_smoke_run "$(peer_python)" "$work" arrow-cpp --stream arrow-cpp "$prefix/bin/arrow-cpp-stream"
}

# --- zig-parquet: another Zig reader, with its C codecs, which it names for the most speed.
recipe_zig_parquet_version() { printf '%s' "$ZIG_PARQUET_VERSION"; }
recipe_zig_parquet_depends() { :; }
recipe_zig_parquet_check_depends() { printf 'python\n'; }
recipe_zig_parquet_programs() { printf 'zig-parquet-stream\n'; }
recipe_zig_parquet_adapter() { printf 'zig-parquet'; }
# ZIG_PARQUET_ZIG names the compiler that builds it; by default the first of `zig`
# and `zigXYY` (for example `zig017`) on PATH whose version is the pinned release.
# The build refuses any compiler but the pinned release, so the identity names
# that release rather than whichever compiler the shell finds.
recipe_zig_parquet_pins() { printf '%s\n' "$ZIG_PARQUET_SOURCE" "$ZIG_PARQUET_SHA256" "zig $ZIG_PARQUET_ZIG_VERSION" "$ZIG_PARQUET_ZIG_VERSION"; }
zig_parquet_zig() {
  local release=$ZIG_PARQUET_ZIG_VERSION candidate minor
  [[ -n ${ZIG_PARQUET_ZIG:-} ]] && { printf '%s' "$ZIG_PARQUET_ZIG"; return; }
  minor=${release#*.}; minor=${minor%%.*}
  for candidate in zig "zig0$minor"; do
    command -v "$candidate" >/dev/null 2>&1 && [[ $("$candidate" version 2>/dev/null) == "$release" ]] && { printf '%s' "$candidate"; return; }
  done
  printf 'zig'
}
recipe_zig_parquet_build() {
  local prefix=$1 work=$2 archive zig_bin
  zig_bin=$(zig_parquet_zig)
  require "$zig_bin" tar
  [[ $("$zig_bin" version) == "$ZIG_PARQUET_ZIG_VERSION" ]] || fail "zig-parquet builds with zig $ZIG_PARQUET_ZIG_VERSION; $zig_bin is $("$zig_bin" version)"
  archive=$(fetch "$ZIG_PARQUET_SOURCE" "$ZIG_PARQUET_SHA256" "zig-parquet-$ZIG_PARQUET_COMMIT.tar.gz")
  mkdir -p -- "$work/zig-parquet-src"
  # The build reads only the package's zig-parquet directory; the test corpora and the CLI stay in the archive.
  tar -xzf "$archive" -C "$work/zig-parquet-src" --strip-components=1 --wildcards 'zig-parquet-*/zig-parquet/*'
  copy_adapter zig-parquet "$work/adapter"
  mkdir -p -- "$prefix/bin"
  (cd -- "$work/adapter" && "$zig_bin" build -j"$JOBS" -Doptimize=ReleaseFast --prefix "$work/out" --cache-dir "$work/zig-cache")
  cp -- "$work/out/bin/zig-parquet-stream" "$prefix/bin/"
}
recipe_zig_parquet_smoke() {
  local prefix=$1 work=$2
  stream_smoke_run "$(peer_python)" "$work" zig-parquet --stream zig-parquet "$prefix/bin/zig-parquet-stream" --without small  # it fills 16-bit arrays with 32-bit values
}

# --- clickhouse: clickhouse-local, from the pinned release binary. The binary
# chooses its mode from the name it was started under, so the published
# program is a link named clickhouse-local.
recipe_clickhouse_version() { printf '%s' "$CLICKHOUSE_VERSION"; }
recipe_clickhouse_depends() { :; }
recipe_clickhouse_check_depends() { printf 'python\n'; }
recipe_clickhouse_programs() { printf 'clickhouse-local\n'; }
recipe_clickhouse_adapter() { :; }
recipe_clickhouse_pins() { printf '%s\n' "$CLICKHOUSE_SOURCE" "$CLICKHOUSE_SHA256"; }
recipe_clickhouse_build() {
  local prefix=$1 archive
  require tar
  archive=$(fetch "$CLICKHOUSE_SOURCE" "$CLICKHOUSE_SHA256" "clickhouse-common-static-$CLICKHOUSE_VERSION-amd64.tgz") || return 1
  mkdir -p -- "$prefix/bin"
  tar -xzf "$archive" -C "$prefix/bin" --strip-components=3 "clickhouse-common-static-$CLICKHOUSE_VERSION/usr/bin/clickhouse" || return 1
  ln -s -- clickhouse "$prefix/bin/clickhouse-local"
}
recipe_clickhouse_smoke() {
  local prefix=$1 work=$2 path answer
  path="$work/clickhouse-smoke.parquet"
  "$(peer_python)" -B -c '
import sys
import pyarrow as pa, pyarrow.parquet as pq
pq.write_table(pa.table({"x": [1, None, 3]}), sys.argv[1])
' "$path" || return 1
  answer=$("$prefix/bin/clickhouse-local" --query "SELECT count(), sum(x) FROM file('$path', Parquet)") || return 1
  [[ $answer == $'3\t4' ]] || { printf 'clickhouse-local answered %q\n' "$answer" >&2; return 1; }
  stream_smoke_run "$(peer_python)" "$work" clickhouse \
    --stream clickhouse "$(peer_python) $PEERS_DIR/py/clickhouse_stream.py --clickhouse $prefix/bin/clickhouse-local"
}

# --- parquet-testing: the conformance corpus; it publishes no program.
recipe_parquet_testing_version() { printf '%s' "${PARQUET_TESTING_COMMIT:0:12}"; }
recipe_parquet_testing_depends() { :; }
recipe_parquet_testing_programs() { :; }
recipe_parquet_testing_adapter() { :; }
recipe_parquet_testing_pins() { printf '%s\n' "$PARQUET_TESTING_SOURCE" "$PARQUET_TESTING_SHA256"; }
recipe_parquet_testing_build() {
  local prefix=$1 archive
  require tar
  archive=$(fetch "$PARQUET_TESTING_SOURCE" "$PARQUET_TESTING_SHA256" "parquet-testing-$PARQUET_TESTING_COMMIT.tar.gz")
  tar -xzf "$archive" -C "$prefix" --strip-components=1
}
recipe_parquet_testing_smoke() {
  local prefix=$1 count
  [[ -f $prefix/LICENSE.txt && -d $prefix/data && -d $prefix/bad_data ]] || return 1
  count=$(find "$prefix/data" "$prefix/bad_data" -name '*.parquet' | wc -l)
  (( count >= 100 ))
}

# --- kcov: line coverage of the unit tests. The headers come from the extracted
# devel packages; the libraries are the system's, of the same version.
recipe_kcov_version() { printf '%s' "$KCOV_VERSION"; }
recipe_kcov_depends() { :; }
recipe_kcov_programs() { printf 'kcov\n'; }
recipe_kcov_adapter() { :; }
recipe_kcov_pins() { printf '%s\n' "$KCOV_SOURCE" "$KCOV_SHA256" "${KCOV_ELFUTILS_RPMS[@]}"; rpm -q --qf '%{NEVRA}\n' elfutils-libs; g++ --version | head -1; cmake --version | head -1; }
recipe_kcov_build() {
  local prefix=$1 work=$2 archive
  local -a rpms
  require cmake make g++ tar
  archive=$(fetch "$KCOV_SOURCE" "$KCOV_SHA256" "kcov-v$KCOV_VERSION.tar.gz")
  mapfile -t rpms < <(fetch_rpms "${KCOV_ELFUTILS_RPMS[@]}")
  extract_rpms "$work/elfutils" "${rpms[@]}"
  mkdir -p -- "$work/src" "$work/build"
  tar -xzf "$archive" -C "$work/src" --strip-components=1
  (cd -- "$work/build" && cmake -S "$work/src" -B . -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$prefix" \
    -DDWARF_INCLUDE_DIR="$work/elfutils/usr/include" -DLIBDW_INCLUDE_DIR="$work/elfutils/usr/include" \
    -DLIBDW_LIBRARY=/usr/lib64/libdw.so.1 -DLIBELF_INCLUDE_DIR="$work/elfutils/usr/include" \
    -DLIBELF_LIBRARY=/usr/lib64/libelf.so.1 >"$work/cmake.log" 2>&1 \
    && make -j"$JOBS" >"$work/make.log" 2>&1 && make install >>"$work/make.log" 2>&1) \
    || { tail -40 "$work/cmake.log" "$work/make.log" >&2 2>/dev/null; return 1; }
}
recipe_kcov_smoke() {
  local prefix=$1 work=$2
  [[ $("$prefix/bin/kcov" --version) == "kcov $KCOV_VERSION" ]] || return 1
  printf 'int f(int x) { return x ? 1 : 2; }\nint main(void) { return f(1) - 1; }\n' >"$work/cov.c"
  gcc -g -O0 "$work/cov.c" -o "$work/cov" || return 1
  "$prefix/bin/kcov" --include-path="$work" "$work/kcov-out" "$work/cov" >/dev/null 2>&1 || return 1
  compgen -G "$work/kcov-out/cov.*/coverage.json" >/dev/null
}

# --- arm64: the libraries that zparq links, for ARM64, and `arm64-run`, which runs a program of that
# processor with them under QEMU. The installation is the search prefix of a build.
recipe_arm64_version() { printf 'fedora %s' "$(sed 's/.*\.fc\([0-9]*\)\..*/\1/' <<<"${ARM64_RPMS[0]}")"; }
recipe_arm64_depends() { :; }
recipe_arm64_programs() { printf 'arm64-run\n'; }
recipe_arm64_adapter() { :; }
recipe_arm64_pins() { printf '%s\n' "${ARM64_RPMS[@]}"; }
recipe_arm64_build() {
  local prefix=$1
  local -a rpms
  mapfile -t rpms < <(fetch_rpms "${ARM64_RPMS[@]}")
  (( ${#rpms[@]} == ${#ARM64_RPMS[@]} )) || return 1
  extract_rpms "$prefix/root" "${rpms[@]}"
  ln -s usr/lib "$prefix/root/lib"
  ln -s usr/lib64 "$prefix/root/lib64"
  ln -s root/usr/lib64 "$prefix/lib"
  ln -s root/usr/include "$prefix/include"
  mkdir -p -- "$prefix/bin"
  printf '#!/bin/sh\nexec qemu-aarch64-static -L "%s/root" "$@"\n' "$prefix" >"$prefix/bin/arm64-run"
  chmod +x "$prefix/bin/arm64-run"
}
recipe_arm64_smoke() {
  local prefix=$1 library
  require qemu-aarch64-static
  for library in libzstd.so.1 libbrotlidec.so.1 libbrotlienc.so.1 libdeflate.so.0 liblz4.so.1; do
    "$prefix/bin/arm64-run" "$prefix/root/lib/ld-linux-aarch64.so.1" --list "$prefix/lib/$library" >/dev/null || return 1
  done
}

# --- real-data: the real-world corpus for validation's real stages and the
# benchmarks. Nothing is published in tools/bin. Downloads stay in sources/; the
# installation links them, holds the generated files, and checks every file's
# SHA-256 against corpus.tsv.
recipe_real_data_version() { printf 'real-world corpus'; }
recipe_real_data_depends() { printf 'python\n'; }
recipe_real_data_programs() { :; }
recipe_real_data_adapter() { printf 'real-data'; }
recipe_real_data_pins() { real_corpus_rows; }
real_corpus_rows() { awk -F'\t' '!/^#/ && $1 != "file"' "$PEERS_DIR/real-data/corpus.tsv"; }
recipe_real_data_build() {
  local prefix=$1 work=$2 file source sha cached key found digest
  local -a keys=()
  cp -- "$PEERS_DIR/real-data/corpus.tsv" "$prefix/corpus.tsv"
  local -A seen=()
  while IFS=$'\t' read -r file source sha _; do
    case $source in
      https://*)
        cached=$(fetch "$source" "$sha" "$file") || return 1
        ln -sf -- "$cached" "$prefix/$file"
        ;;
      generated:*)
        key=${source#generated:}
        if [[ -z ${seen[$key]:-} ]]; then seen[$key]=1; keys+=("$key"); fi
        ;;
    esac
  done < <(real_corpus_rows)
  mkdir -p -- "$work/generated"
  "$(peer_python)" -I -B "$PEERS_DIR/real-data/corpus.py" "$work/generated" "${keys[@]}" >&2 || return 1
  "$(peer_python)" -I -B "$PEERS_DIR/real-data/make_long.py" "$prefix/hits_1.parquet" "$work/hits_1x6.parquet" 6 || return 1
  while IFS=$'\t' read -r file source sha _; do
    case $source in
      generated:*) found=$work/generated/$file ;;
      derived:*) found=$work/hits_1x6.parquet ;;
      *) continue ;;
    esac
    [[ -f $found ]] || { printf 'not written: %s\n' "$file" >&2; return 1; }
    digest=$(sha256sum -- "$found" | cut -d' ' -f1)
    [[ $digest == "$sha" ]] || { printf 'digest mismatch for %s (pinned %s, written %s)\n' "$file" "$sha" "$digest" >&2; return 1; }
    mv -- "$found" "$prefix/$file"
  done < <(real_corpus_rows)
}
recipe_real_data_smoke() {
  local prefix=$1 work=$2
  [[ -f $prefix/corpus.tsv ]] || return 1
  "$(peer_python)" -I -B "$PEERS_DIR/real-data/shape.py" "$prefix" "$PEERS_DIR/real-data/corpus.tsv"
}
