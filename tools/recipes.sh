# shellcheck shell=bash
# One recipe per peer: its version, the peers it needs, the programs it
# publishes in tools/bin, how it builds into PREFIX, and the smoke check that
# must pass before it is published. A recipe builds only inside PREFIX and the
# work directory it is given; it never writes into tools/peers/.
#
# Function names: recipe_<peer>_{version,depends,programs,adapter,pins,build,smoke},
# with dashes in the peer name written as underscores.

PEERS=(python parquet-rs arrow-cpp arrow-cpp-zig parquet-glib zig-parquet parquet-testing kcov)

recipe_fn() { printf 'recipe_%s_%s' "${1//-/_}" "$2"; }
recipe() { local fn; fn=$(recipe_fn "$1" "$2"); shift 2; "$fn" "$@"; }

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

# Every scanner passes the hand-worked reductions of tools/peers/smoke.py.
smoke_scanner() {
  local work=$1 name=$2 command=$3
  "$(peer_python)" -B "$PEERS_DIR/smoke.py" --fixture-dir "$work/smoke-$name" --scanner "$name" "$command" >"$work/smoke-$name.log" 2>&1 \
    || { cat -- "$work/smoke-$name.log" >&2; return 1; }
}

# --- python: PyArrow and DuckDB, the reference readers and fixture writers.
recipe_python_version() { printf 'pyarrow %s, duckdb %s' "$PYARROW_VERSION" "$DUCKDB_VERSION"; }
recipe_python_depends() { :; }
recipe_python_programs() { printf 'peer-python\n'; }
recipe_python_adapter() { printf 'py'; }
recipe_python_pins() { printf '%s\n' "$PYARROW_VERSION" "$DUCKDB_VERSION"; }
recipe_python_build() {
  local prefix=$1
  require python3
  python3 -m venv "$prefix/venv"
  PIP_CACHE_DIR="$SOURCES_DIR/pip" "$prefix/venv/bin/python" -m pip install -q --disable-pip-version-check --no-input \
    "pyarrow==$PYARROW_VERSION" "duckdb==$DUCKDB_VERSION"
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
}

# --- parquet-rs: an independent decoder, the second value oracle.
recipe_parquet_rs_version() { printf '%s' "$PARQUET_RS_VERSION"; }
recipe_parquet_rs_depends() { printf 'python\n'; }
recipe_parquet_rs_programs() { printf 'parquet-rs-scan\nparquet-rs-dump\n'; }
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
  cp -- "$work/target/release/parquet-rs-scan" "$work/target/release/parquet-rs-dump" "$prefix/bin/"
}
recipe_parquet_rs_smoke() {
  local prefix=$1 work=$2 out
  smoke_scanner "$work" parquet-rs "$prefix/bin/parquet-rs-scan" || return 1
  out=$("$prefix/bin/parquet-rs-dump" "$ROOT_DIR/tests/data/flat_plain.parquet") || return 1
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
recipe_arrow_cpp_programs() { printf 'arrow-cpp-scan\narrow-cpp-batches\narrow-cpp-rewrite\n'; }
recipe_arrow_cpp_adapter() { printf 'arrow-cpp'; }
recipe_arrow_cpp_pins() { printf '%s\n' "$PYARROW_VERSION"; g++ --version | head -1; }
recipe_arrow_cpp_build() {
  local prefix=$1 pyarrow source output
  require g++
  pyarrow=$(pyarrow_dir)
  mkdir -p -- "$prefix/bin"
  for source in scan:arrow-cpp-scan arrow_scan:arrow-cpp-batches rewrite:arrow-cpp-rewrite; do
    output=${source#*:}
    g++ -O3 -std=c++20 -DNDEBUG -I"$pyarrow/include" "$PEERS_DIR/arrow-cpp/${source%%:*}.cpp" -o "$prefix/bin/$output" \
      -L"$pyarrow" -l:libparquet.so.2500 -l:libarrow.so.2500 -Wl,-rpath,"$pyarrow" -pthread
  done
}
recipe_arrow_cpp_smoke() {
  local prefix=$1 work=$2
  smoke_scanner "$work" arrow-cpp "$prefix/bin/arrow-cpp-scan"
}

# --- arrow-cpp-zig: the same libparquet column reader driven from Zig.
recipe_arrow_cpp_zig_version() { printf 'libparquet %s' "$PYARROW_VERSION"; }
recipe_arrow_cpp_zig_depends() { printf 'python\n'; }
recipe_arrow_cpp_zig_programs() { printf 'arrow-cpp-zig-scan\n'; }
recipe_arrow_cpp_zig_adapter() { printf 'arrow-cpp-zig'; }
recipe_arrow_cpp_zig_pins() { printf '%s\n' "$PYARROW_VERSION"; zig version; g++ --version | head -1; }
recipe_arrow_cpp_zig_build() {
  local prefix=$1 work=$2
  require zig g++
  copy_adapter arrow-cpp-zig "$work/adapter"
  (cd -- "$work/adapter" && zig build -j"$JOBS" -Doptimize=ReleaseFast -Dpyarrow="$(pyarrow_dir)" --prefix "$prefix" --cache-dir "$work/zig-cache")
}
recipe_arrow_cpp_zig_smoke() {
  local prefix=$1 work=$2
  smoke_scanner "$work" arrow-cpp-zig "$prefix/bin/arrow-cpp-zig-scan"
}

# --- parquet-glib: Arrow 23's C API from Fedora packages.
recipe_parquet_glib_version() { printf '%s' "$PARQUET_GLIB_VERSION"; }
recipe_parquet_glib_depends() { printf 'python\n'; }
recipe_parquet_glib_programs() { printf 'parquet-glib-scan\n'; }
recipe_parquet_glib_adapter() { printf 'parquet-glib'; }
recipe_parquet_glib_pins() { printf '%s\n' "${PARQUET_GLIB_RPMS[@]}"; gcc --version | head -1; }
recipe_parquet_glib_build() {
  local prefix=$1 usr
  local -a rpms
  require gcc pkg-config
  mapfile -t rpms < <(fetch_rpms "${PARQUET_GLIB_RPMS[@]}")
  extract_rpms "$prefix" "${rpms[@]}"
  usr="$prefix/usr"
  mkdir -p -- "$prefix/bin"
  # An RPATH, not a RUNPATH: Arrow's own libraries resolve from the same directory.
  # shellcheck disable=SC2046
  gcc -O3 -std=c11 -I"$usr/include" $(pkg-config --cflags gobject-2.0) "$PEERS_DIR/parquet-glib/scan.c" -o "$prefix/bin/parquet-glib-scan" \
    -L"$usr/lib64" -l:libparquet-glib.so.2300 -l:libarrow-glib.so.2300 -l:libarrow_acero.so.2300 -l:libarrow_compute.so.2300 \
    -l:libparquet.so.2300 -l:libarrow.so.2300 $(pkg-config --libs gobject-2.0) -Wl,--disable-new-dtags,-rpath,"$usr/lib64" -pthread
}
recipe_parquet_glib_smoke() {
  local prefix=$1 work=$2
  smoke_scanner "$work" parquet-glib "$prefix/bin/parquet-glib-scan"
}

# --- zig-parquet: another Zig reader, with its pure-Zig and its C codecs.
recipe_zig_parquet_version() { printf '%s' "$ZIG_PARQUET_VERSION"; }
recipe_zig_parquet_depends() { printf 'python\n'; }
recipe_zig_parquet_programs() { printf 'zig-parquet-scan\nzig-parquet-c-scan\n'; }
recipe_zig_parquet_adapter() { printf 'zig-parquet'; }
recipe_zig_parquet_pins() { printf '%s\n' "$ZIG_PARQUET_SOURCE" "$ZIG_PARQUET_SHA256"; zig version; }
recipe_zig_parquet_build() {
  local prefix=$1 work=$2 archive codecs
  require zig tar
  archive=$(fetch "$ZIG_PARQUET_SOURCE" "$ZIG_PARQUET_SHA256" "zig-parquet-$ZIG_PARQUET_COMMIT.tar.gz")
  mkdir -p -- "$work/zig-parquet-src"
  tar -xzf "$archive" -C "$work/zig-parquet-src" --strip-components=1
  copy_adapter zig-parquet "$work/adapter"
  mkdir -p -- "$prefix/bin"
  for codecs in zig-only c-only; do
    (cd -- "$work/adapter" && zig build -j"$JOBS" -Doptimize=ReleaseFast -Dcodecs="$codecs" --prefix "$work/out-$codecs" --cache-dir "$work/zig-cache")
  done
  cp -- "$work/out-zig-only/bin/zig-parquet-scan" "$prefix/bin/zig-parquet-scan"
  cp -- "$work/out-c-only/bin/zig-parquet-scan" "$prefix/bin/zig-parquet-c-scan"
}
recipe_zig_parquet_smoke() {
  local prefix=$1 work=$2
  smoke_scanner "$work" zig-parquet "$prefix/bin/zig-parquet-scan" && smoke_scanner "$work" zig-parquet-c "$prefix/bin/zig-parquet-c-scan"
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
recipe_kcov_pins() { printf '%s\n' "$KCOV_SOURCE" "$KCOV_SHA256" "${KCOV_ELFUTILS_RPMS[@]}"; g++ --version | head -1; cmake --version | head -1; }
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
