#!/usr/bin/env bash
# Checks tools/install.sh itself against a throwaway installation root, with
# the parquet-testing peer, whose archive is already in the source cache:
# missing peers, installation, reuse, a tampered receipt, a corrupted download,
# a failing smoke step, what changes an identity, and usage errors. Nothing outside
# the throwaway root is touched.
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
# shellcheck source=tools/common.sh
source "$root/tools/common.sh"
# shellcheck source=tools/versions.sh
source "$root/tools/versions.sh"

archive="$root/tools/.local/sources/parquet-testing-$PARQUET_TESTING_COMMIT.tar.gz"
[[ -f $archive ]] || { echo "unavailable: $archive is not cached; run: bash tools/install.sh build parquet-testing"; exit 3; }
work_create tools-test scratch
# Builds that fail on purpose keep their work directories; every installer run
# below puts them under the scratch root, which is removed at the end.
mkdir -p "$scratch/work"
export ZPARQ_WORK_ROOT="$scratch/work"
failures=0
check() {
  local name=$1
  shift
  if "$@"; then printf 'pass\t%s\n' "$name"; return; fi
  printf 'FAIL\t%s\n' "$name"
  # What the last installer run said, since its folder goes with the scratch root.
  tail -n 6 -- "$scratch/out" 2>/dev/null | sed 's/^/    /'
  failures=$((failures + 1))
}
install() { ZPARQ_TOOLS_LOCAL="$scratch/$1/local" ZPARQ_TOOLS_BIN="$scratch/$1/bin" bash "$root/tools/install.sh" "${@:2}"; }
seed() { mkdir -p "$scratch/$1/local/sources" && cp -- "$archive" "$scratch/$1/local/sources/"; }

seed a
export -f install; export scratch root
check 'status lists every peer as missing' bash -c '[[ $(install a status | grep -c " missing ") -eq 10 ]]'
check 'check reports a missing peer and fails' bash -c '! install a check parquet-testing >"$scratch/out" 2>&1 && grep -q missing "$scratch/out"'
check 'build installs and publishes the peer' bash -c 'install a build parquet-testing 2>"$scratch/out" && grep -q installed "$scratch/out"'
check 'check passes after a build' bash -c 'install a check parquet-testing | grep -q "^parquet-testing *pass"'
check 'an unchanged build is reused' bash -c 'install a build parquet-testing 2>"$scratch/out" && grep -q reused "$scratch/out"'
prefix=$(realpath "$scratch/a/local/installs/parquet-testing/current")
sed -i 's/^identity\t.*/identity\ttampered/' "$prefix/receipt.tsv"
check 'a tampered receipt reads as stale' bash -c '! install a check parquet-testing | grep -q pass && install a check parquet-testing | grep -q stale'
check 'build refuses to replace a mismatched installation' bash -c '! install a build parquet-testing 2>"$scratch/out" && grep -q "move it aside" "$scratch/out"'
check 'the mismatched installation is left in place' test -f "$prefix/receipt.tsv"

mkdir -p "$scratch/b/local/sources"
printf 'not the pinned archive' >"$scratch/b/local/sources/$(basename -- "$archive")"
check 'a corrupted download is refused' bash -c '! install b build parquet-testing 2>"$scratch/out" && grep -q "digest mismatch" "$scratch/out"'
check 'the corrupted file is left in place' test -s "$scratch/b/local/sources/$(basename -- "$archive")"

# A damaged installation: check runs the smoke step and fails it. A build of an
# unchanged identity trusts its receipt and reuses it, so check still fails after.
seed c
install c build parquet-testing 2>/dev/null
damaged=$(realpath "$scratch/c/local/installs/parquet-testing/current")
rm -- "$damaged/LICENSE.txt"
check 'check fails an installation whose smoke step fails' bash -c '! install c check parquet-testing >"$scratch/out" 2>&1 && grep -q "smoke check failed" "$scratch/out"'
check 'a reused damaged installation still fails check' bash -c 'install c build parquet-testing 2>"$scratch/out" && grep -q reused "$scratch/out" && ! install c check parquet-testing >/dev/null 2>&1'
rpm_pins_are_full_names() {
  local name
  for name in "${KCOV_ELFUTILS_RPMS[@]}"; do
    [[ $name =~ ^[a-z0-9_+.-]+-[^-]+-[^-]+\.[a-z0-9_]+$ ]] || { printf 'not pinned by version and release: %s\n' "$name" >&2; return 1; }
  done
}
check 'every Fedora package is pinned by name, version, release, and architecture' rpm_pins_are_full_names

python_wheels_are_hashed() {
  local file="$root/tools/python-requirements.txt" pins hashes
  grep -qxF "pyarrow==$PYARROW_VERSION \\" "$file" || return 1
  grep -qxF "duckdb==$DUCKDB_VERSION \\" "$file" || return 1
  pins=$(grep -c '^[A-Za-z0-9_.-]*==[^ ]* \\$' "$file")
  hashes=$(grep -c -- '--hash=sha256:[0-9a-f]\{64\}$' "$file")
  [[ $pins -ge 2 && $pins == "$hashes" ]]
}
check 'every python wheel is pinned by version and sha256' python_wheels_are_hashed

real_data_pins_are_hashed() {
  local corpus="$root/tools/peers/real-data/corpus.tsv" file source sha rest
  local count=0
  while IFS=$'\t' read -r file source sha rest; do
    [[ $file == '#'* || $file == file ]] && continue
    count=$((count + 1))
    [[ $source == https://* || $source == generated:* || $source == derived:* ]] || { printf 'unpinned source for %s\n' "$file" >&2; return 1; }
    [[ $sha =~ ^[0-9a-f]{64}$ ]] || { printf 'not a sha256 digest: %s\n' "$file" >&2; return 1; }
  done < "$corpus"
  (( count > 0 ))
}
check 'every real-data file is pinned by source and sha256' real_data_pins_are_hashed

# The smoke check of the stream adapters compares every digest with PyArrow's.
wrong_adapters_are_noticed() {
  local python="$root/tools/bin/peer-python" smoke="$root/tools/peers/stream_smoke.py" adapter="$root/tools/peers/py/pyarrow_stream.py"
  "$python" -B "$smoke" --fixture-dir "$scratch/right" --stream right "$python $adapter" >"$scratch/out" 2>&1 || return 1
  printf '#!/bin/sh\n"%s" "%s" "$@" | sed "s/\\(FIELD 1 .*\\)[0-9a-f]$/\\1x/"\n' "$python" "$adapter" >"$scratch/wrong.sh"
  ! "$python" -B "$smoke" --fixture-dir "$scratch/wrong" --stream wrong "sh $scratch/wrong.sh" >"$scratch/out" 2>&1 && grep -q "'amount' differs" "$scratch/out"
}
check 'a stream adapter that reads one value otherwise fails its smoke check' wrong_adapters_are_noticed

# A copy of the installer that can be edited without touching the tree.
copy_tools() {
  mkdir -p -- "$1/tools"
  cp -- "$root"/tools/*.sh "$root"/tools/python-requirements.txt "$1/tools/"
  cp -R -- "$root/tools/peers" "$1/tools/"
}
# The identity of one peer, computed by a shell that sources the installer at TOOLS_DIR.
identity_of() { bash -c 'source "$1/install.sh"; identity "$2"' _ "$1" "$2"; }
identities_follow_build_inputs() {
  local base="$scratch/id/tools" python arrow_cpp
  copy_tools "$scratch/id"
  python=$(identity_of "$base" python)
  arrow_cpp=$(identity_of "$base" arrow-cpp)
  printf '\n# edit\n' >>"$base/peers/py/duckdb_stream.py"
  printf '\n# edit\n' >>"$base/peers/stream_smoke.py"
  [[ $(identity_of "$base" python) == "$python" ]] || { echo 'an edit of a Python adapter changed the python identity' >&2; return 1; }
  [[ $(identity_of "$base" arrow-cpp) == "$arrow_cpp" ]] || { echo 'an edit of the smoke check changed the arrow-cpp identity' >&2; return 1; }
  printf '\n// edit\n' >>"$base/peers/arrow-cpp/stream.cpp"
  [[ $(identity_of "$base" arrow-cpp) != "$arrow_cpp" ]] || { echo 'an edit of its source left the arrow-cpp identity unchanged' >&2; return 1; }
}
check 'edits of scripts and smoke checks leave identities unchanged; those of a source change them' identities_follow_build_inputs

# pyarrow_dir is called by the arrow-cpp recipe alone, so editing it changes that identity and no other.
helper_edit_changes_its_users_only() {
  local base="$scratch/helper/tools" peer
  local -a peers=(python parquet-rs arrow-cpp zig-parquet parquet-testing kcov)
  local -A before=()
  copy_tools "$scratch/helper"
  for peer in "${peers[@]}"; do before[$peer]=$(identity_of "$base" "$peer"); done
  sed -i 's/^pyarrow_dir() { /pyarrow_dir() { : ; /' "$base/recipes.sh"
  for peer in "${peers[@]}"; do
    if [[ $(identity_of "$base" "$peer") == "${before[$peer]}" ]]; then
      if [[ $peer == arrow-cpp ]]; then echo 'the arrow-cpp identity ignores pyarrow_dir' >&2; return 1; fi
    elif [[ $peer != arrow-cpp ]]; then
      echo "$peer identity changed by a helper its recipe does not call" >&2
      return 1
    fi
  done
}
check 'an edit to a helper only one recipe calls changes only that peer identity' helper_edit_changes_its_users_only

# stream_smoke_run is called by five smoke checks and zig_parquet_zig by the zig-parquet build; each edit
# changes the identities of exactly its callers.
shared_helper_edits_change_their_callers_only() {
  local base="$scratch/shared/tools" peer changed
  local -a peers=(python parquet-rs arrow-cpp zig-parquet parquet-testing kcov)
  local -A before=()
  copy_tools "$scratch/shared"
  for peer in "${peers[@]}"; do before[$peer]=$(identity_of "$base" "$peer"); done
  sed -i -e 's/^stream_smoke_run() {$/stream_smoke_run() {\n  : ;/' -e 's/^zig_parquet_zig() {$/zig_parquet_zig() {\n  : ;/' "$base/recipes.sh"
  for peer in "${peers[@]}"; do
    if [[ $(identity_of "$base" "$peer") != "${before[$peer]}" ]]; then changed+=" $peer"; fi
  done
  if [[ $changed != " python parquet-rs arrow-cpp zig-parquet" ]]; then
    echo "identities changed:${changed:- none}; expected python parquet-rs arrow-cpp zig-parquet" >&2
    return 1
  fi
}
check 'edits to the shared smoke and zig helpers change their callers only' shared_helper_edits_change_their_callers_only

pyarrow_pin_keeps_others() {
  local base="$scratch/pin/tools" zig_parquet
  copy_tools "$scratch/pin"
  zig_parquet=$(identity_of "$base" zig-parquet)
  sed -i 's/^PYARROW_VERSION=.*/PYARROW_VERSION=0.0.0/' "$base/versions.sh"
  [[ $(identity_of "$base" zig-parquet) == "$zig_parquet" ]]
}
check 'another pin of pyarrow leaves the zig-parquet identity unchanged' pyarrow_pin_keeps_others

real_data_pin_changes_identity() {
  local base="$scratch/real/tools" before
  copy_tools "$scratch/real"
  before=$(identity_of "$base" real-data)
  sed -i '0,/\t[0-9a-f]\{64\}\t/s//\t0000000000000000000000000000000000000000000000000000000000000000\t/' "$base/peers/real-data/corpus.tsv"
  [[ $(identity_of "$base" real-data) != "$before" ]]
}
check 'a real-data pin change builds a new installation' real_data_pin_changes_identity

check 'an unknown peer is a usage error' bash -c 'install a check no-such-peer >/dev/null 2>&1; [[ $? -eq 2 ]]'
check 'build without a peer is a usage error' bash -c 'install a build >/dev/null 2>&1; [[ $? -eq 2 ]]'

# An interrupted build leaves a prefix with no receipt. It is renamed and built again.
interrupted_build() {
  local peers="$scratch/c/local/installs/parquet-testing" prefix
  install c build parquet-testing 2>"$scratch/out" || return 1
  prefix=$(realpath "$peers/current")
  rm -- "$peers/current" "$prefix/receipt.tsv" || return 1
  install c build parquet-testing 2>"$scratch/out" || return 1
  grep -q 'moved an interrupted build aside' "$scratch/out" || return 1
  compgen -G "$peers/*.interrupted-*" >/dev/null || return 1
  install c check parquet-testing | grep -q '^parquet-testing *pass'
}
seed c
check 'an interrupted build is moved aside and built again' interrupted_build

# A process holds the install lock until it reads from the release fifo. The
# held and release signals are fifos, so the test waits on events, not time.
lock_held() {
  local lock="$scratch/a/local/install.lock" holder result=1
  local -a run=(env ZPARQ_TOOLS_LOCAL="$scratch/a/local" ZPARQ_TOOLS_BIN="$scratch/a/bin" timeout 30 bash "$root/tools/install.sh")
  mkfifo "$scratch/held" "$scratch/release" || return 1
  flock "$lock" sh -c 'echo held >"$1"; read -r _ <"$2"' sh "$scratch/held" "$scratch/release" &
  holder=$!
  if timeout 30 cat "$scratch/held" >/dev/null && "${run[@]}" status >/dev/null 2>&1 \
    && ! "${run[@]}" check parquet-testing >/dev/null 2>"$scratch/out" && grep -q 'install.lock' "$scratch/out" \
    && ! "${run[@]}" build parquet-testing >/dev/null 2>"$scratch/out" && grep -q 'install.lock' "$scratch/out"; then
    result=0
  fi
  # A holder that never reported is stopped here, so the wait below cannot block.
  timeout 30 sh -c 'echo release >"$1"' sh "$scratch/release" || kill "$holder" 2>/dev/null
  wait "$holder"
  rm -- "$scratch/held" "$scratch/release"
  return "$result"
}
check 'status answers and build and check refuse while a process holds the lock' lock_held

work_remove "$scratch" || echo "left in place: $scratch"
printf 'checks failed: %d\n' "$failures"
(( failures == 0 ))
