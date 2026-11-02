#!/usr/bin/env bash
# Checks tools/install.sh itself against a throwaway installation root, with
# the parquet-testing peer, whose archive is already in the source cache:
# missing peers, installation, reuse, a tampered receipt, a corrupted download,
# and usage errors. Nothing outside the throwaway root is touched.
set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
# shellcheck source=tools/common.sh
source "$root/tools/common.sh"
# shellcheck source=tools/versions.sh
source "$root/tools/versions.sh"

archive="$root/tools/.local/sources/parquet-testing-$PARQUET_TESTING_COMMIT.tar.gz"
[[ -f $archive ]] || { echo "unavailable: $archive is not cached; run: bash tools/install.sh build parquet-testing"; exit 3; }

work_create tools-test scratch
failures=0
check() {
  local name=$1
  shift
  if "$@"; then printf 'pass\t%s\n' "$name"; else printf 'FAIL\t%s\n' "$name"; failures=$((failures + 1)); fi
}
install() { ZARROW_TOOLS_LOCAL="$scratch/$1/local" ZARROW_TOOLS_BIN="$scratch/$1/bin" bash "$root/tools/install.sh" "${@:2}"; }
seed() { mkdir -p "$scratch/$1/local/sources" && cp -- "$archive" "$scratch/$1/local/sources/"; }

seed a
export -f install; export scratch root
check 'status lists every peer as missing' bash -c '[[ $(install a status | grep -c " missing ") -ge 8 ]]'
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
check 'an unknown peer is a usage error' bash -c 'install a check no-such-peer >/dev/null 2>&1; [[ $? -eq 2 ]]'
check 'build without a peer is a usage error' bash -c 'install a build >/dev/null 2>&1; [[ $? -eq 2 ]]'

work_remove "$scratch" || echo "left in place: $scratch"
printf 'checks failed: %d\n' "$failures"
(( failures == 0 ))
