#!/usr/bin/env bash
# The release checks of one tree: the format and the unit tests in Debug and the fast
# mode on every listed compiler, the compilers side by side; the consumer build on every
# compiler but the first; and `run.sh release` at the full real-world tier. What passed
# with the same inputs is not run again (run.sh). The peers and the bench measure other
# readers and speed, not correctness, and run on request.
#
#   bash validation/release.sh [--dry-run] [--deep] [--output DIR]
#
# --deep runs the exhaustive form of every check, and all of them again.
#
# ZPARQ_RELEASE_ZIGS names the compilers, oldest first (default: "zig"). Each
# step writes its log to DIR (default tmp/release/<UTC time>) and prints one
# line: its exit status, its seconds, and the last summary line of its log.
# A failed step does not stop the later ones; the exit status is 1 when any
# step failed. The peers and the real-world corpus must be installed
# (tools/install.sh).
set -u

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
output=""
dry_run=0
deep=()
# No crash reporter starts for a checked program that aborts; see run.sh.
prlimit --pid $$ --core=1:1
while [ $# -gt 0 ]; do
  case $1 in
    --output) output=$2; shift 2 ;;
    --dry-run) dry_run=1; shift ;;
    --deep) deep=(--deep --fresh); shift ;;
    *) echo "usage: bash validation/release.sh [--dry-run] [--deep] [--output DIR]" >&2; exit 2 ;;
  esac
done
[ -n "$output" ] || output="$root/tmp/release/$(date -u +%Y%m%dT%H%M%SZ)"
read -r -a zigs <<< "${ZPARQ_RELEASE_ZIGS:-zig}"
cd "$root" || exit 2
if [ $dry_run -eq 0 ]; then
  [ -e tools/bin ] && [ -e tools/.local ] || { echo "tools/bin and tools/.local are missing: run tools/install.sh first" >&2; exit 2; }
  mkdir -p "$output"
fi

step() {
  local name=$1; shift
  if [ $dry_run -eq 1 ]; then echo "$name: $*"; return; fi
  local start rc
  start=$(date +%s)
  "$@" > "$output/$name.log" 2>&1
  rc=$?
  [ $rc -eq 0 ] || echo "$name" >> "$output/failed"
  echo "$name exit $rc in $(( $(date +%s) - start )) s: $(grep -E '^state:|Build Summary|^OK|FAIL' "$output/$name.log" | tail -1 | cut -c1-100)"
}

echo "tree $(git log -1 --format='%h %s')"
compiler() {
  local zig=$1 fast
  # Each compiler checks the format: Zig 0.17's formatter rewrites builtins that
  # Zig 0.16 lacks, so a tree that one accepts can fail the other.
  step "fmt-$zig" "$zig" build fmt
  # Zig 0.17 names the fast mode `fast`; earlier releases name it `ReleaseFast`.
  fast=ReleaseFast
  case $("$zig" version) in 0.1[0-6].*) ;; *) fast=fast ;; esac
  step "test-$zig-debug" "$zig" build test -j3 --summary all
  step "test-$zig-fast" "$zig" build test -j3 "-Doptimize=$fast" --summary all
}
# Two compilers at a time, three jobs each.
for zig in "${zigs[@]}"; do
  while [ "$(jobs -rp | wc -l)" -ge 2 ]; do wait -n; done
  if [ $dry_run -eq 1 ]; then compiler "$zig"; else compiler "$zig" & fi
done
wait
for zig in "${zigs[@]:1}"; do
  step "consumer-$zig" env ZPARQ_ZIG="$zig" bash validation/run.sh consumer --output "$output/run-consumer-$zig"
done
step release bash validation/run.sh release --tier full "${deep[@]}" --output "$output/run-release"
echo "logs: $output"
[ $dry_run -eq 1 ] || [ ! -e "$output/failed" ]
