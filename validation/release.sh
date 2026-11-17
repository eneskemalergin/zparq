#!/usr/bin/env bash
# The release checks of one tree, in order: the format and the unit tests in Debug
# and the fast mode on every listed compiler, the consumer build on every compiler
# but the first, and `run.sh release` at the full real-world tier. Each check runs
# once; the bench measures speed, not correctness, and runs on request.
#
#   bash validation/release.sh [--dry-run] [--output DIR]
#
# ZPARQ_RELEASE_ZIGS names the compilers, oldest first (default: "zig"). Each
# step writes its log to DIR (default tmp/release/<UTC time>) and prints one
# line: its exit status, its seconds, and the last summary line of its log.
# A failed step does not stop the later ones; the exit status is 1 when any
# step failed. The peers and the real-world corpus must be installed
# (tools/install.sh); the bench waits for the machine-wide timing lock.
set -u

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
output=""
dry_run=0
while [ $# -gt 0 ]; do
  case $1 in
    --output) output=$2; shift 2 ;;
    --dry-run) dry_run=1; shift ;;
    *) echo "usage: bash validation/release.sh [--dry-run] [--output DIR]" >&2; exit 2 ;;
  esac
done
[ -n "$output" ] || output="$root/tmp/release/$(date -u +%Y%m%dT%H%M%SZ)"
read -r -a zigs <<< "${ZPARQ_RELEASE_ZIGS:-zig}"
cd "$root" || exit 2
if [ $dry_run -eq 0 ]; then
  [ -e tools/bin ] && [ -e tools/.local ] || { echo "tools/bin and tools/.local are missing: run tools/install.sh first" >&2; exit 2; }
  mkdir -p "$output"
fi

failed=0
step() {
  local name=$1; shift
  if [ $dry_run -eq 1 ]; then echo "$name: $*"; return; fi
  local start rc
  start=$(date +%s)
  "$@" > "$output/$name.log" 2>&1
  rc=$?
  [ $rc -eq 0 ] || failed=1
  echo "$name exit $rc in $(( $(date +%s) - start )) s: $(grep -E '^state:|Build Summary|^OK|FAIL' "$output/$name.log" | tail -1 | cut -c1-100)"
}

echo "tree $(git log -1 --format='%h %s')"
for zig in "${zigs[@]}"; do
  # Each compiler checks the format: Zig 0.17's formatter rewrites builtins that
  # Zig 0.16 lacks, so a tree that one accepts can fail the other.
  step "fmt-$zig" "$zig" build fmt --cache-dir "$output/cache-$zig"
  # Zig 0.17 names the fast mode `fast`; earlier releases name it `ReleaseFast`.
  fast=ReleaseFast
  case $("$zig" version) in 0.1[0-6].*) ;; *) fast=fast ;; esac
  step "test-$zig-debug" "$zig" build test --summary all --cache-dir "$output/cache-$zig"
  step "test-$zig-fast" "$zig" build test "-Doptimize=$fast" --summary all --cache-dir "$output/cache-$zig"
done
for zig in "${zigs[@]:1}"; do
  step "consumer-$zig" env ZPARQ_ZIG="$zig" bash validation/run.sh consumer --output "$output/run-consumer-$zig"
done
step release bash validation/run.sh release --tier full --jobs 4 --memory 6 --output "$output/run-release"
echo "logs: $output"
exit $failed
