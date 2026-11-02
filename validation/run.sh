#!/usr/bin/env bash
# Validation of zarrow beyond its unit tests: long, heavy, and peer checks.
#
#   bash validation/run.sh [MODE...] [options] [-- INPUT.parquet...]
#
# Modes (default: integration):
#   integration  comparator self-tests, unit-test time budget, values against
#                PyArrow and parquet-rs, bounded batches, Arrow C Data, writer
#                readback, records, buffered ingestion against Arrow C++,
#                leaks and allocation failures, every single-byte corruption
#                of each page region, buffer and file input, and the package
#                as a dependency; the features table is checked in selftest
#   conformance  the pinned parquet-testing corpus against its recorded outcomes,
#                with leak and source checks on every corpus file
#   mutate       damaged files against parquet-rs and the undamaged original
#   coverage     line coverage of the unit tests with kcov
#   tools        the installed peers and tools/install.sh itself
#   release      all of the above, with a five-minute mutation campaign
#
# Options:
#   --output DIR     run directory (default: a new one under tmp/validation/)
#   --seed N         mutation seed (default 1)
#   --duration S     mutation campaign length in seconds (default 60)
#   --jobs N         build jobs (default 4)
#   --strict         a stage whose peer or tool is missing fails the run
#   --bless          record outcomes for corpus files that have none
#
# Inputs after -- join the value, leak, and source checks. Peers come from
# tools/install.sh. Each run writes report.json (state, identity, stages) and
# one log per stage; the exit status is 0 only when every stage passed.
set -uo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
validation="$root/validation"
checks="$validation/checks"
bin="$root/tools/bin"
output="" seed=1 duration=60 jobs=4 strict=0 bless=0
modes=() inputs=()

usage() { sed -n '2,29p' "$0" | sed 's/^# \{0,1\}//'; }
while (( $# )); do
  case $1 in
    integration | conformance | mutate | coverage | tools | release) modes+=("$1"); shift ;;
    --output) output=$2; shift 2 ;;
    --seed) seed=$2; shift 2 ;;
    --duration) duration=$2; shift 2 ;;
    --jobs) jobs=$2; shift 2 ;;
    --strict) strict=1; shift ;;
    --bless) bless=1; shift ;;
    --) shift; inputs=("$@"); break ;;
    -h | --help) usage; exit 0 ;;
    *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done
(( ${#modes[@]} )) || modes=(integration)
for i in "${!inputs[@]}"; do inputs[i]=$(realpath -e -- "${inputs[i]}") || { echo "missing input: ${inputs[i]}" >&2; exit 2; }; done
if [[ " ${modes[*]} " == *" release "* ]]; then
  modes=(tools integration conformance mutate coverage)
  strict=1
  (( duration == 60 )) && duration=300
fi

if [[ -z $output ]]; then
  mkdir -p "$root/tmp/validation"
  output=$(mktemp -d "$root/tmp/validation/$(date -u +%Y%m%dT%H%M%SZ).XXXX")
elif [[ -e $output ]]; then
  echo "refusing existing output: $output" >&2
  exit 2
else
  mkdir -p "$output"
fi
output=$(realpath "$output")
stages="$output/stages.tsv"
: >"$stages"
python="$bin/peer-python"
fixtures=("$root"/tests/data/*.parquet)
flat_fixtures=("$root"/tests/data/{flat_plain,snappy_v1,gzip_v1,zstd_v1,byte_stream_split,delta_byte_array}.parquet)
corpus=$(realpath -e "$root/tools/.local/installs/parquet-testing/current" 2>/dev/null || true)

# stage NAME REQUIREMENT... -- COMMAND...: runs COMMAND with its output in
# NAME.log; a missing requirement makes the stage unavailable.
stage() {
  local name=$1 started status state missing=""
  shift
  while [[ $1 != -- ]]; do [[ -e $1 ]] || missing+="$1 "; shift; done
  shift
  printf '%-12s ' "$name"
  if [[ -n $missing ]]; then
    printf 'unavailable (missing %s)\n' "$missing"
    printf '%s\tunavailable\t0\tmissing %s\n' "$name" "$missing" >>"$stages"
    return
  fi
  started=$(date +%s.%N)
  "$@" >"$output/$name.log" 2>&1
  status=$?
  if (( status == 0 )); then state=pass; elif (( status == 3 )); then state=unavailable; else state=fail; fi
  local seconds summary
  seconds=$(awk -v a="$started" -v b="$(date +%s.%N)" 'BEGIN { printf "%.1f", b - a }')
  summary=$(grep -v '^\s*$' "$output/$name.log" | tail -1 | tr '\t' ' ' | cut -c1-160)
  printf '%-11s %6ss  %s\n' "$state" "$seconds" "$summary"
  printf '%s\t%s\t%s\t%s\n' "$name" "$state" "$seconds" "$summary" >>"$stages"
}

build() {
  # ReleaseSafe: the adapters and the validator keep Zig's bounds and overflow
  # checks, so undefined behavior in zarrow becomes a crash a check can see.
  (cd "$validation" && zig build -j"$jobs" -Doptimize=ReleaseSafe -p "$safe" --cache-dir "$validation/.zig-cache")
}

unit_budget() {
  (cd "$validation" && zig build unit-timing -j"$jobs" -p "$validation/zig-out/timing" --cache-dir "$validation/.zig-cache") || return 1
  local suite status=0
  for suite in internal public; do
    "$validation/zig-out/timing/timing/$suite" >"$output/timing-$suite.tsv" || status=1
  done
  awk -F'\t' '
    $1 != "pass" && $1 != "skip" { print "FAIL\t" $1 "\t" $3; bad++ }
    $2 > 250000 { print "FAIL\tover 250 ms (" int($2 / 1000) " ms)\t" $3; bad++ }
    { total[FILENAME] += $2; tests++ }
    END {
      for (f in total) if (total[f] > 10000000) { print "FAIL\tsuite over 10 s\t" f; bad++ }
      printf "tests=%d failures=%d\n", tests, bad
      exit bad > 0
    }' "$output"/timing-*.tsv && (( status == 0 ))
}

consumer() {
  local work="$output/consumer" archive="$output/consumer/zarrow.tar.gz" mode
  mkdir -p "$work/project"
  cp -- "$validation/consumer/build.zig" "$validation/consumer/build.zig.zon" "$validation/consumer/main.zig" "$work/project/"
  (cd "$root" && git ls-files --cached --others --exclude-standard -z | tar --null -czf "$archive" --transform 's,^,zarrow/,' -T -) || return 1
  (cd "$work/project" && zig fetch --save=zarrow "file://$archive") || return 1
  for mode in Debug ReleaseFast; do
    (cd "$work/project" && zig build run -Doptimize="$mode" --cache-dir "$validation/.zig-cache" -p "$work/out-$mode" -- "$root/tests/data/nested.parquet") >"$work/$mode.txt" || return 1
    grep -qx 'list_i32.list.element rows=4 nulls=3' "$work/$mode.txt" || { echo "unexpected output in $mode:"; cat "$work/$mode.txt"; return 1; }
  done
  echo "the fetched package builds and reads in Debug and ReleaseFast"
}

corpus_passing() {
  [[ -n $corpus ]] || return 0
  awk -F'\t' -v dir="$corpus" '!/^#/ && $2 == "pass" { print dir "/" $1 }' "$validation/conformance/expected.tsv"
}

coverage() {
  (cd "$validation" && zig build unit-coverage -j"$jobs" -p "$validation/zig-out/coverage" --cache-dir "$validation/.zig-cache") || return 1
  local suite
  mkdir -p "$output/coverage"
  for suite in internal public; do
    "$bin/kcov" --include-path="$root/src" "$output/coverage/$suite" "$validation/zig-out/coverage/coverage/$suite" >/dev/null || return 1
  done
  "$bin/kcov" --merge "$output/coverage/merged" "$output/coverage/internal" "$output/coverage/public" >/dev/null || return 1
  "$python" -B - "$output/coverage/merged" "$root" >"$output/coverage.tsv" <<'EOF' || return 1
import json, pathlib, sys
merged, root = pathlib.Path(sys.argv[1]), sys.argv[2]
report = json.loads(next(merged.rglob("coverage.json")).read_text())
print("file\tlines\tcovered\tpercent")
for f in sorted(report["files"], key=lambda f: f["file"]):
    print(f"{f['file'].removeprefix(root + '/')}\t{f['total_lines']}\t{f['covered_lines']}\t{f['percent_covered']}")
print(f"total\t{report['total_lines']}\t{report['covered_lines']}\t{report['percent_covered']}")
EOF
  column -t -s $'\t' "$output/coverage.tsv"
  echo "line coverage of src/ by the unit tests: $(awk -F'\t' '$1 == "total" { print $4 "%" }' "$output/coverage.tsv"); report in $output/coverage/merged"
}

safe="$validation/zig-out/safe"
echo "run directory: $output"
stage build "$validation/build.zig" -- build
for mode in "${modes[@]}"; do
  case $mode in
    tools)
      stage tools-check "$root/tools/install.sh" -- bash "$root/tools/install.sh" check all
      stage tools-test "$root/tools/install.sh" -- bash "$checks/tools_test.sh"
      ;;
    integration)
      stage selftest "$python" -- bash -c "cd '$checks' && '$python' -B oracles_test.py && '$python' -B compare_test.py && '$python' -B features.py '$root'"
      stage unit-budget "$validation/build.zig" -- unit_budget
      stage values "$python" "$safe/bin/zarrow-dump" -- "$python" -B "$checks/compare_pyarrow.py" --dump "$safe/bin/zarrow-dump" "${fixtures[@]}" "${inputs[@]}"
      stage oracles "$python" "$bin/parquet-rs-dump" "$safe/bin/zarrow-dump" -- "$python" -B "$checks/oracles.py" compare --zarrow "$safe/bin/zarrow-dump" --parquet-rs "$bin/parquet-rs-dump" "${fixtures[@]}" "${inputs[@]}"
      stage stream "$python" "$safe/bin/zarrow-dump" -- "$python" -B "$checks/compare_pyarrow.py" --stream --allow-unsupported --dump "$safe/bin/zarrow-dump" "${fixtures[@]}" "${inputs[@]}"
      stage interop "$python" "$safe/lib/libzarrow_interop.so" -- "$python" -B "$checks/interop_test.py" "$safe/lib/libzarrow_interop.so"
      stage writer "$python" "$safe/bin/zarrow-rewrite" -- "$python" -B "$checks/verify_writer.py" --rewrite "$safe/bin/zarrow-rewrite" --directory "$output/writer"
      stage records "$python" "$safe/lib/libzarrow_interop.so" -- "$python" -B "$checks/record_test.py" --library "$safe/lib/libzarrow_interop.so" --rewrite "$safe/bin/zarrow-rewrite" --directory "$output/records"
      stage ingestion "$python" "$safe/bin/zarrow-ingest" "$bin/arrow-cpp-rewrite" -- "$python" -B "$checks/check_ingestion.py" --ingest "$safe/bin/zarrow-ingest" --rewrite "$safe/bin/zarrow-rewrite" --cpp "$bin/arrow-cpp-rewrite" --directory "$output/ingestion" "${flat_fixtures[@]}"
      stage leaks "$safe/bin/validate" -- "$safe/bin/validate" leaks --max-failures 2000 "${fixtures[@]}" "${inputs[@]}"
      stage sources "$safe/bin/validate" -- "$safe/bin/validate" sources "${fixtures[@]}" "${inputs[@]}"
      stage corrupt "$safe/bin/validate" -- "$safe/bin/validate" corrupt --max-offsets 4000 "${fixtures[@]}" "${inputs[@]}"
      stage consumer "$validation/consumer/build.zig" -- consumer
      ;;
    conformance)
      bless_flag=(); (( bless )) && bless_flag=(--bless)
      stage conformance "$python" "$bin/parquet-rs-dump" "${corpus:-parquet-testing}" -- "$python" -B "$checks/oracles.py" conformance --zarrow "$safe/bin/zarrow-dump" --parquet-rs "$bin/parquet-rs-dump" --corpus "$corpus" --expected "$validation/conformance/expected.tsv" "${bless_flag[@]}"
      stage corpus-leaks "${corpus:-parquet-testing}" -- bash -c "find '$corpus' -name '*.parquet' | LC_ALL=C sort | xargs -d '\n' '$safe/bin/validate' leaks --max-failures 40"
      stage corpus-corrupt "${corpus:-parquet-testing}" -- bash -c "find '$corpus' -name '*.parquet' | LC_ALL=C sort | xargs -d '\n' '$safe/bin/validate' corrupt --max-offsets 300"
      stage corpus-sources "${corpus:-parquet-testing}" -- bash -c "find '$corpus' -name '*.parquet' | LC_ALL=C sort | xargs -d '\n' '$safe/bin/validate' sources"
      ;;
    mutate)
      mapfile -t mutation_inputs < <(printf '%s\n' "${fixtures[@]}"; corpus_passing)
      stage mutate "$python" "$bin/parquet-rs-dump" -- "$python" -B "$checks/oracles.py" mutate --zarrow "$safe/bin/zarrow-dump" --parquet-rs "$bin/parquet-rs-dump" --rules "$validation/mutate/rules.tsv" --output "$output/mutate" --seed "$seed" --duration "$duration" "${mutation_inputs[@]}"
      ;;
    coverage)
      stage coverage "$bin/kcov" "$python" -- coverage
      ;;
  esac
done

state=pass
grep -qP '\tfail\t' "$stages" && state=fail
if [[ $state == pass ]] && grep -qP '\tunavailable\t' "$stages"; then
  state=incomplete
  (( strict )) && state=fail
fi
python3 -B - "$output" "$root" "$state" "${modes[*]}" <<'EOF'
import json, pathlib, subprocess, sys
output, root, state, modes = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
def run(*argv):
    try:
        return subprocess.run(argv, cwd=root, capture_output=True, text=True, timeout=30).stdout.strip()
    except Exception:
        return ""
peers = {}
for receipt in pathlib.Path(root, "tools/.local/installs").glob("*/current/receipt.tsv"):
    fields = dict(line.split("\t", 1) for line in receipt.read_text().splitlines() if "\t" in line)
    peers[fields.get("peer", receipt.parent.parent.name)] = {"version": fields.get("version"), "identity": fields.get("identity")}
stages = []
for line in (output / "stages.tsv").read_text().splitlines():
    name, stage_state, seconds, summary = (line.split("\t") + [""] * 4)[:4]
    stages.append({"name": name, "state": stage_state, "seconds": float(seconds or 0), "summary": summary, "log": f"{name}.log"})
report = {
    "schema": 1,
    "state": state,
    "modes": modes.split(),
    "identity": {
        "revision": run("git", "rev-parse", "HEAD") or None,
        "changed": [line[3:] for line in run("git", "status", "--porcelain").splitlines()],
        "zig": run("zig", "version"),
        "peers": peers,
    },
    "stages": stages,
}
(output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
EOF
echo "state: $state ($output/report.json)"
[[ $state == pass ]]
