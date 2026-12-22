#!/usr/bin/env bash
# Validation of zparq beyond its unit tests: other readers and writers, damaged files, failed
# allocations, real files, and the package as a user gets it. validation/README.md has the stages.
#
#   bash validation/run.sh [release | STAGE...] [OPTION...] [-- FILE.parquet...]
#
# Every stage runs but arm64, coverage, tools, and peers. `release` adds coverage and tools and reads
# more of the real files. The arm64 stages and peers run only when they are named. STAGE is the name of a stage or its start, so `read` runs all that begins with it.
# The files after -- join the fixtures.
#
#   --seed N      seed of the random tables and of the damage (default: one drawn from the programs,
#                 so that each version of the library meets other cases)
#   --times N     N times as many random cases, damaged bytes, and seconds of fuzzing
#   --tier TIER   real files: quick (default), standard (default for a release), or full
#   --jobs N      stages that run side by side, with one core each (default 2)
#   --memory GIB  memory that they share, and the most that a build takes (default 4)
#   --fresh       runs the stages, too, that passed with the same inputs
#   --bless       records the outcome of corpus files that have none
#   --output DIR  the logs and stages.tsv (default: a new folder in tmp/validation/)
#
# A stage that passed is not run again while nothing that it reads has changed: its command, and the
# programs, checks, tables, and data in it (checks/stage_key.py). It shows as passed, with the date.
# A stage whose peer or data is not installed is unavailable, and the run incomplete. The exit
# status is 0 only when every stage passed. Peers and data come from tools/install.sh.
set -uo pipefail
# Other readers abort on damaged files. With a limit of one byte the kernel starts no crash
# reporter for them; a limit of zero does not stop it.
prlimit --pid $$ --core=1:1

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
cd -- "$root" || exit 2
validation="$root/validation" checks="$root/validation/checks" bin="$root/tools/bin" installs="$root/tools/.local/installs"
safe="$validation/zig-out/safe" fast="$validation/zig-out/fast" timing="$validation/zig-out/timing/timing" passed="$validation/zig-out/passed"
# Zig finds the cache by its variable. In a command it would count as a folder that a stage reads.
export ZPARQ_ZIG=${ZPARQ_ZIG:-zig} ZIG_LOCAL_CACHE_DIR="$validation/.zig-cache"
zig=$ZPARQ_ZIG
case $("$zig" version) in 0.16.*) modes=(ReleaseSafe ReleaseFast) ;; *) modes=(safe fast) ;; esac

# --- Steps of more than one command, which run as `run.sh --step NAME ARGUMENT...` ---

build() { # JOBS FAST
  (cd "$validation" && "$zig" build -Doptimize="${modes[0]}" -p "$safe" -j"$1" &&
    "$zig" build unit-timing -p "$validation/zig-out/timing" -j"$1" &&
    { (( ! $2 )) || "$zig" build -Doptimize="${modes[1]}" -p "$fast" -j"$1"; })
}

selftest() {
  "$bin/check-python" -I -B "$checks/checks_test.py" --record-write "$safe/bin/zparq-record-write" && (cd "$validation" && "$zig" build validate-test --summary all -j1)
}

unit_budget() {
  "$timing/internal" --limits | grep -v '^pass\|^skip' && "$timing/public" --limits | grep -v '^pass\|^skip'
}

# The property tests with other seeds. A normal run draws one, which finds a fault that one seed in
# ten shows only one time in ten.
unit_seeds() { # FIRST SEEDS ... PART
  local seed suite out failures=0 part=${!#}
  for (( seed = $1 + ${part%/*}; seed < $1 + $2; seed += ${part#*/} )); do
    for suite in internal public; do
      out=$("$timing/$suite" --seed="$seed" --only='[property]' 2>&1) || { failures=$((failures + 1)); printf 'FAIL\tseed %s\t%s\n' "$seed" "$(grep -v '^pass' <<<"$out" | head -4 | tr '\n\t' '  ')"; }
    done
  done
  echo "seeds from $1 failures=$failures"
  (( failures == 0 ))
}

# Random files of other writers, through every check of a file.
foreign() { # DIR SEED CASES ... PART
  local python=("$bin/check-python" -I -B) status=0
  "${python[@]}" "$checks/random_files.py" --directory "$1" --seed "$2" --cases "$3" --part "${!#}" --parquet-rs-table "$bin/parquet-rs-table" | tail -n 1 || return 1
  "$safe/bin/validate" paths "$1"/*.parquet >"$1/paths.log" || { grep -v '^pass' "$1/paths.log"; status=1; }
  # The last line of each says how many files there were, so grep always has one to show.
  "${python[@]}" "$checks/read_check.py" --zparq "$safe/bin/zparq-dump" --parquet-rs "$bin/parquet-rs-dump" "$1"/*.parquet | grep -v '^pass' || status=1
  "${python[@]}" "$checks/filter_check.py" --validate "$safe/bin/validate" --cases 4 "$1"/*.parquet | grep -v '^pass' || status=1
  "${python[@]}" "$checks/arrow_check.py" --library "$safe/lib/libzparq_interop.so" --directory "$1/arrow" "$1"/*.parquet | grep -v $'^file\t' || status=1
  return "$status"
}

leak_control() {
  local out status
  out=$("$safe/bin/validate" leaks --forced-leak "$root/tests/data/flat_plain.parquet" 2>&1)
  status=$?
  sed 's/^/control: /' <<<"$out"
  (( status == 1 )) && grep -q '^FAIL.*leak' <<<"$out" && echo "a leak made on purpose is seen"
}

# The files of the repository, tracked or not, that are there.
present() { # PATH...
  git ls-files --cached --others --exclude-standard -- "$@" | while IFS= read -r file; do [[ ! -f $file ]] || printf '%s\n' "$file"; done | LC_ALL=C sort
}

# The package as a user's project fetches it: exactly the files that .paths of build.zig.zon names, which
# build and read a file.
consumer() { # DIR
  local archive="$1/zparq.tar.gz" package paths
  mkdir -p "$1/project"
  cp -- "$validation"/consumer/{build.zig,build.zig.zon,main.zig} "$1/project/"
  present . | tar -czf "$archive" --transform 's,^,zparq/,' -T - || return 1
  (cd "$1/project" && "$zig" fetch --save=zparq "file://$archive") || return 1
  package="$1/project/zig-pkg/$(sed -n 's/.*\.hash = "\(.*\)".*/\1/p' "$1/project/build.zig.zon")"
  mapfile -t paths < <(sed -n '/\.paths = \.{/,/}/p' build.zig.zon | grep -o '"[^"]*"' | tr -d '"')
  diff <(present "${paths[@]}") <(cd "$package" && find . -type f | sed 's,^\./,,' | LC_ALL=C sort) || { echo "FAIL	the fetched files are not those of .paths"; return 1; }
  (cd "$1/project" && "$zig" build run -p "$1/out" -- "$root/tests/data/nested.parquet") >"$1/read.txt" || return 1
  diff "$validation/consumer/expected.txt" "$1/read.txt" || { echo "FAIL	the package reads something else"; return 1; }
  echo "the package builds and reads"
}

# The line coverage of src/ by the unit tests. kcov merges all data that it finds under the checksum
# of a program, so the data of older programs goes first.
coverage() { # DIR
  local data="$validation/zig-out/kcov" suite old part file
  (cd "$validation" && "$zig" build unit-coverage -p "$validation/zig-out/coverage" -j1) || return 1
  mkdir -p "$data" "$1"
  for suite in internal public; do
    for old in "$data/$suite"/*.????????/; do
      for part in data/js data metadata ""; do
        for file in "$old$part"/*; do [[ -f $file ]] && rm -f -- "$file"; done
        [[ ! -d $old$part ]] || rmdir -- "$old$part" || return 1
      done
    done
    "$bin/kcov" --clean --include-path="$root/src" "$data/$suite" "$validation/zig-out/coverage/coverage/$suite" >/dev/null || return 1
  done
  "$bin/kcov" --merge "$1/merged" "$data/internal" "$data/public" >/dev/null || return 1
  "$bin/check-python" -I -c '
import json, pathlib, sys
report = json.loads(next(pathlib.Path(sys.argv[1]).rglob("coverage.json")).read_text())
for file in report["files"]:
    print(file["percent_covered"], pathlib.Path(file["file"]).name, sep="\t")
print("line coverage of src/ by the unit tests:", report["percent_covered"], "%")' "$1/merged"
}

# ARM64 programs, which run under QEMU with the libraries of tools/. LLVM builds them all, for the
# reason that build.zig gives.
arm64_build() { # LIBRARIES FOLDER OPTION...
  command -v qemu-aarch64-static >/dev/null || { echo "qemu-aarch64-static is not installed"; return 3; }
  (cd "$validation" && "$zig" build -Dtarget=aarch64-linux-gnu.2.43 -Dcpu=baseline --search-prefix "$1" -p "$validation/zig-out/arm64/$2" -j1 "${@:3}")
}

arm64_unit() { # LIBRARIES RUN FOLDER OPTION...
  local suite built="$validation/zig-out/arm64/$3" failures=0
  arm64_build "$1" "$3" unit-coverage "${@:4}" || return
  for suite in internal public; do
    "$2" "$built/coverage/$suite" >"$built/$suite.log" 2>&1 || { failures=$((failures + 1)); printf 'FAIL\t%s\n' "$suite"; grep -v 'OK$' "$built/$suite.log" | head -40; }
  done
  echo "on ARM64: $(grep -h 'tests passed' "$built"/{internal,public}.log | paste -sd ' ') failures=$failures"
  (( failures == 0 ))
}

# Both processors must read the same values and write the same bytes. The files are written with the
# codecs that are part of zparq, since the libraries of the two may differ in their version.
arm64_values() { # DIR LIBRARIES RUN PROGRAMS SEED FILE...
  local own="$validation/zig-out/arm64/safe/bin" file options read=0 written=0 failures=0
  arm64_build "$2" safe -Doptimize="${modes[0]}" || return
  mkdir -p "$1"
  for file in "${@:6}"; do
    read=$((read + 1))
    diff <("$4/zparq-stream" --digest "$file" 2>&1) <("$3" "$own/zparq-stream" --digest "$file" 2>&1) || { failures=$((failures + 1)); printf 'FAIL\t%s has other values on ARM64\n' "$file"; }
    for options in "--uncompressed --auto-encodings" "--snappy --dictionaries --v2"; do
      rm -f -- "$1/here" "$1/there"
      # shellcheck disable=SC2086
      "$4/zparq-record-write" "$file" "$1/here" $options >/dev/null && "$3" "$own/zparq-record-write" "$file" "$1/there" $options >/dev/null && cmp "$1/here" "$1/there" &&
        written=$((written + 1)) || { failures=$((failures + 1)); printf 'FAIL\t%s is written otherwise on ARM64: %s\n' "$file" "$options"; }
    done
  done
  "$3" "$own/validate" random --seed "$5" --cases 100 || failures=$((failures + 1))
  echo "files read=$read written=$written failures=$failures"
  (( failures == 0 ))
}

if [[ ${1-} == --step ]]; then
  shift
  "$@"
  exit
fi

# --- Arguments ---

output="" seed="" times=1 tier="" jobs=2 memory=4 fresh=0 bless=() release=0 wanted=() inputs=()
while (( $# )); do
  case $1 in
    --output | --seed | --times | --tier | --jobs | --memory) declare "${1#--}=${2?"$1 takes a value"}"; shift 2 ;;
    --fresh) fresh=1; shift ;;
    --bless) bless=(--bless); shift ;;
    --) shift; mapfile -t inputs < <(realpath -e -- "$@"); (( ${#inputs[@]} == $# )) || exit 2; break ;;
    release) release=1; shift ;;
    -*) sed -n '2,/^set -uo/{/^set -uo/!p}' "$0" | sed 's/^# \{0,1\}//'; [[ $1 == -h || $1 == --help ]]; exit $(( $? * 2 )) ;;
    *) wanted+=("$1"); shift ;;
  esac
done
for number in "$jobs" "$memory" "$times"; do [[ $number =~ ^[1-9][0-9]*$ ]] || { echo "--jobs, --memory, and --times take a number" >&2; exit 2; }; done
command -v systemd-run >/dev/null || { echo "systemd-run is required, which limits the memory and the cores of a stage" >&2; exit 2; }
(( release )) && tier=${tier:-standard}
tier=${tier:-quick}
if [[ -z $output ]]; then
  mkdir -p tmp/validation
  output=$(mktemp -d "$root/tmp/validation/$(date -u +%Y%m%dT%H%M%SZ).XXXX")
elif [[ -e $output ]]; then
  echo "refusing the existing folder $output" >&2
  exit 2
fi
mkdir -p "$output" && output=$(realpath "$output")
stages="$output/stages.tsv" python=("$bin/check-python" -I -B) step=(bash "$validation/run.sh" --step) declared=()

# --- Running ---

# What stages read that is no file in their command.
declare -A sources=(
  [selftest]="src tests validation" [format]="src tests examples validation build.zig"
  [unit-fast]="src tests build.zig build.zig.zon" [unit-baseline]="src tests build.zig build.zig.zon" [arm64-values]="src" [arm64-unit]="src tests validation/build.zig build.zig build.zig.zon" [arm64-unit-fast]="src tests validation/build.zig build.zig build.zig.zon" [coverage]="src tests validation build.zig build.zig.zon"
  [consumer]="src docs build.zig build.zig.zon CHANGELOG.md LICENSE NOTICE README.md validation/consumer"
  [bench-report]="bench README.md wiki" [tools-check]="tools" [tools-test]="tools" [peers]="tools/peers/py"
)

is_wanted() { # STAGE
  local word
  declared+=("$1")
  if (( ${#wanted[@]} == 0 )); then
    [[ $1 != peers && $1 != arm64* ]] && { (( release )) || [[ $1 != coverage && $1 != tools* ]]; }
    return
  fi
  for word in "${wanted[@]}"; do [[ $1 == "$word"* ]] && return; done
  return 1
}

# stage NAME COMMAND...: runs a command as soon as a core is free, in a scope of its own. DIR stands for
# the folder of the stage, which goes when it passes.
stage() {
  is_wanted "$1" || return 0
  while (( $(jobs -rp | wc -l) >= jobs )); do wait -n; done
  run_stage "$1" "${@/#DIR/$output/$1}" &
}

# split NAME COMMAND...: as many stages as jobs, each with its part, K/N, in place of PART.
split() {
  local part
  for (( part = 0; part < jobs; part++ )); do stage "$1-$((part + 1))" "${@:2}" "--part" "$part/$jobs"; done
}

run_stage() { # NAME NAME COMMAND...
  local name=$1 log="$output/$1.log" key kept started=$EPOCHSECONDS missing="" word state
  shift 2
  for word in "$@"; do [[ $word == /* && $word != "$output"* && ! -e $word ]] && missing+=" ${word#"$root"/}"; done
  if [[ -n $missing ]]; then report "$name" unavailable 0 "missing:$missing"; return; fi
  key=$(python3 -I "$checks/stage_key.py" --output "$output" --trees "${sources[$name]-}" -- "$("$zig" version)" "$@")
  kept="$passed/$name/$key"
  if [[ -n $key && -f $kept ]] && (( ! fresh )); then
    cp -- "$kept" "$log"
    report "$name" pass "$(date -r "$kept" +%m-%d)" "$(grep '^Build Summary' "$log" || tail -n 1 "$log")"
    return
  fi
  systemd-run --user --scope -q -p "MemoryMax=$(( memory * 1024 / jobs ))M" -p MemorySwapMax=0 -p CPUQuota=100% -- "$@" >"$log" 2>&1
  case $? in 0) state=pass ;; 3) state=unavailable ;; *) state=FAIL ;; esac
  report "$name" "$state" "$(( EPOCHSECONDS - started )) s" "$(grep -m 1 $'^FAIL\t' "$log" || grep '^Build Summary' "$log" || tail -n 1 "$log")"
  if [[ $state == pass ]]; then
    # Each stage keeps its last six passes, so that a change of branches does not forget the other one.
    mkdir -p "$passed/$name" && cp -- "$log" "$kept"
    ls -t "$passed/$name" | tail -n +7 | while IFS= read -r word; do rm -f -- "$passed/$name/$word"; done
    forget "$output/$name"
  fi
}

report() { # NAME STATE TIME SUMMARY
  printf '%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$(tr '\t' ' ' <<<"$4" | cut -c1-160)" | tee -a "$stages" | { IFS=$'\t' read -r name state time summary; printf '%-18s %-11s %6s  %s\n' "$name" "$state" "$time" "$summary"; }
}

# Deletes the files of a folder, and the folder. What a failed stage wrote stays.
forget() {
  local file
  [[ -d $1 ]] || return 0
  for file in "$1"/*; do [[ -f $file ]] && rm -f -- "$file"; done
  rmdir -- "$1" 2>/dev/null
}

# --- The files ---

listed() { # TABLE DIR: the files that a table of outcomes records as read by all
  awk -F'\t' -v dir="$2" '!/^#/ && $2 == "pass" { print dir "/" $1 }' "$1"
}

corpus=$(realpath -m -- "$installs/parquet-testing/current") real=$(realpath -m -- "${ZPARQ_REAL_DATA:-$installs/real-data/current}")
fixtures=("$root"/tests/data/*.parquet "${inputs[@]}")
# The files of the corpus, or its folder when it is not installed, which then is what a stage misses.
corpus_files=("$corpus") corpus_read=("$corpus") corpus_arrow=("$corpus") shapes="$validation/zig-out/shapes/none" shape_files=("$shapes") real_files=("$real/corpus.tsv") real_written=("$real/corpus.tsv") arm64_files=("$real/corpus.tsv")
if [[ -d $corpus ]]; then
  mapfile -t corpus_files < <(find "$corpus" -name '*.parquet' | LC_ALL=C sort)
  mapfile -t corpus_read < <(listed "$validation/conformance/expected.tsv" "$corpus")
  # The first two have no Arrow table in zparq, and the last has the UUID type of PyArrow.
  mapfile -t corpus_arrow < <(printf '%s\n' "${corpus_read[@]}" | grep -v 'incorrect_map_schema\|int96_from_spark\|variant/case-037')
fi
# Small files by every installed writer, written once for each version of the script and of the writers.
if [[ -x ${python[0]} && -x $bin/clickhouse-local ]]; then
  shapes="$validation/zig-out/shapes/$({ cat "$checks/write_shapes.py"; realpath -- "${python[0]}" "$bin/clickhouse-local"; } | sha256sum | cut -c1-12)"
  if [[ ! -f $shapes/complete ]]; then
    mkdir -p "$shapes" && "$bin/check-python" -B "$checks/write_shapes.py" --clickhouse "$bin/clickhouse-local" "$shapes" && : >"$shapes/complete" || exit 1
    for old in "$validation"/zig-out/shapes/*/; do [[ $old == "$shapes/" ]] || forget "${old%/}"; done
  fi
  mapfile -t shape_files < <(listed "$validation/shapes/expected.tsv" "$shapes" | grep -v columns-only)
fi
# Some real files repeat the schema and the writer of a smaller one. The full tier has them too.
if [[ -f $real/corpus.tsv ]]; then
  of_tier() { awk -F'\t' -v dir="$real" -v tiers="$1" -v without="$2" '!/^#/ && $1 != "file" && index(tiers, $4) && $1 !~ without { print dir "/" $1 }' "$real/corpus.tsv"; }
  case $tier in
    quick) mapfile -t real_files < <(of_tier quick '^$') ;;
    standard) mapfile -t real_files < <(of_tier 'quick standard' '^(hits_2|hits_3|hits_1x6|lineitem_sf1_duckdb)[.]') ;;
    full) mapfile -t real_files < <(of_tier 'quick standard full' '^$') ;;
    *) echo "--tier takes quick, standard, or full" >&2; exit 2 ;;
  esac
  mapfile -t arm64_files < <(of_tier quick '^$')
  mapfile -t real_written < <(of_tier quick '^matrix-(snappy|gzip|brotli|lz4|zstd)')
fi

# --- The stages ---

is_wanted real-work || is_wanted peers
share_fast=$(( ! $? ))
started=$EPOCHSECONDS
printf '# zparq %s with %s changed files, zig %s, tier %s\n' "$(git rev-parse --short HEAD)" "$(git status --porcelain | wc -l)" "$("$zig" version)" "$tier" | tee "$stages"
systemd-run --user --scope -q -p "MemoryMax=${memory}G" -p MemorySwapMax=0 -p "CPUQuota=$(( jobs * 100 ))%" -- "${step[@]}" build "$jobs" "$share_fast" >"$output/build.log" 2>&1 || { tail -n 30 "$output/build.log"; report build FAIL "$(( EPOCHSECONDS - started )) s" "see $output/build.log"; exit 1; }
report build pass "$(( EPOCHSECONDS - started )) s" ""
seed=${seed:-$(( $(cksum <"$safe/bin/validate" | cut -d' ' -f1) % 1000000 ))}
echo "# seed $seed" | tee -a "$stages"
validate="$safe/bin/validate" dumps=(--zparq "$safe/bin/zparq-dump" --parquet-rs "$bin/parquet-rs-dump")
arrow=("${python[@]}" "$checks/arrow_check.py" --library "$safe/lib/libzparq_interop.so")
written=("${python[@]}" "$checks/write_check.py") writes=(--record-write "$safe/bin/zparq-record-write" "${dumps[@]}" --directory DIR)

stage read-fixtures "${python[@]}" "$checks/read_check.py" "${dumps[@]}" "${fixtures[@]}"
stage read-shapes "${python[@]}" "$checks/read_check.py" "${dumps[@]}" --corpus "$shapes" --expected "$validation/shapes/expected.tsv" "${bless[@]}"
stage read-corpus "${python[@]}" "$checks/read_check.py" "${dumps[@]}" --corpus "$corpus" --expected "$validation/conformance/expected.tsv" "${bless[@]}"
stage paths "$validate" paths "${fixtures[@]}" "${shape_files[@]}" "${corpus_files[@]}"
stage filter "${python[@]}" "$checks/filter_check.py" --validate "$validate" "${fixtures[@]}" "${shape_files[@]}"
stage arrow "${arrow[@]}" --directory DIR --consumers "${fixtures[@]}"
stage arrow-shapes "${arrow[@]}" --directory DIR "${shape_files[@]}"
stage arrow-corpus "${arrow[@]}" --directory DIR "${corpus_arrow[@]}"
stage write-layout "${written[@]}" layout "${writes[@]}"
split write-tables "${written[@]}" tables "${writes[@]}" "${fixtures[@]}" "${shape_files[@]}" "${real_written[@]}"
split write-random "${written[@]}" random --validate "$validate" "${writes[@]}" --seed "$seed" --cases $(( 500 * times ))
split random "$validate" random --seed "$seed" --cases $(( 4000 * times ))
split foreign "${step[@]}" foreign DIR "$seed" $(( 800 * times )) "$safe/bin" "$safe/lib" "$checks" "$bin/parquet-rs-dump" "$bin/parquet-rs-table"
stage selftest "${step[@]}" selftest "$safe/bin"
stage format "$zig" build fmt
stage unit-budget "${step[@]}" unit_budget "$timing"
stage unit-fast "$zig" build test -Doptimize="${modes[1]}" --summary all -j1
# The vector code is other code on a processor without AVX2.
stage unit-baseline "$zig" build test -Dcpu=baseline --summary all -j1
split unit-seeds "${step[@]}" unit_seeds "$seed" $(( 30 * times )) "$timing"
stage leak-control "${step[@]}" leak_control "$validate"
stage allocators "$validate" allocators "${fixtures[@]}"
split leaks "$validate" leaks "${fixtures[@]}" "${corpus_files[@]}"
split corrupt "$validate" corrupt --max-offsets $(( 600 * times )) --seed "$seed" "${fixtures[@]}"
split corrupt-corpus "$validate" corrupt --max-offsets $(( 20 * times )) --seed "$seed" "${corpus_read[@]}"
split fuzz "${python[@]}" "$checks/fuzz_check.py" --validate "$validate" "${dumps[@]}" --rules "$validation/mutate/rules.tsv" --directory DIR --seed "$seed" --seconds $(( 10 * times )) "${fixtures[@]}" "${shape_files[@]}" "$shapes"/*.arrow "${corpus_read[@]}"
split real-streams "${arrow[@]}" --long "${real_files[@]}"
stage real-filter "${python[@]}" "$checks/filter_check.py" --validate "$validate" --cases 6 "${real_files[@]}"
stage real-work "${python[@]}" "$checks/work.py" --bin "$fast/bin" --real "$real" --table "$validation/real/work.tsv"
stage consumer "${step[@]}" consumer DIR
stage bench-report "${python[@]}" bench/report.py --check
arm=("$installs/arm64/current" "$bin/arm64-run")
stage arm64-unit "${step[@]}" arm64_unit "${arm[@]}" unit
stage arm64-unit-fast "${step[@]}" arm64_unit "${arm[@]}" unit-fast -Doptimize="${modes[1]}"
stage arm64-values "${step[@]}" arm64_values DIR "${arm[@]}" "$safe/bin" "$seed" "${fixtures[@]}" "${arm64_files[@]}"
stage coverage "${step[@]}" coverage DIR
stage tools-check bash "$root/tools/install.sh" check all
stage tools-test bash "$checks/tools_test.sh"
stage peers "${python[@]}" "$checks/real_peers.py" --zparq "$fast/bin/zparq-stream" --bin "$bin" --real "$real" --corpus "$real/corpus.tsv" --tier "$tier" --peers-table "$validation/real/peers.tsv"
wait

for word in "${wanted[@]}"; do [[ " ${declared[*]}" == *" $word"* ]] || { echo "no stage starts with $word" >&2; exit 2; }; done
state=pass
grep -q $'\tunavailable\t' "$stages" && state=incomplete
grep -q $'\tFAIL\t' "$stages" && state=FAIL
echo "state: $state, $(grep -vc '^#' "$stages") stages in $(( EPOCHSECONDS - started )) s ($output)" | tee -a "$stages"
[[ $state == pass ]]
