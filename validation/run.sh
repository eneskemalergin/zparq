#!/usr/bin/env bash
# Validation of zparq beyond its unit tests: long, heavy, and peer checks.
#
#   bash validation/run.sh [MODE...] [options] [-- INPUT.parquet...]
#
# Modes (default: integration):
#   dev          the development check: the builds, the conformance outcomes, the bench
#                harness's tests, and the quick real-world tier (its selftest, values,
#                memory, and the instructions zparq executes against the recorded ones)
#   integration  comparator self-tests, unit-test time budget, values against
#                PyArrow and parquet-rs in the spaced layout and through the
#                default reader (RecordBatchReader, at the default and at one
#                record per batch), bounded batches, Arrow C Data, writer
#                readback, records, buffered ingestion against Arrow C++,
#                random tables written and read on every path and by the peers,
#                and those of other writers,
#                leaks and allocation failures (with a forced-leak control),
#                every single-byte corruption of each file, buffer and
#                file input, and the package as a dependency; the features
#                table is checked in selftest
#   conformance  the pinned parquet-testing corpus, and small files by every installed
#                writer (checks/write_shapes.py), against their recorded outcomes
#                in both zparq layouts, with leak and source checks on every
#                corpus file
#   mutate       damaged files against parquet-rs and the undamaged original,
#                read in the spaced layout and through the default reader
#   coverage     line coverage of the unit tests with kcov
#   tools        the installed peers and tools/install.sh itself
#   consumer     the package fetched as a user's project would fetch it, built and read
#                (part of integration; alone, it checks a second compiler)
#   real         the real-world corpus (the real-data peer, tiers in its corpus.tsv):
#                each file streamed with the default options through the default
#                reader, values against PyArrow, peak memory and growth against the
#                bound of the memory formula, instructions against the recorded ones,
#                and with --deep the time against PyArrow; the outcomes and the ratios
#                are in validation/real/expected.tsv. The corpus is
#                the installation named by ZPARQ_REAL_DATA, or else the one that
#                tools/.local/installs/real-data/current points to when the run starts
#   peers        the peers of tools/peers on the real-world files of the tier: each one's
#                digests against zparq-stream's, its time and peak ratios to zparq, and
#                zparq's time against the fastest peer (the timed runs take the machine-wide
#                lock); a default-threads pass reports. Needs the peers installed
#   release      all of the above but peers. The peers change only with tools/ and the
#                corpus, so their own mode is for those, and for the published table
#
# Options:
#   --output DIR     run directory (default: a new one under tmp/validation/)
#   --seed N         seed of the random tables and of the damaged files (default: one
#                    drawn from the built program)
#   --duration S     seconds of fuzzing (default 10)
#   --jobs N         stages that run side by side, and build jobs (default 6)
#   --memory GIB     memory for the stages that run side by side, shared out
#                    among the jobs (default 6); each job also gets one core
#   --deep           the exhaustive form of every check: each damaged byte and failed
#                    allocation, every corpus file, and five minutes of fuzzing
#   --fresh          run every stage, also those that passed with the same inputs
#   --strict         a stage whose peer or tool is missing fails the run
#   --bless          record outcomes for corpus files that have none
#   --tier TIER      real-world files: quick (default), standard, or full; release uses standard
#
# Inputs after -- join the value, leak, and source checks. Peers come from
# tools/install.sh. Each run writes report.json (state, identity, stages) and
# one log per stage; the exit status is 0 only when every stage passed.
#
# A stage that passed is not run again while nothing it reads has changed: its command,
# the programs, checks, and tables in it, and the data. It shows as passed, with the date.
# Only builds always run; Zig's own cache makes an unchanged one short.
#
# Stages that read only zparq's built binaries and files run side by side, up to
# --jobs at a time. A timing stage, a build, and the stages of a mode run one at a
# time, after the running ones finish, so no timing shares the machine with another
# stage of the run; timing runs also take the machine-wide lock. So do the stages of
# peers, and those of real with --deep, that read long files with another reader, which
# can need gigabytes: alone, a stage has all of --memory. The stage lines and stages.tsv
# keep the order in which the stages are declared.
set -uo pipefail
# Checks feed damaged files to other readers, some of which abort. With a limit of one
# byte the kernel starts no crash reporter for them; a limit of zero does not stop it.
prlimit --pid $$ --core=1:1

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
validation="$root/validation"
checks="$validation/checks"
bin="$root/tools/bin"
# The Zig command that builds the validation packages: ZPARQ_ZIG (default zig).
zig=${ZPARQ_ZIG:-zig}
output="" seed="" duration=10 jobs=6 memory=6 strict=0 bless=0 tier="" deep=0 fresh=0
modes=() inputs=()

usage() { sed -n '2,/^set -uo/{/^set -uo/!p}' "$0" | sed 's/^# \{0,1\}//'; }
while (( $# )); do
  case $1 in
    dev | integration | conformance | mutate | coverage | tools | real | peers | release | consumer) modes+=("$1"); shift ;;
    --output) output=$2; shift 2 ;;
    --seed) seed=$2; shift 2 ;;
    --duration) duration=$2; shift 2 ;;
    --jobs) jobs=$2; shift 2 ;;
    --memory) memory=$2; shift 2 ;;
    --strict) strict=1; shift ;;
    --bless) bless=1; shift ;;
    --deep) deep=1; shift ;;
    --fresh) fresh=1; shift ;;
    --tier) tier=$2; shift 2 ;;
    --) shift; inputs=("$@"); break ;;
    -h | --help) usage; exit 0 ;;
    *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done
[[ $jobs =~ ^[1-9][0-9]*$ && $memory =~ ^[1-9][0-9]*$ ]] || { echo "--jobs and --memory take a positive number" >&2; exit 2; }
(( ${#modes[@]} )) || modes=(integration)
for i in "${!inputs[@]}"; do inputs[i]=$(realpath -e -- "${inputs[i]}") || { echo "missing input: ${inputs[i]}" >&2; exit 2; }; done
command -v systemd-run >/dev/null || { echo "systemd-run is required: stages run in scopes with memory and CPU limits" >&2; exit 2; }
consumer_modes=Debug
if [[ " ${modes[*]} " == *" release "* ]]; then
  modes=(tools integration conformance mutate coverage real)
  strict=1
  tier=${tier:-standard}
  (( deep )) && consumer_modes="Debug ReleaseFast"
fi
(( deep && duration == 10 )) && duration=300
# How far the sweeps go, and the corpus files left out: those that repeat the schema and
# the writer of a smaller file. real-memory reads them still, since it is about length.
offsets=1500 failures=2000 corpus_cases=40 writer_rows=16385 prune_cases=8 random_cases=6000 foreign_cases=3000 copy_limit=$(( 64 << 20 ))
skip=(--skip "hits_2.parquet,hits_3.parquet,hits_1x6.parquet,lineitem_sf1_duckdb.parquet,lineitem_sf10_duckdb.parquet,stream-100m.parquet")
# The files of one table in other codecs and page versions: read alike, so written alike.
skip_written=(--skip "matrix-snappy-v1.parquet,matrix-gzip-v1.parquet,matrix-zstd-v2.parquet,matrix-lz4-raw-v2.parquet,matrix-brotli-v1.parquet,matrix-zstd-nodict-v2.parquet,matrix-snappy-oldpages.parquet")
if (( deep )); then
  offsets=1000000 failures=1000000 corpus_cases=400 writer_rows=65537 prune_cases=24 random_cases=200000 foreign_cases=100000 copy_limit=$(( 1 << 30 ))
  skip=() skip_written=()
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
record_fixtures=("$root"/tests/data/{flat_plain,nested,nested_strings,logical_types,int96}.parquet)
corpus=$(realpath -e "$root/tools/.local/installs/parquet-testing/current" 2>/dev/null || true)
# The real-world corpus that `real` reads. ZPARQ_REAL_DATA names an installation
# directly, so a run does not follow the shared `current` link.
real_dir=$(realpath -m -- "${ZPARQ_REAL_DATA:-$root/tools/.local/installs/real-data/current}")

# The small files of write_shapes.py, which the installed writers write once for each
# version of the script and of themselves. shapes is their folder, empty when a writer is
# missing. shape_files are those that zparq reads as Arrow too.
shapes="" shape_files=()
write_shapes() {
  local all="$validation/zig-out/shapes" key old file
  [[ -x $python && -x $bin/clickhouse-local ]] || return 0
  key=$({ cat "$checks/write_shapes.py"; realpath -- "$python" "$bin/clickhouse-local"; } | sha256sum | cut -c1-12)
  if [[ ! -f $all/$key/complete ]]; then
    mkdir -p "$all/$key"
    "$python" -B "$checks/write_shapes.py" --clickhouse "$bin/clickhouse-local" "$all/$key" || { echo "write_shapes.py failed" >&2; return 1; }
    : >"$all/$key/complete"
    for old in "$all"/*/; do
      [[ $old == "$all/$key/" ]] && continue
      for file in "$old"*.parquet "$old"*.arrow "$old"complete; do [[ -f $file ]] && rm -f -- "$file"; done
      rmdir -- "$old" 2>/dev/null
    done
  fi
  shapes="$all/$key"
  mapfile -t shape_files < <(awk -F'\t' -v dir="$shapes" '!/^#/ && $2 == "pass" && $1 !~ /columns-only/ { print dir "/" $1 }' "$validation/shapes/expected.tsv")
}
[[ " ${modes[*]} " == *" dev "* || " ${modes[*]} " == *" integration "* || " ${modes[*]} " == *" conformance "* || " ${modes[*]} " == *" mutate "* ]] && { write_shapes || exit 1; }

# Stages that do not run zparq's binaries: they run whatever the build failed.
build_free="selftest unit-baseline unit-budget unit-seeds tools-check tools-test coverage consumer bench-test"
build_failed=0
last_state=""

# Each stage's result is two lines in $results/NAME: the text shown after its name,
# and its row of stages.tsv. Results are shown in declaration order, so a stage that
# finishes early waits in the file for the stages declared before it.
results="$output/.results"
mkdir -p "$results"
order=() next=0
# The memory of one parallel job: the budget shared out among the jobs.
job_memory=$(( memory * 1024 / jobs ))

record() { # NAME DISPLAY STATE SECONDS SUMMARY
  printf '%s\n' "$2" >"$results/$1.part"
  printf '%s\t%s\t%s\t%s\n' "$1" "$3" "$4" "$5" >>"$results/$1.part"
  mv -- "$results/$1.part" "$results/$1"
}

# Shows every stage from the next one on that has a result, and records it.
flush() {
  local name
  while (( next < ${#order[@]} )); do
    name=${order[next]}
    [[ -e $results/$name ]] || break
    printf '%-20s ' "$name"
    sed -n 1p "$results/$name"
    sed -n 2p "$results/$name" >>"$stages"
    next=$((next + 1))
  done
}

# Waits for every parallel stage still running, then shows the stages in order.
drain() {
  while (( $(running) > 0 )); do
    wait -n
    flush
  done
  wait
  flush
}

# Parallel stages that have not ended. The shell's own table counts them, since a stage
# may end before anything waits for it.
running() { jobs -rp | wc -l; }

# execute NAME KIND COMMAND...: runs COMMAND with its output in NAME.log and records the
# stage. A parallel stage runs in a systemd scope of its own, capped at one core and
# job_memory MiB. A shell function runs in a bash of its own, from a job file: systemd-run
# expands $NAME in its arguments, so the function's text is not passed as an argument.
execute() {
  local name=$1 kind=$2 started status state seconds summary job cap quota key when
  shift 2
  local -a argv=("$@")
  if [[ $kind == parallel ]]; then
    if declare -F "$1" >/dev/null; then
      job="$results/$name.job"
      { declare -f "$1"; printf '%s\n' "$1"; } >"$job"
      argv=(bash "$job")
    fi
    cap=$job_memory quota=100
  else
    # A serial stage may use the whole memory budget and one core per build job.
    cap=$(( memory * 1024 )) quota=$(( jobs * 100 ))
  fi
  key=$(stage_key "$name" "${argv[@]}")
  if [[ -n $key && -f $passed/$name/$key ]] && (( ! fresh )); then
    # The kept record: a line of the date and the summary, then the log.
    IFS=$'\t' read -r when summary <"$passed/$name/$key"
    tail -n +2 "$passed/$name/$key" >"$output/$name.log"
    last_state=pass
    record "$name" "$(printf '%-11s %7s  %s' pass "$when" "$summary")" pass 0.0 "$summary"
    return
  fi
  # A shell function of a serial stage runs in this shell, since later stages read the
  # variables it sets, so it is not moved into a scope; every other stage is capped.
  if ! declare -F "${argv[0]}" >/dev/null; then
    argv=(systemd-run --user --scope -q -p "MemoryMax=${cap}M" -p "CPUQuota=${quota}%" -- "${argv[@]}")
  fi
  started=$(date +%s.%N)
  "${argv[@]}" >"$output/$name.log" 2>&1
  status=$?
  if (( status == 0 )); then state=pass; elif (( status == 3 )); then state=unavailable; else state=fail; fi
  last_state=$state
  seconds=$(awk -v a="$started" -v b="$(date +%s.%N)" 'BEGIN { printf "%.1f", b - a }')
  # The first FAIL line says what failed; a stage without one shows its last line.
  summary=$(grep -m1 '^FAIL' "$output/$name.log" || true)
  [[ -n $summary ]] || summary=$(grep -v '^\s*$' "$output/$name.log" | tail -1)
  summary=$(printf '%s' "$summary" | tr '\t' ' ' | cut -c1-160)
  record "$name" "$(printf '%-11s %6ss  %s' "$state" "$seconds" "$summary")" "$state" "$seconds" "$summary"
  [[ $state == pass && -n $key ]] && remember "$name" "$key" "$summary"
  return 0
}

# What the stages that build something read, beside their command.
declare -A stage_trees=(
  [unit-budget]="src tests build.zig build.zig.zon validation/*.zig validation/build.zig.zon"
  [unit-baseline]="src tests build.zig build.zig.zon"
  [unit-seeds]="src tests build.zig build.zig.zon validation/*.zig validation/build.zig.zon"
  [coverage]="src tests build.zig build.zig.zon validation/*.zig validation/build.zig.zon"
  [selftest]="src tests validation"
  [consumer]="src tests docs build.zig build.zig.zon CHANGELOG.md LICENSE NOTICE README.md validation/consumer"
  [bench-test]="bench"
  [tools-check]="tools"
  [tools-test]="tools validation/checks/tools_test.sh"
)

# stage_key NAME COMMAND...: the key of what the stage reads (checks/stage_key.py), or
# nothing for a build, which always runs. A shell function counts by its text, beside the
# arguments it is given.
stage_key() {
  local name=$1 tree
  local -
  set -f # the trees hold patterns for git
  shift
  [[ $name == build || $name == real-build ]] && return
  local -a trees=() command=("$@")
  for tree in ${stage_trees[$name]:-}; do trees+=(--tree "$tree"); done
  if declare -F "$1" >/dev/null; then command=("$(declare -f "$1")" "$consumer_modes" "${@:2}"); fi
  (cd "$root" && python3 -I "$checks/stage_key.py" --output "$output" "${trees[@]}" -- "$zig_version" "${command[@]}")
}

# remember NAME KEY SUMMARY: keeps the log of a stage that passed. Each stage keeps its
# last six, so a branch switch does not forget the other branch.
remember() {
  local old
  mkdir -p "$passed/$1"
  { printf '%s\t%s\n' "$(date +%m-%d)" "$3"; cat "$output/$1.log"; } >"$passed/$1/.$2" && mv -- "$passed/$1/.$2" "$passed/$1/$2"
  while IFS= read -r old; do rm -f -- "$passed/$1/$old"; done < <(ls -t "$passed/$1" | tail -n +7)
}

# declare_stage KIND NAME REQUIREMENT... -- COMMAND...: a serial stage waits for the
# parallel stages declared before it and runs alone; a parallel stage runs in the
# background, at most $jobs at a time. A requirement that does not exist makes the
# stage unavailable (exit status 3 is the same).
declare_stage() {
  local kind=$1 name=$2 missing="" req
  shift 2
  local -a requirements=() argv=()
  while [[ $1 != -- ]]; do requirements+=("$1"); shift; done
  shift
  argv=("$@")
  # A name that two modes both declare runs once, as the first declaration says: two
  # runs of one name would share its log and its output directory.
  [[ " ${order[*]} " != *" $name "* ]] || return 0
  order+=("$name")
  if (( build_failed )) && [[ " $build_free " != *" $name "* ]]; then
    # After a failed build, every stage that runs zparq's binaries is skipped: the
    # binaries left by an earlier build would otherwise pass for this one.
    record "$name" "skipped (build failed)" skipped 0 "build failed"
  else
    for req in "${requirements[@]}"; do [[ -e $req ]] || missing+="$req "; done
    if [[ -n $missing ]]; then
      record "$name" "unavailable (missing $missing)" unavailable 0 "missing $missing"
    elif [[ $kind == serial ]]; then
      drain
      execute "$name" serial "${argv[@]}"
      if [[ $name == build || $name == real-build ]] && [[ $last_state != pass ]]; then build_failed=1; fi
    else
      while (( $(running) >= jobs )); do wait -n; done
      execute "$name" "$kind" "${argv[@]}" &
    fi
  fi
  flush
}

stage() { declare_stage serial "$@"; }
parallel_stage() { declare_stage parallel "$@"; }

# The ReleaseFast build: the timed stages measure it, so it is declared once.
fast_declared=0
# The extra options of the real-memory stage: PyArrow's peaks are for --deep.
memory_flags=(--bound-only)
(( deep )) && memory_flags=()
fast_build_stage() {
  (( fast_declared )) && return
  fast_declared=1
  stage real-build "$validation/build.zig" -- build_fast
}

# Zig 0.17 spells the optimize modes debug, safe, fast, and small; Zig 0.16 spells
# them Debug, ReleaseSafe, ReleaseFast, and ReleaseSmall. The stages name them the
# 0.16 way, and this maps the name to the spelling of the compiler in $zig.
zig_optimize() {
  local minor
  minor=$("$zig" version | cut -d. -f2)
  if (( minor >= 17 )); then
    case $1 in
      Debug) echo debug ;;
      ReleaseSafe) echo safe ;;
      ReleaseFast) echo fast ;;
    esac
  else
    echo "$1"
  fi
}

build() {
  # The ReleaseFast build of the timed stages is made beside this one. Its own stage,
  # real-build, then finds it done, or repeats it and shows why it failed.
  case " ${modes[*]} " in *" dev "* | *" real "* | *" peers "*) build_fast >/dev/null 2>&1 & ;; esac
  # ReleaseSafe: the adapters and the validator keep Zig's bounds and overflow
  # checks, so undefined behavior in zparq becomes a crash a check can see.
  (cd "$validation" && "$zig" build -j"$jobs" -Doptimize="$(zig_optimize ReleaseSafe)" -p "$safe" --cache-dir "$validation/.zig-cache")
  local status=$?
  wait
  return "$status"
}

# ReleaseFast: the build users run, so real-world timings compare like with like.
build_fast() {
  (cd "$validation" && "$zig" build -j"$jobs" -Doptimize="$(zig_optimize ReleaseFast)" -p "$fast" --cache-dir "$validation/.zig-cache")
}

unit_baseline() {
  (cd "$root" && "$zig" build test -Dcpu=baseline -j1 --cache-dir "$validation/.zig-cache" --summary all) 2>&1 | tee "$output/unit-baseline.txt" | grep "tests passed\|error:"
  return "${PIPESTATUS[0]}"
}

build_timing() {
  (cd "$validation" && "$zig" build unit-timing -j"$jobs" -p "$validation/zig-out/timing" --cache-dir "$validation/.zig-cache")
}

# The property tests with a hundred seeds. A normal run draws one, which finds a fault that
# one seed in ten shows only one time in ten. The seeds come from the programs, so each
# version of the code meets other cases.
unit_seeds() {
  build_timing || return 1
  local tests="$validation/zig-out/timing/timing" first failed
  first=$(( $(cat "$tests/internal" "$tests/public" | cksum | cut -d' ' -f1) % 1000000 ))
  failed=$(seq "$first" $(( first + 99 )) | xargs -P "$jobs" -I{} bash -c '
    for suite in internal public; do
      out=$("$1/$suite" --seed="$2" --only="[property]" 2>&1) && grep -q "^pass" <<<"$out" && continue
      printf "FAIL\tseed %s\t%s\n" "$2" "$(grep -v "^pass\|^skip" <<<"$out" | head -4 | tr "\n\t" "  " | cut -c1-300)"
    done' _ "$tests" {})
  [[ -z $failed ]] || printf '%s\n' "$failed"
  echo "seeds=100 from $first failures=$(grep -c '^FAIL' <<<"$failed")"
  [[ -z $failed ]]
}

unit_budget() {
  build_timing || return 1
  local suite run report status=0
  # Other work on the machine can double the time of a test. So the tests run again, up to
  # three times, while one is over its limit, and each is judged by its shortest time.
  for run in 1 2 3; do
    for suite in internal public; do
      "$validation/zig-out/timing/timing/$suite" >"$output/timing-$suite-$run.tsv" || status=1
      # A suite that writes no test line ran no test, which is not a pass.
      [[ -s $output/timing-$suite-$run.tsv ]] || { printf 'FAIL\tsuite %s ran no test\t-\n' "$suite"; status=1; }
    done
    report=$(awk -F'\t' '
      $1 != "pass" && $1 != "skip" { print "FAIL\t" $1 "\t" $3; bad++ }
      { suite = FILENAME; sub(/-[0-9]+\.tsv$/, "", suite); key = suite "\t" $3 }
      !(key in least) || $2 < least[key] { least[key] = $2 }
      END {
        for (key in least) {
          split(key, part, "\t")
          total[part[1]] += least[key]
          tests++
          if (least[key] > 250000) { print "FAIL\tover 250 ms (" int(least[key] / 1000) " ms)\t" part[2]; bad++ }
        }
        for (suite in total) if (total[suite] > 10000000) { print "FAIL\tsuite over 10 s\t" suite; bad++ }
        if (tests == 0) { print "FAIL\tno test ran\t-"; bad++ }
        printf "tests=%d failures=%d\n", tests, bad
        exit bad > 0
      }' "$output"/timing-*.tsv) && break
    (( status == 0 )) || break
  done
  echo "$report"
  [[ $report == *" failures=0" ]] && (( status == 0 ))
}

consumer() {
  local work="$output/consumer" archive="$output/consumer/zparq.tar.gz" mode hash package
  mkdir -p "$work/project"
  cp -- "$validation/consumer/build.zig" "$validation/consumer/build.zig.zon" "$validation/consumer/main.zig" "$work/project/"
  (cd "$root" && git ls-files --cached --others --exclude-standard -z | tar --null -czf "$archive" --transform 's,^,zparq/,' -T -) || return 1
  (cd "$work/project" && "$zig" fetch --save=zparq "file://$archive") || return 1
  hash=$(sed -n 's/.*\.hash = "\(.*\)".*/\1/p' "$work/project/build.zig.zon")
  package="$work/project/zig-pkg/$hash"
  # The fetched package holds exactly the files that build.zig.zon's .paths
  # names; a later .paths edit that adds or drops a path fails here.
  # The package's own list of shipped paths, read from build.zig.zon.
  local -a package_paths
  mapfile -t package_paths < <(sed -n '/\.paths = \.{/,/}/p' "$root/build.zig.zon" | grep -o '"[^"]*"' | tr -d '"')
  (( ${#package_paths[@]} )) || { echo "no .paths in build.zig.zon"; return 1; }
  (cd "$root" && git ls-files --cached --others --exclude-standard -- "${package_paths[@]}") | LC_ALL=C sort >"$work/expected-paths.txt"
  (cd "$package" && find . -type f | sed 's|^\./||' | LC_ALL=C sort) >"$work/fetched-paths.txt" || return 1
  diff "$work/expected-paths.txt" "$work/fetched-paths.txt" || { echo "the fetched files differ from the .paths of build.zig.zon"; return 1; }
  for mode in $consumer_modes; do
    (cd "$work/project" && "$zig" build run -Doptimize="$(zig_optimize "$mode")" --cache-dir "$validation/.zig-cache" -p "$work/out-$mode" -- "$root/tests/data/nested.parquet") >"$work/$mode.txt" || return 1
    # The whole output, one line per leaf of the file, against the recorded lines.
    cmp -s "$work/$mode.txt" "$validation/consumer/expected.txt" || { echo "unexpected output in $mode:"; diff "$validation/consumer/expected.txt" "$work/$mode.txt"; return 1; }
  done
  echo "the fetched package ($(wc -l <"$work/fetched-paths.txt") files) builds and reads in: $consumer_modes"
}

corpus_passing() {
  [[ -n $corpus ]] || return 0
  awk -F'\t' -v dir="$corpus" '!/^#/ && $2 == "pass" { print dir "/" $1 }' "$validation/conformance/expected.tsv"
}

# Removes the data of a suite's earlier builds from FOLDER. kcov names the folder of a
# program after its checksum and merges all that it finds, so the lines of an old build
# would count as well.
forget_coverage() { # FOLDER
  local old part file
  for old in "$1"/*.????????/; do
    [[ -d $old ]] || continue
    for part in data/js data metadata ""; do
      for file in "$old$part"/*; do [[ -f $file ]] && rm -f -- "$file"; done
      rmdir -- "$old$part" || return 1
    done
  done
}

coverage() {
  (cd "$validation" && "$zig" build unit-coverage -j"$jobs" -p "$validation/zig-out/coverage" --cache-dir "$validation/.zig-cache") || return 1
  local suite
  # The per-suite data is only the input of the merge: it lives in the build output,
  # reset by each run, so the run record keeps the merged report alone.
  mkdir -p "$output/coverage" "$validation/zig-out/kcov"
  for suite in internal public; do
    forget_coverage "$validation/zig-out/kcov/$suite" || return 1
    "$bin/kcov" --clean --include-path="$root/src" "$validation/zig-out/kcov/$suite" "$validation/zig-out/coverage/coverage/$suite" >/dev/null || return 1
  done
  "$bin/kcov" --merge "$output/coverage/merged" "$validation/zig-out/kcov/internal" "$validation/zig-out/kcov/public" >/dev/null || return 1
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

# The real-world settings of the modes that check or time the quick, standard, or full tier.
real_setup() {
  real_tier=${tier:-quick}
  real_check=("$python" -I -B "$checks/real_data.py")
  real_common=(--zparq "$safe/bin/zparq-stream" --corpus "$real_dir/corpus.tsv" --tier "$real_tier" --expected "$validation/real/expected.tsv" --real "$real_dir" "${skip[@]}")
  real_timed=(--zparq "$fast/bin/zparq-stream" --corpus "$real_dir/corpus.tsv" --tier "$real_tier" --expected "$validation/real/expected.tsv" --real "$real_dir" "${skip[@]}")
}

# timing_lock CMD...: runs CMD holding the machine-wide timing lock, so timing runs
# from different checkouts never overlap. It waits at most 20 minutes and then fails
# with the lock named; never run this script itself under the lock, or its timing
# stages wait on their own parent.
timing_lock() {
  flock -w 1200 -E 75 /var/tmp/zparq-real-time.lock "$@"
  local status=$?
  (( status == 75 )) && echo "the timing lock /var/tmp/zparq-real-time.lock stayed busy for 20 minutes; another timing run holds it (or this run was started under it)" >&2
  return "$status"
}

# The checks that read the checked build's outputs; $1 declares each stage.
real_checks() {
  "$1" real-selftest "$safe/bin/zparq-stream" -- "${real_check[@]}" selftest --zparq "$safe/bin/zparq-stream" --fixtures "$root/tests/data"
  "$1" real-values "$real_dir/corpus.tsv" -- "${real_check[@]}" values "${real_common[@]}"
  # The peak of the build that users run, which is also the shorter way to read long files.
  "$1" real-memory "$real_dir/corpus.tsv" "$fast/bin/zparq-stream" -- "${real_check[@]}" memory "${real_timed[@]}" "${memory_flags[@]}"
}

# The instructions and the peak of the build that users run, against the recorded ones.
# Neither depends on what else the machine does, so the stage runs beside others.
work_stage() {
  parallel_stage real-work "$real_dir/corpus.tsv" "$fast/bin/zparq-stream" "$(command -v perf || echo perf)" -- "$python" -I -B "$checks/work.py" --bin "$fast/bin" --real "$real_dir" --table "$validation/real/work.tsv"
}

# Timing runs from every checkout on this machine take one lock, so two runs never
# load the machine at once and skew each other's ratios. The stage runs alone.
real_time() {
  stage real-time "$real_dir/corpus.tsv" "$fast/bin/zparq-stream" -- timing_lock "${real_check[@]}" time "${real_timed[@]}" --fixture "$root/tests/data/flat_plain.parquet" --rounds 3
}

# Dictionary output: byte-array fields as dictionaries, their values against PyArrow's
# read_dictionary, then their peak and time against the same reader under the lock.
# View output: byte-array fields as binary and utf-8 view arrays, their digests against
# PyArrow's plain values. The interop check reads the same streams through PyArrow and DuckDB.
real_view() {
  "$1" real-view-values "$real_dir/corpus.tsv" -- "${real_check[@]}" view-values --zparq "$safe/bin/zparq-stream" --corpus "$real_dir/corpus.tsv" --tier "$real_tier" --expected "$validation/real/expected.tsv" --real "$real_dir" "${skip[@]}"
}

real_dictionary_values() {
  "$1" real-dictionary-values "$real_dir/corpus.tsv" -- "${real_check[@]}" dictionary-values --zparq "$safe/bin/zparq-stream" --corpus "$real_dir/corpus.tsv" --tier "$real_tier" --expected "$validation/real/dictionary.tsv" --real "$real_dir" "${skip[@]}"
}

real_dictionary_cost() {
  stage real-dictionary-cost "$real_dir/corpus.tsv" "$fast/bin/zparq-stream" -- timing_lock "${real_check[@]}" dictionary-cost --zparq "$fast/bin/zparq-stream" --corpus "$real_dir/corpus.tsv" --tier "$real_tier" --expected "$validation/real/dictionary.tsv" --real "$real_dir" --fixture "$root/tests/data/flat_plain.parquet" --rounds 3 "${skip[@]}"
}

# The peers of tools/peers, each full-file streaming every column, over the files of
# the tier. Outcomes and ratios are recorded in validation/real/peers.tsv; the timed pass
# runs one thread each under a one-core quota, the default-threads pass reports under two.
peer_setup() {
  real_peers=("$python" -I -B "$checks/real_peers.py")
  real_peer_args=(--zparq "$fast/bin/zparq-stream" --bin "$bin" --real "$real_dir" --corpus "$real_dir/corpus.tsv" --tier "$real_tier" --expected "$validation/real/expected.tsv" --peers-table "$validation/real/peers.tsv")
  peer_requirements=("$real_dir/corpus.tsv" "$fast/bin/zparq-stream" "$bin/arrow-cpp-stream" "$bin/parquet-rs-stream" "$bin/clickhouse-local" "$bin/peer-python")
}

# The outcomes against the pinned corpus, in both layouts; $1 declares each stage.
conformance_outcomes() {
  local bless_flag=()
  (( bless )) && bless_flag=(--bless)
  "$1" conformance "$python" "$bin/parquet-rs-dump" "${corpus:-parquet-testing}" -- "$python" -B "$checks/oracles.py" conformance --zparq "$safe/bin/zparq-dump" --parquet-rs "$bin/parquet-rs-dump" --corpus "$corpus" --expected "$validation/conformance/expected.tsv" "${bless_flag[@]}"
  "$1" shapes "$python" "$bin/parquet-rs-dump" "${shapes:-the writers of write_shapes.py}" -- "$python" -B "$checks/oracles.py" conformance --zparq "$safe/bin/zparq-dump" --parquet-rs "$bin/parquet-rs-dump" --corpus "$shapes" --expected "$validation/shapes/expected.tsv" "${bless_flag[@]}"
  # A serial stage waits for the stages declared before it, so the record reads the outcomes the blessing wrote.
  stage conformance-record "$python" "$bin/parquet-rs-dump" "${corpus:-parquet-testing}" -- "$python" -B "$checks/oracles.py" conformance --zparq "$safe/bin/zparq-dump" --zparq-layout record --parquet-rs "$bin/parquet-rs-dump" --corpus "$corpus" --expected "$validation/conformance/expected.tsv" --overrides "$validation/conformance/expected-record.tsv"
  "$1" shapes-record "$python" "$bin/parquet-rs-dump" "${shapes:-the writers of write_shapes.py}" -- "$python" -B "$checks/oracles.py" conformance --zparq "$safe/bin/zparq-dump" --zparq-layout record --parquet-rs "$bin/parquet-rs-dump" --corpus "$shapes" --expected "$validation/shapes/expected.tsv"
}

# The files of write_shapes.py through the other checks of a reader and a writer.
shapes_stages() {
  local need="${shapes:-the writers of write_shapes.py}"
  parallel_stage shapes-values "$python" "$need" -- "$python" -B "$checks/compare_pyarrow.py" --record --dump "$safe/bin/zparq-dump" "${shape_files[@]}"
  parallel_stage shapes-ipc "$python" "$need" -- "$python" -B "$checks/ipc_check.py" --write "$safe/bin/zparq-ipc-write" --rewrite "$safe/bin/zparq-ipc-rewrite" --directory "$output/shapes-ipc" "${shape_files[@]}"
  parallel_stage shapes-written "$python" "$bin/parquet-rs-dump" "$need" -- "$python" -B "$checks/check_record_writer.py" --record-write "$safe/bin/zparq-record-write" --directory "$output/shapes-written" --oracles "$checks/oracles.py" --zparq-dump "$safe/bin/zparq-dump" --parquet-rs-dump "$bin/parquet-rs-dump" "${shape_files[@]}"
}

# The record-writer and ipc stages, declared by dev and by integration. record-writer
# takes the same files in both modes; ipc takes the files of its mode.
record_writer_stage() {
  write_records record-writer ""
  if (( deep )); then
    write_records record-writer-uncompressed "--uncompressed"
    write_records record-writer-encodings "--auto-encodings"
  fi
}

write_records() { # PREFIX OPTIONS
  local part
  for ((part = 0; part < jobs; part++)); do
    parallel_stage "$1-$((part + 1))" "$python" "$safe/bin/zparq-record-write" "$bin/parquet-rs-dump" "$real_dir/corpus.tsv" -- "$python" -B "$checks/check_record_writer.py" --record-write "$safe/bin/zparq-record-write" --options="$2" --directory "$output/$1-$((part + 1))" --part "$part/$jobs" --corpus "$real_dir/corpus.tsv" --real "$real_dir" --tier quick "${skip_written[@]}" --oracles "$checks/oracles.py" --zparq-dump "$safe/bin/zparq-dump" --parquet-rs-dump "$bin/parquet-rs-dump" "${record_fixtures[@]}"
  done
}

ipc_stage() {
  parallel_stage ipc "$python" "$safe/bin/zparq-ipc-write" "$safe/bin/zparq-ipc-rewrite" -- "$python" -B "$checks/ipc_check.py" --write "$safe/bin/zparq-ipc-write" --rewrite "$safe/bin/zparq-ipc-rewrite" --directory "$output/ipc" "$@"
}

# Runs one `validate` sweep as `jobs` stages, PREFIX-1 to PREFIX-N. Each stage reads
# every file and runs its part of the cases (`--part K/N`: the failure points or byte
# offsets whose position modulo N is K), so the stages together run each case once
# and take about the same time.
validate_shards() {
  local prefix=$1 shard
  local -a args=() needs=("$safe/bin/validate")
  [[ $prefix == corpus-* ]] && needs+=("${corpus:-parquet-testing}")
  shift
  while [[ $1 != -- ]]; do args+=("$1"); shift; done
  shift
  for ((shard = 0; shard < jobs; shard++)); do
    parallel_stage "$prefix-$((shard + 1))" "${needs[@]}" -- "$safe/bin/validate" "${args[@]}" --part "$shard/$jobs" "$@"
  done
}

# Each build draws its own random cases, so runs over a changing library cover new ones.
draw_seed() {
  [[ -n $seed ]] || seed=$(( $(cksum <"$safe/bin/validate" | cut -d' ' -f1) % 1000000 ))
}

# The prune stages: one per job, side by side. They take their input files from one
# shared list, largest first, so each takes more while the others work, and each file
# draws its cases from its own seed. PREFIX names the stages (PREFIX-1 to PREFIX-N), TIER
# is the corpus tier, and SCOPE is written (each file as written) or all (with its
# page-indexed copies); the files follow.
prune_stages() {
  local prefix=$1 tier_name=$2 scope=$3 shard
  local -a variants=()
  shift 3
  if [[ $scope == written ]]; then variants=(--as-written --cases 24); else variants=(--cases "$prune_cases" --copy-limit "$copy_limit" "${skip[@]}"); fi
  mkdir -p "$output/$prefix-claims"
  for ((shard = 0; shard < jobs; shard++)); do
    parallel_stage "$prefix-$((shard + 1))" "$python" "$safe/bin/zparq-prune" "$safe/bin/zparq-rewrite" "$real_dir/corpus.tsv" -- "$python" -B "$checks/prune_check.py" --prune "$safe/bin/zparq-prune" --rewrite "$safe/bin/zparq-rewrite" --directory "$output/$prefix-$((shard + 1))" --shard "$shard/$jobs" --claims "$output/$prefix-claims" "${variants[@]}" --corpus "$real_dir/corpus.tsv" --real "$real_dir" --tier "$tier_name" "$@"
  done
}

safe="$validation/zig-out/safe"
fast="$validation/zig-out/fast"
passed="$validation/zig-out/passed"
zig_version="zig $("$zig" version)"
# A shell function that runs as a parallel stage runs in a bash of its own (see execute),
# so the values and helpers it uses are exported.
export root validation output jobs consumer_modes zig
export -f zig_optimize
echo "run directory: $output"
stage build "$validation/build.zig" -- build
for mode in "${modes[@]}"; do
  case $mode in
    dev)
      real_setup
      fast_build_stage
      conformance_outcomes parallel_stage
      real_checks parallel_stage
      parallel_stage bench-test "$python" -- "$python" -B "$root/bench/bench_test.py"
      parallel_stage stats "$corpus/data/floating_orders_nan_count.parquet" -- "$safe/bin/validate" stats "$corpus/data/floating_orders_nan_count.parquet"
      record_writer_stage
      ipc_stage "${record_fixtures[@]}"
      parallel_stage prune "$python" "$safe/bin/zparq-prune" "$safe/bin/zparq-rewrite" -- "$python" -B "$checks/prune_check.py" --prune "$safe/bin/zparq-prune" --rewrite "$safe/bin/zparq-rewrite" --directory "$output/prune" --cases 12 "$root/tests/data/pruning.parquet"
      work_stage
      ;;
    consumer)
      parallel_stage consumer "$validation/consumer/build.zig" -- consumer
      ;;
    tools)
      stage tools-check "$root/tools/install.sh" -- bash "$root/tools/install.sh" check all
      stage tools-test "$root/tools/install.sh" -- bash "$checks/tools_test.sh"
      ;;
    integration)
      stage unit-budget "$validation/build.zig" -- unit_budget
      stage unit-seeds "$validation/build.zig" -- unit_seeds
      # The vector code compiles to other instructions for a processor without AVX2.
      parallel_stage unit-baseline "$root/build.zig" -- unit_baseline
      parallel_stage selftest "$python" -- bash -c "cd '$checks' && '$python' -B oracles_test.py && '$python' -B compare_test.py && '$python' -B features.py '$root' && '$python' -B prune_check.py --selftest && '$python' -B check_record_writer.py --selftest && '$python' -B stage_key.py --selftest && cd '$validation' && '$zig' build validate-test -j'$jobs' --cache-dir '$validation/.zig-cache'"
      parallel_stage values "$python" "$safe/bin/zparq-dump" -- "$python" -B "$checks/compare_pyarrow.py" --dump "$safe/bin/zparq-dump" "${fixtures[@]}" "${inputs[@]}"
      parallel_stage oracles "$python" "$bin/parquet-rs-dump" "$safe/bin/zparq-dump" -- "$python" -B "$checks/oracles.py" compare --zparq "$safe/bin/zparq-dump" --parquet-rs "$bin/parquet-rs-dump" "${fixtures[@]}" "${inputs[@]}"
      parallel_stage stream "$python" "$safe/bin/zparq-dump" -- "$python" -B "$checks/compare_pyarrow.py" --stream --allow-unsupported --dump "$safe/bin/zparq-dump" "${fixtures[@]}" "${inputs[@]}"
      parallel_stage rows "$python" "$safe/bin/zparq-dump" -- "$python" -B "$checks/compare_pyarrow.py" --rows --dump "$safe/bin/zparq-dump" "${fixtures[@]}" "${inputs[@]}"
      parallel_stage record-values "$python" "$safe/bin/zparq-dump" -- "$python" -B "$checks/compare_pyarrow.py" --record --dump "$safe/bin/zparq-dump" "${fixtures[@]}" "${inputs[@]}"
      parallel_stage record-tiny "$python" "$safe/bin/zparq-dump" -- "$python" -B "$checks/compare_pyarrow.py" --record --record-rows 1 --dump "$safe/bin/zparq-dump" "${fixtures[@]}" "${inputs[@]}"
      parallel_stage record-identity "$python" "$safe/bin/zparq-dump" -- "$python" -B "$checks/record_identity.py" --dump "$safe/bin/zparq-dump" --record-rows 1 "${fixtures[@]}" "${inputs[@]}"
      parallel_stage record-oracles "$python" "$bin/parquet-rs-dump" "$safe/bin/zparq-dump" -- "$python" -B "$checks/oracles.py" compare --zparq "$safe/bin/zparq-dump" --zparq-layout record --parquet-rs "$bin/parquet-rs-dump" "${fixtures[@]}" "${inputs[@]}"
      parallel_stage record-oracles-tiny "$python" "$bin/parquet-rs-dump" "$safe/bin/zparq-dump" -- "$python" -B "$checks/oracles.py" compare --zparq "$safe/bin/zparq-dump" --zparq-layout record:1 --parquet-rs "$bin/parquet-rs-dump" "${fixtures[@]}" "${inputs[@]}"
      parallel_stage leak-control "$safe/bin/validate" -- bash -c 'out=$("$1" leaks --forced-leak "$2" 2>&1); status=$?; sed "s/^/control: /" <<<"$out"; [ "$status" -eq 1 ] && grep -q "^FAIL.*leak" <<<"$out"' _ "$safe/bin/validate" "$root/tests/data/flat_plain.parquet"
      parallel_stage interop "$python" "$safe/lib/libzparq_interop.so" -- "$python" -B "$checks/interop_check.py" "$safe/lib/libzparq_interop.so"
      parallel_stage writer "$python" "$bin/parquet-rs-dump" "$safe/bin/zparq-rewrite" -- "$python" -B "$checks/verify_writer.py" --rewrite "$safe/bin/zparq-rewrite" --parquet-rs "$bin/parquet-rs-dump" --directory "$output/writer" --rows "$writer_rows"
      parallel_stage writer-2049 "$python" "$bin/parquet-rs-dump" "$safe/bin/zparq-rewrite" -- "$python" -B "$checks/verify_writer.py" --rewrite "$safe/bin/zparq-rewrite" --parquet-rs "$bin/parquet-rs-dump" --directory "$output/writer-2049" --rows 2049
      parallel_stage records "$python" "$safe/lib/libzparq_interop.so" -- "$python" -B "$checks/record_check.py" --library "$safe/lib/libzparq_interop.so" --rewrite "$safe/bin/zparq-rewrite" --directory "$output/records"
      parallel_stage layout "$python" "$safe/bin/zparq-record-write" -- "$python" -B "$checks/check_layout.py" --record-write "$safe/bin/zparq-record-write" --directory "$output/layout"
      parallel_stage ingestion "$python" "$safe/bin/zparq-ingest" "$bin/arrow-cpp-rewrite" -- "$python" -B "$checks/check_ingestion.py" --ingest "$safe/bin/zparq-ingest" --rewrite "$safe/bin/zparq-rewrite" --cpp "$bin/arrow-cpp-rewrite" --directory "$output/ingestion" "${flat_fixtures[@]}"
      ipc_stage "${fixtures[@]}" "${inputs[@]}"
      record_writer_stage
      shapes_stages
      prune_stages prune quick written "${fixtures[@]}" "${shape_files[@]}" "${inputs[@]}"
      validate_shards leaks leaks --max-failures "$failures" -- "${fixtures[@]}" "${inputs[@]}"
      draw_seed
      validate_shards random random --seed "$seed" --cases "$random_cases" --
      parallel_stage random-peers "$python" "$bin/parquet-rs-dump" "$safe/bin/validate" "$safe/bin/zparq-dump" -- "$python" -B "$checks/random_check.py" --validate "$safe/bin/validate" --zparq "$safe/bin/zparq-dump" --parquet-rs "$bin/parquet-rs-dump" --directory "$output/random" --seed "$seed"
      for (( part = 0; part < jobs; part++ )); do
        parallel_stage "foreign-$((part + 1))" "$python" "$safe/lib/libzparq_interop.so" -- env POLARS_MAX_THREADS=1 "$python" -B "$checks/foreign_check.py" --library "$safe/lib/libzparq_interop.so" --directory "$output/foreign-$((part + 1))" --seed "$seed" --cases "$foreign_cases" --part "$part/$jobs"
      done
      parallel_stage sources "$safe/bin/validate" -- "$safe/bin/validate" sources "${fixtures[@]}" "${shape_files[@]}" "${inputs[@]}"
      parallel_stage allocators "$safe/bin/validate" -- "$safe/bin/validate" allocators "${fixtures[@]}" "${inputs[@]}"
      parallel_stage single-stream "$safe/bin/validate" -- "$safe/bin/validate" single-stream "${fixtures[@]}" "${shape_files[@]}" "${inputs[@]}"
      validate_shards corrupt corrupt --max-offsets "$offsets" -- "${fixtures[@]}" "${inputs[@]}"
      parallel_stage consumer "$validation/consumer/build.zig" -- consumer
      ;;
    conformance)
      conformance_outcomes parallel_stage
      parallel_stage corpus-single-stream "${corpus:-parquet-testing}" -- bash -c "find '$corpus' -name '*.parquet' | LC_ALL=C sort | xargs -d '\n' '$safe/bin/validate' single-stream"
      mapfile -t corpus_files < <([[ -z $corpus ]] || find "$corpus" -name '*.parquet' | LC_ALL=C sort)
      validate_shards corpus-leaks leaks --max-failures "$corpus_cases" -- "${corpus_files[@]}"
      mapfile -t corpus_pass < <(corpus_passing)
      validate_shards corpus-corrupt corrupt --max-offsets "$corpus_cases" -- "${corpus_pass[@]}"
      parallel_stage corpus-sources "${corpus:-parquet-testing}" -- bash -c "find '$corpus' -name '*.parquet' | LC_ALL=C sort | xargs -d '\n' '$safe/bin/validate' sources"
      ;;
    mutate)
      mapfile -t mutation_inputs < <(printf '%s\n' "${fixtures[@]}" "${shape_files[@]}" "$shapes"/*.arrow; corpus_passing)
      draw_seed
      stage mutate "$python" "$bin/parquet-rs-dump" "${corpus:-parquet-testing}" "$safe/bin/validate" "$safe/bin/zparq-dump" "$checks/oracles.py" -- bash "$checks/mutate.sh" "$safe/bin" "$python" "$checks/oracles.py" "$bin/parquet-rs-dump" "$validation/mutate/rules.tsv" "$output/mutate" "$seed" "$duration" "$jobs" "${mutation_inputs[@]}"
      ;;
    coverage)
      stage coverage "$bin/kcov" "$python" -- coverage
      ;;
    real)
      real_setup
      fast_build_stage
      # With --deep, the long files are read by PyArrow too, which needs gigabytes for
      # them: each of these stages then runs alone, with all of --memory.
      reading=parallel_stage
      (( deep )) && reading=stage
      real_checks "$reading"
      real_view "$reading"
      real_dictionary_values "$reading"
      prune_stages prune-real "$real_tier" all "${fixtures[@]}"
      work_stage
      if (( deep )); then
        real_time
        real_dictionary_cost
      fi
      if (( deep )) && [[ $real_tier == full ]]; then
        stage real-cold "$real_dir/corpus.tsv" "$fast/bin/zparq-stream" -- "${real_check[@]}" cold "${real_timed[@]}"
      fi
      ;;
    peers)
      real_setup
      fast_build_stage
      peer_setup
      stage real-peers-values "${peer_requirements[@]}" -- "${real_peers[@]}" values "${real_peer_args[@]}"
      stage real-peers "${peer_requirements[@]}" -- timing_lock systemd-run --user --scope -q -p CPUQuota=100% -p MemoryMax=4G -- "${real_peers[@]}" time "${real_peer_args[@]}" --rounds 3
      stage real-peers-default "${peer_requirements[@]}" -- timing_lock systemd-run --user --scope -q -p CPUQuota=200% -p MemoryMax=4G -- "${real_peers[@]}" time "${real_peer_args[@]}" --rounds 3 --default-threads
      ;;
  esac
done
drain
rm -f -- "$results"/*
rmdir -- "$results"

state=pass
grep -qP '\tfail\t' "$stages" && state=fail
# Every declared stage must have a result: one that left none has not passed.
if (( $(wc -l <"$stages") != ${#order[@]} )); then
  echo "only $(wc -l <"$stages") of ${#order[@]} stages left a result" >&2
  state=fail
fi
if [[ $state == pass ]] && grep -qP '\tunavailable\t' "$stages"; then
  state=incomplete
  (( strict )) && state=fail
fi
# A passing run keeps its logs, stages.tsv, and report.json. The Parquet files that the
# writer, ingestion, and record checks wrote, and the consumer's archive, are kept only
# so that a failed run can be diagnosed.
if [[ $state == pass ]]; then
  for file in "$output"/writer/*.parquet "$output"/writer-2049/*.parquet "$output"/ingestion/*.parquet "$output"/record-writer*/*.parquet "$output"/records/*.parquet "$output"/ipc/*.arrow "$output"/shapes-ipc/*.arrow "$output"/shapes-written/*.parquet "$output"/layout/*.parquet "$output"/random/*.parquet "$output"/random/*.arrow; do
    [[ -f $file ]] && rm -f -- "$file"
  done
  rm -f -- "$output/consumer/zparq.tar.gz"
fi
python3 -B - "$output" "$root" "$state" "${modes[*]}" "${seed:-0}" "$duration" "$jobs" "$memory" "$strict" "$bless" "$tier" "${inputs[@]}" <<'EOF'
import json, os, pathlib, re, subprocess, sys
output, root, state, modes = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
seed, duration, jobs, memory, strict, bless, tier = sys.argv[5:12]
inputs = sys.argv[12:]
def run(*argv):
    # None when the command cannot run, so the identity records it as unavailable.
    # Only the end is stripped: a `git status --porcelain` line starts with a space.
    try:
        return subprocess.run(argv, cwd=root, capture_output=True, text=True, timeout=30).stdout.rstrip()
    except Exception:
        return None
peers = {}
for receipt in pathlib.Path(root, "tools/.local/installs").glob("*/current/receipt.tsv"):
    fields = dict(line.split("\t", 1) for line in receipt.read_text().splitlines() if "\t" in line)
    peers[fields.get("peer", receipt.parent.parent.name)] = {"version": fields.get("version"), "identity": fields.get("identity")}
stages = []
for line in (output / "stages.tsv").read_text().splitlines():
    name, stage_state, seconds, summary = (line.split("\t") + [""] * 4)[:4]
    # A stage's last line ends in its counts, such as "checks=220 skipped=4 failures=0";
    # only whole words of that form count, not outcome names with colons or hyphens.
    log = output / f"{name}.log"
    last = next((text for text in reversed(log.read_text(errors="replace").splitlines() if log.exists() else []) if text.strip()), "")
    counts = {key: int(value) for key, value in re.findall(r"(?:^|\s)([a-z_]+)=(\d+)(?=\s|$)", last)}
    stages.append({"name": name, "state": stage_state, "seconds": float(seconds or 0), "summary": summary, "counts": counts, "log": f"{name}.log"})
changed = run("git", "status", "--porcelain")
report = {
    "schema": 2,
    "state": state,
    "modes": modes.split(),
    "options": {
        "seed": int(seed),
        "duration": float(duration),
        "jobs": int(jobs),
        "memory_gib": int(memory),
        "strict": strict == "1",
        "bless": bless == "1",
        "tier": tier or None,
        "inputs": inputs,
    },
    "identity": {
        "revision": run("git", "rev-parse", "--verify", "-q", "HEAD") or "unavailable",
        "changed": "unavailable" if changed is None else [line[3:] for line in changed.splitlines()],
        "zig": run(os.environ.get("ZPARQ_ZIG", "zig"), "version") or "unavailable",
        "peers": peers,
    },
    "stages": stages,
}
(output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
EOF
# A report that was not written fails the run, whatever the stages said.
(( $? )) && { echo "the report step failed: no report.json" >&2; state=fail; }
echo "state: $state ($output/report.json)"
[[ $state == pass ]]
