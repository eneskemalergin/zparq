#!/usr/bin/env bash
# One fuzzing campaign: `validate fuzz` in JOBS processes side by side, each followed by
# the other readers on the cases it kept (oracles.py judge).
#
#   bash mutate.sh BIN PYTHON ORACLES PARQUET_RS_DUMP RULES DIR SEED SECONDS JOBS FILE...
#
# BIN holds zparq's adapters and validator. DIR gets the kept cases, and keeps them when
# the campaign fails. A crash prints the case and the command that repeats it.
set -uo pipefail
bin=$1 python=$2 oracles=$3 peer=$4 rules=$5 directory=$6 seed=$7 seconds=$8 jobs=$9
shift 9
# A larger file repeats what the small ones hold, and takes the time of a hundred of them.
files=()
for file in "$@"; do (( $(stat -L -c %s -- "$file") <= 65536 )) && files+=("$file"); done
mkdir -p "$directory"
pids=() status=0
# One part: its share of the cases, then the other readers on those it kept.
part() {
  local code
  "$bin/validate" fuzz --seed "$seed" --seconds "$seconds" --part "$1/$jobs" --keep "$directory" "${files[@]}" >"$directory/part-$1.log" 2>&1
  code=$?
  if (( code > 1 )); then
    echo "FAIL	case $(tr -dc 0-9 <"$directory/at-$1") ended the reader (exit $code); again with: validate fuzz --seed $seed --case $(tr -dc 0-9 <"$directory/at-$1") ${files[*]}"
  fi
  "$python" -B "$oracles" judge --zparq "$bin/zparq-dump" --parquet-rs "$peer" --rules "$rules" --workers 2 "$directory/cases-$1.tsv" || code=1
  return "$code"
}
for (( k = 0; k < jobs; k++ )); do
  part "$k" >"$directory/judged-$k.log" 2>&1 &
  pids+=("$!")
done
for (( k = 0; k < jobs; k++ )); do
  wait "${pids[k]}" && continue
  status=1
  grep -hv '^cases=' "$directory/part-$k.log" "$directory/judged-$k.log" | tail -30
done
cat "$directory"/part-*.log "$directory"/judged-*.log | awk -v seed="$seed" '/^cases=/ { judged = /unexplained=/; for (i = 1; i <= NF; i++) { split($i, pair, "="); sum[judged, pair[1]] += pair[2] } }
  END { printf "seed=%s cases=%d failures=%d refused=%d same=%d changed=%d judged=%d unexplained=%d\n", seed, sum[0, "cases"], sum[0, "failures"], sum[0, "refused"], sum[0, "same"], sum[0, "changed"], sum[1, "cases"], sum[1, "unexplained"]
    exit sum[1, "cases"] == 0 }' || { echo "no case reached the other readers"; status=1; }
if (( status == 0 )); then
  for file in "$directory"/case-*.parquet; do [[ -f $file ]] && rm -f -- "$file"; done
fi
exit "$status"
