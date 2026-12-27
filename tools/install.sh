#!/usr/bin/env bash
# Installs the pinned comparison peers and checks them.
#
#   bash tools/install.sh status
#   bash tools/install.sh build PEER... | all   [--jobs N] [--keep-work]
#   bash tools/install.sh check PEER... | all
#
# Each peer builds into tools/.local/installs/PEER/VERSION-IDENTITY and is
# published as links in tools/bin only after its smoke check passes. The
# identity covers the pins, the recipe, the adapter sources, the compiler, and
# the identities of the peers it needs, so changing any of them builds a new
# installation; an unchanged one is reused. Installations are never deleted:
# a superseded one stays where it is, and a failed one is renamed *.failed-TIME.
set -euo pipefail

# shellcheck source=tools/common.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
# shellcheck source=tools/versions.sh
source "$TOOLS_DIR/versions.sh"
# shellcheck source=tools/recipes.sh
source "$TOOLS_DIR/recipes.sh"

HELPERS=(fetch fetch_rpms extract_rpms adapter_files copy_adapter pyarrow_dir peer_python stream_smoke_run zig_parquet_zig)

known_peer() { local p; for p in "${PEERS[@]}"; do [[ $p == "$1" ]] && return 0; done; return 1; }

installed_prefix() {
  local link="$INSTALLS_DIR/$1/current"
  [[ -L $link ]] || return 1
  realpath -e -- "$link"
}

# Prints the definitions of the shared helpers that the given recipe functions
# reach: the helpers they name, and the helpers those name in turn.
reached_helpers() {
  local text name grew=1
  local -A reached=()
  text=$(declare -f "$@")
  while (( grew )); do
    grew=0
    for name in "${HELPERS[@]}"; do
      [[ -z ${reached[$name]:-} ]] || continue
      if grep -qw -- "$name" <<<"$text"; then
        reached[$name]=1
        text+=$'\n'$(declare -f "$name")
        grew=1
      fi
    done
  done
  for name in "${HELPERS[@]}"; do
    [[ -z ${reached[$name]:-} ]] || declare -f "$name"
  done
  return 0
}

# IDENTITIES holds the identity of each peer hashed by this shell. A dependency is
# hashed before the peers that need it, outside any $(...), so each identity is
# computed once per run even when several peers share it.
declare -A IDENTITIES=()

identity_of() {
  local peer=$1 adapter dep file part
  local -a functions=()
  [[ -v IDENTITIES[$peer] ]] && return 0
  for dep in $(recipe "$peer" depends); do identity_of "$dep"; done
  for part in version depends programs adapter pins build smoke; do functions+=("$(recipe_fn "$peer" "$part")"); done
  IDENTITIES[$peer]=$({
    printf 'schema\t1\npeer\t%s\n' "$peer"
    reached_helpers "${functions[@]}"
    declare -f "${functions[@]}"
    recipe "$peer" pins
    adapter=$(recipe "$peer" adapter)
    if [[ -n $adapter ]]; then
      while IFS= read -r file; do
        printf 'file\t%s\t%s\n' "$file" "$(sha256sum -- "$PEERS_DIR/$adapter/$file" | cut -d' ' -f1)"
      done < <(adapter_files "$adapter")
    fi
    for dep in $(recipe "$peer" depends); do
      printf 'depends\t%s\t%s\n' "$dep" "${IDENTITIES[$dep]}"
    done
  } | sha256sum | cut -d' ' -f1)
}

identity() { identity_of "$1" && printf '%s\n' "${IDENTITIES[$1]}"; }

prefix_for() {
  local slug
  slug=$(recipe "$1" version | tr -c 'A-Za-z0-9.\n' '-' | tr -s '-')
  printf '%s/%s/%s-%s' "$INSTALLS_DIR" "$1" "${slug%-}" "${2:0:12}"
}

# A recipe's smoke check runs in a new shell with errexit. Bash turns errexit off
# inside a function that is tested with || or if, and smoke is always called
# that way, so a failing step inside a recipe would not stop its check.
smoke() {
  local peer=$1 prefix=$2 work status=0
  work_create "smoke-$peer" work
  bash -e -c 'source "$1"; recipe "$2" smoke "$3" "$4"' _ "$TOOLS_DIR/install.sh" "$peer" "$prefix" "$work" || status=1
  if (( status )); then
    KEEP_WORK=1 finish_work "$work"
  else
    finish_work "$work"
  fi
  return "$status"
}

publish() {
  local peer=$1 prefix=$2 program
  mkdir -p -- "$BIN_DIR"
  for program in $(recipe "$peer" programs); do
    [[ -x $prefix/bin/$program ]] || fail "$peer: program missing after build: $program"
    switch_link "$prefix/bin/$program" "$BIN_DIR/$program"
  done
  switch_link "$prefix" "$INSTALLS_DIR/$peer/current"
}

links_ok() {
  local peer=$1 prefix=$2 program
  for program in $(recipe "$peer" programs); do
    [[ -L $BIN_DIR/$program && $(realpath -e -- "$BIN_DIR/$program" 2>/dev/null) == "$(realpath -e -- "$prefix/bin/$program")" ]] || return 1
  done
}

write_receipt() {
  local peer=$1 prefix=$2 id=$3 dep
  {
    printf 'schema\t1\npeer\t%s\nversion\t%s\nidentity\t%s\nbuilt\t%s\nplatform\t%s\n' \
      "$peer" "$(recipe "$peer" version)" "$id" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$(uname -m)-$(uname -s | tr 'A-Z' 'a-z')"
    recipe "$peer" pins | sed 's/^/pin\t/'
    for dep in $(recipe "$peer" depends); do printf 'depends\t%s=%s\n' "$dep" "$(installed_prefix "$dep")"; done
  } >"$prefix/receipt.tsv"
}

build_peer() {
  local peer=$1 dep id prefix current work failed interrupted
  for dep in $(recipe "$peer" depends) $(check_depends_of "$peer"); do build_peer "$dep"; done
  identity_of "$peer"
  id=${IDENTITIES[$peer]}
  prefix=$(prefix_for "$peer" "$id")
  current=$(installed_prefix "$peer" || true)
  if [[ $current == "$prefix" && $(receipt_get "$prefix/receipt.tsv" identity) == "$id" ]] && links_ok "$peer" "$prefix"; then
    note "$peer: reused $(recipe "$peer" version)"
    return
  fi
  # Only a build that was killed leaves a prefix with no receipt; the lock rules out a build still running.
  if [[ -e $prefix && ! -e $prefix/receipt.tsv && $current != "$prefix" ]]; then
    interrupted="$prefix.interrupted-$(date -u +%Y%m%dT%H%M%SZ)"
    mv -- "$prefix" "$interrupted"
    note "$peer: moved an interrupted build aside to $interrupted"
  fi
  if [[ -e $prefix ]]; then
    [[ $(receipt_get "$prefix/receipt.tsv" identity) == "$id" ]] || fail "$peer: $prefix exists without a matching receipt; move it aside"
    smoke "$peer" "$prefix" || fail "$peer: smoke check failed for $prefix"
    publish "$peer" "$prefix"
    note "$peer: republished $prefix"
    return
  fi
  note "$peer: building $(recipe "$peer" version)"
  mkdir -p -- "$prefix"
  work_create "build-$peer" work
  local built=0
  set +e
  (set -e; recipe "$peer" build "$prefix" "$work")
  built=$?
  set -e
  if (( built != 0 )) || ! write_receipt "$peer" "$prefix" "$id"; then
    failed="$prefix.failed-$(date -u +%Y%m%dT%H%M%SZ)"
    mv -- "$prefix" "$failed"
    KEEP_WORK=1 finish_work "$work"
    fail "$peer: build failed; partial installation in $failed"
  fi
  finish_work "$work"
  if ! smoke "$peer" "$prefix"; then
    failed="$prefix.failed-$(date -u +%Y%m%dT%H%M%SZ)"
    mv -- "$prefix" "$failed"
    fail "$peer: smoke check failed; installation moved to $failed"
  fi
  publish "$peer" "$prefix"
  note "$peer: installed $prefix"
}

check_peer() {
  local peer=$1 id prefix dep
  prefix=$(installed_prefix "$peer") || { printf '%-16s missing\n' "$peer"; return 3; }
  identity_of "$peer"
  id=${IDENTITIES[$peer]}
  [[ $(receipt_get "$prefix/receipt.tsv" identity) == "$id" ]] || { printf '%-16s stale (pins, recipe, adapter, or compiler changed)\n' "$peer"; return 1; }
  links_ok "$peer" "$prefix" || { printf '%-16s links in %s do not point at %s\n' "$peer" "$BIN_DIR" "$prefix"; return 1; }
  for dep in $(check_depends_of "$peer"); do
    installed_prefix "$dep" >/dev/null || { printf '%-16s needs %s installed for its smoke check\n' "$peer" "$dep"; return 1; }
  done
  smoke "$peer" "$prefix" || { printf '%-16s smoke check failed\n' "$peer"; return 1; }
  printf '%-16s pass  %s\n' "$peer" "$(recipe "$peer" version)"
}

status_peer() {
  local peer=$1 prefix state others
  identity_of "$peer"
  if prefix=$(installed_prefix "$peer"); then
    if [[ $(receipt_get "$prefix/receipt.tsv" identity) == "${IDENTITIES[$peer]}" ]]; then state=current; else state=stale; fi
  else
    state=missing
  fi
  others=0
  if [[ -d $INSTALLS_DIR/$peer ]]; then
    others=$(find "$INSTALLS_DIR/$peer" -mindepth 1 -maxdepth 1 -type d | awk -v keep="${prefix:-}" '$0 != keep { n++ } END { print n + 0 }')
  fi
  printf '%-16s %-8s %-28s' "$peer" "$state" "$(recipe "$peer" version)"
  if (( others )); then printf ' %d superseded or failed' "$others"; fi
  printf '\n'
}

main() {
  local action=${1:-status} peer status=0 lock
  shift || true
  local -a targets=()
  while (( $# )); do
    case $1 in
      --jobs) [[ ${2:-} =~ ^[1-9][0-9]*$ ]] || usage_error '--jobs needs a positive integer'; JOBS=$2; shift 2 ;;
      --keep-work) KEEP_WORK=1; shift ;;
      all) targets+=("${PEERS[@]}"); shift ;;
      -*) usage_error "unknown option: $1" ;;
      *) known_peer "$1" || usage_error "unknown peer: $1 (one of: ${PEERS[*]})"; targets+=("$1"); shift ;;
    esac
  done
  mkdir -p -- "$INSTALLS_DIR"
  exec {lock}>"$LOCAL_DIR/install.lock"
  case $action in
    status)
      # Read without the lock, so it answers during a build. A receipt being written then can read as stale.
      for peer in "${PEERS[@]}"; do status_peer "$peer"; done
      ;;
    build)
      (( ${#targets[@]} )) || usage_error "build needs a peer or all"
      flock --nonblock --exclusive "$lock" || fail "another install holds $LOCAL_DIR/install.lock; try again when it finishes"
      for peer in "${targets[@]}"; do build_peer "$peer"; done
      ;;
    check)
      (( ${#targets[@]} )) || usage_error "check needs a peer or all"
      flock --nonblock --shared "$lock" || fail "a build holds $LOCAL_DIR/install.lock; try again when it finishes"
      # A failed peer outranks a missing one, which exits with 3.
      for peer in "${targets[@]}"; do check_peer "$peer" || { local failed=$?; (( status == 1 )) || status=$failed; }; done
      return "$status"
      ;;
    -h | --help) sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//' ;;
    *) usage_error "unknown action: $action" ;;
  esac
}

# Sourcing the file defines its functions without running them.
if [[ ${BASH_SOURCE[0]} == "$0" ]]; then main "$@"; fi
