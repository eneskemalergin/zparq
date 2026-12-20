# shellcheck shell=bash
# Shared by tools/install.sh: paths, work directories, downloads, receipts,
# and published links.

TOOLS_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
PEERS_DIR="$TOOLS_DIR/peers"
# Resolved, so a link published from a checkout whose .local or bin is a symlink
# names the real directory and keeps working when that checkout goes away.
LOCAL_DIR=$(realpath -m -- "${ZPARQ_TOOLS_LOCAL:-$TOOLS_DIR/.local}")
BIN_DIR=$(realpath -m -- "${ZPARQ_TOOLS_BIN:-$TOOLS_DIR/bin}")
SOURCES_DIR="$LOCAL_DIR/sources"
INSTALLS_DIR="$LOCAL_DIR/installs"

declare -A WORK_DIRECTORIES=()
KEEP_WORK=0
JOBS=1

fail() { printf 'error: %s\n' "$*" >&2; exit 1; }
usage_error() { printf 'usage error: %s\n' "$*" >&2; exit 2; }
note() { printf '%s\n' "$*" >&2; }
require() { local c; for c in "$@"; do command -v "$c" >/dev/null || fail "required command missing: $c"; done; }

# A work directory is created under /var/tmp and removed file by file; the
# removal stops if the directory was replaced or holds anything unexpected.
# work_create NAME VARIABLE sets VARIABLE; it must not run in a subshell, so
# the directory's identity is recorded for work_remove.
work_create() {
  local created
  created=$(mktemp -d "${ZPARQ_WORK_ROOT:-/var/tmp}/zparq-$1.XXXXXX") || return
  WORK_DIRECTORIES["$created"]=$(stat -c '%d:%i' -- "$created") || return
  printf -v "$2" '%s' "$created"
}

work_remove() {
  local directory=$1 manifest kind path offset
  local -a entries=() files=() directories=()
  [[ -v WORK_DIRECTORIES[$directory] && -d $directory && ! -L $directory ]] || return 1
  [[ $(stat -c '%d:%i' -- "$directory") == "${WORK_DIRECTORIES[$directory]}" ]] || return 1
  manifest=$(mktemp "$directory/.cleanup.XXXXXX") || return
  find -P "$directory" -xdev -depth -mindepth 1 -printf '%y\0%p\0' > "$manifest" || return
  mapfile -d '' -t entries < "$manifest"
  for ((offset = 0; offset < ${#entries[@]}; offset += 2)); do
    kind=${entries[offset]}
    path=${entries[offset + 1]}
    [[ $path == "$directory/"* ]] || return 1
    [[ $path != "$manifest" ]] || continue
    case $kind in
      f | l) files+=("$path") ;;
      d) directories+=("$path") ;;
      *) note "work cleanup stopped at $path (type $kind)"; return 1 ;;
    esac
  done
  for ((offset = 0; offset < ${#files[@]}; offset += 256)); do
    rm -f -- "${files[@]:offset:256}" || return
  done
  for ((offset = 0; offset < ${#directories[@]}; offset += 256)); do
    rmdir -- "${directories[@]:offset:256}" || return
  done
  rm -- "$manifest" && rmdir -- "$directory" || return
  unset 'WORK_DIRECTORIES[$directory]'
}

finish_work() {
  local directory=$1
  if (( KEEP_WORK )); then
    note "kept work directory: $directory"
  elif ! work_remove "$directory"; then
    note "work directory left in place: $directory"
  fi
}

# Downloads use https only, redirects included, on TLS 1.2 or later. The policy
# wraps curl instead of sitting in fetch: fetch is part of every identity that
# downloads, and a transport setting does not change what a build gets, because
# each download is checked against its digest.
curl() { command curl --proto '=https' --proto-redir '=https' --tlsv1.2 "$@"; }

# Downloads are kept in tools/.local/sources and checked on every use.
fetch() {
  local url=$1 sha=$2 name=$3 target="$SOURCES_DIR/$3" partial
  mkdir -p -- "$SOURCES_DIR"
  if [[ ! -f $target ]]; then
    require curl
    partial=$(mktemp "$SOURCES_DIR/.$name.XXXXXX")
    if ! curl -fsSL --retry 3 -o "$partial" -- "$url"; then
      rm -f -- "$partial"
      fail "download failed: $url"
    fi
    mv -- "$partial" "$target"
  fi
  [[ $(sha256sum -- "$target" | cut -d' ' -f1) == "$sha" ]] || fail "digest mismatch for $target (pinned $sha); move the file aside to download it again"
  printf '%s' "$target"
}

# Fedora packages are named by name-version-release.fcN.arch, downloaded once, and
# checked against the system's keys. Those of one call are of one release and processor.
fetch_rpms() {
  local directory="$SOURCES_DIR/rpms" name file release=${1##*.fc}
  local -a missing=()
  require dnf rpmkeys
  mkdir -p -- "$directory"
  for name in "$@"; do
    [[ -f $directory/$name.rpm ]] || missing+=("$name")
  done
  if (( ${#missing[@]} )); then
    dnf download -q -y --releasever "${release%.*}" --forcearch "${release#*.}" --destdir "$directory" "${missing[@]}" >&2 || fail "dnf download failed: ${missing[*]}"
  fi
  for name in "$@"; do
    file="$directory/$name.rpm"
    [[ -f $file ]] || fail "package not downloaded: $name"
    rpmkeys --checksig -- "$file" >/dev/null || fail "signature check failed: $file"
    printf '%s\n' "$file"
  done
}

extract_rpms() {
  local destination=$1 file
  shift
  require rpm2cpio cpio
  mkdir -p -- "$destination"
  for file in "$@"; do
    # cpio stops at the end of the archive, and what follows has to be read for rpm2cpio to end well.
    rpm2cpio "$file" | (cd -- "$destination" && cpio -idmu --quiet && cat >/dev/null) || fail "extraction failed: $file"
  done
}

# Files of an adapter directory that define it: everything except build output.
adapter_files() {
  local directory="$PEERS_DIR/$1"
  [[ -d $directory ]] || return 0
  (cd -- "$directory" && find . \( -name target -o -name zig-out -o -name zig-pkg -o -name .zig-cache -o -name __pycache__ \) -prune -o -type f -print | LC_ALL=C sort)
}

receipt_get() { awk -F'\t' -v key="$2" '$1 == key { print $2; exit }' "$1" 2>/dev/null; }

# Points NAME at TARGET by renaming a new link over the old one.
switch_link() {
  local target=$1 name=$2 next
  next="$(dirname -- "$name")/.$(basename -- "$name").next"
  ln -sfn -- "$target" "$next" && mv -fT -- "$next" "$name"
}
