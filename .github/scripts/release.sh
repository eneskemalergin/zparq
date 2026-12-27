#!/usr/bin/env bash
# What CI and the release workflow do with a version. Each command also runs on a working machine.
#
#   release.sh version [TAG]   check that every file names the same version, and TAG too, and print it
#   release.sh notes           print the changelog entry of the version, for the release page
#   release.sh package DIR     write the source package to DIR, and use it from a project in DIR/project
set -euo pipefail
cd "$(dirname "$0")/../.."
root=$PWD
fail() { echo "::error::$1" >&2; exit 1; }

version=$(sed -n 's/^    \.version = "\([^"]*\)",$/\1/p' build.zig.zon)
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "build.zig.zon has no version X.Y.Z"

check_version() { # [TAG]
  local entry file
  [[ -z ${1-} || $1 == "v$version" ]] || fail "$1 does not match version $version of build.zig.zon"
  entry=$(grep -E "^## \[${version//./\\.}\] - [0-9]{4}-[0-9]{2}-[0-9]{2}$" CHANGELOG.md) ||
    fail "CHANGELOG.md needs a dated entry: ## [$version] - YYYY-MM-DD"
  grep -qx "version: $version" CITATION.cff || fail "CITATION.cff does not name version $version"
  grep -qx "date-released: ${entry##* - }" CITATION.cff || fail "the date in CITATION.cff is not ${entry##* - }, as in CHANGELOG.md"
  for file in README.md wiki/Installation.md; do
    grep -qF "zparq#v$version" "$file" || fail "$file does not install v$version"
  done
  echo "$version"
}

# The entry without its heading and the link definitions at the end of the file.
notes() {
  awk -v heading="## [$version] - " '
    index($0, heading) == 1 { found = 1; next }
    found && /^## / { exit }
    found && !/^\[[^]]+\]: / { print }
  ' CHANGELOG.md | grep . || fail "the changelog entry of $version is empty"
}

package() { # DIR
  local name="zparq-$version-source" directory project paths
  mkdir -p "$1/project"
  directory=$(realpath "$1") project=$(realpath "$1/project")
  # The committed files under .paths, which are those that `zig fetch` keeps.
  mapfile -t paths < <(sed -n '/^    \.paths = \.{$/,/^    },$/s/^ *"\([^"]*\)",$/\1/p' build.zig.zon)
  (( ${#paths[@]} )) || fail "build.zig.zon lists no .paths"
  git archive --format=tar.gz --prefix="$name/" -o "$directory/$name.tar.gz" HEAD -- "${paths[@]}"
  cp validation/consumer/{build.zig,build.zig.zon,main.zig} "$project/"
  cd "$project"
  zig fetch --save=zparq "$directory/$name.tar.gz"
  zig build run -- "$root/tests/data/nested.parquet" | diff "$root/validation/consumer/expected.txt" - ||
    fail "a project that uses the package reads something else"
  echo "$directory/$name.tar.gz"
}

case ${1-} in
  version) check_version "${2-}" ;;
  notes) notes ;;
  package) package "${2:?package needs a folder}" ;;
  *) sed -n '2,6s/^# \{0,1\}//p' "$0" >&2; exit 2 ;;
esac
