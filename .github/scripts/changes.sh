#!/usr/bin/env bash
# changes.sh BASE HEAD: which CI jobs the files changed between two commits need, one NAME=true|false
# a line. Without BASE, or when it cannot be fetched, every job is needed.
#
#   test       the library, its tests, the examples, or the validation program
#   package    a file of the source package, or the project that tests it
#   citation   CITATION.cff
#   workflows  .github/
set -euo pipefail
base=${1-} head=${2:-HEAD}
test=false package=false citation=false workflows=false
all() { test=true package=true citation=true workflows=true; }

if [[ -z $base || $base =~ ^0+$ ]]; then
  all
# A shallow clone lacks the commit before a push of several, but the two trees are all it takes.
elif ! git cat-file -e "$base^{commit}" 2>/dev/null && ! git fetch --quiet --depth 1 origin "$base" 2>/dev/null; then
  all
else
  while IFS= read -r -d '' path; do
    case $path in
      .github/workflows/ci.yml | .github/actions/* | .github/scripts/*) test=true package=true workflows=true ;;
      .github/*) workflows=true ;;
      CITATION.cff) citation=true ;;
      README.md | CHANGELOG.md | LICENSE | NOTICE | docs/*) package=true ;;
      examples/*) test=true ;;
      validation/consumer/*) test=true package=true ;;
      validation/*.zig | validation/build.zig.zon) test=true ;;
      wiki/* | assets/* | bench/* | tools/* | validation/* | CONTRIBUTING.md | SECURITY.md | .gitignore) ;;
      *) test=true package=true ;;
    esac
  done < <(git diff --no-renames --name-only -z "$base" "$head")
fi
printf '%s\n' "test=$test" "package=$package" "citation=$citation" "workflows=$workflows"
