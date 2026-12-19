#!/usr/bin/env bash
# Print the CHANGELOG.md section of one version, without its heading and
# without leading or trailing blank lines. Prints nothing when the version
# has no section.
#
# Usage: .github/scripts/release-notes.sh 0.4.0 [CHANGELOG.md]
set -euo pipefail

version="${1:?usage: release-notes.sh <version> [changelog]}"
changelog="${2:-CHANGELOG.md}"

awk -v v="$version" '
  index($0, "## [" v "]") == 1 { on = 1; next }
  on && (/^## \[/ || /^\[[^]]+\]: /) { exit }
  on { print }
' "$changelog" |
  sed -e '/./,$!d' |
  sed -e ':a' -e '/^\n*$/{$d;N;ba' -e '}'
