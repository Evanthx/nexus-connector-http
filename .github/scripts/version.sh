#!/usr/bin/env bash
# Prints the connector version from the Version constant in version/version.go and fails unless
# it is a single semantic version that Go accepts as a module version once a "v" is added.
set -euo pipefail

cd "$(dirname "$0")/../.."

file=version/version.go
matches=$(sed -nE 's/^[[:space:]]*(const[[:space:]]+)?Version[[:space:]]*=[[:space:]]*"([^"]*)".*/\2/p' "$file")

count=$(printf '%s\n' "$matches" | grep -c . || true)
if [ "$count" -eq 0 ]; then
  echo "no non-empty Version constant found in $file" >&2
  exit 1
elif [ "$count" -gt 1 ]; then
  echo "multiple Version constants found in $file" >&2
  exit 1
fi

# MAJOR.MINOR.PATCH with an optional pre-release: dot-separated identifiers, none empty, and
# numeric ones without leading zeros (golang.org/x/mod/semver rejects both). No build metadata.
num='(0|[1-9][0-9]*)'
ident='(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)'
if ! [[ $matches =~ ^$num\.$num\.$num(-$ident(\.$ident)*)?$ ]]; then
  echo "Version \"$matches\" in $file is not a semantic version like 1.2.3 or 1.2.3-rc.1" >&2
  exit 1
fi

printf '%s\n' "$matches"
