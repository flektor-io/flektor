#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
sync="$repository_root/scripts/sync_generated.sh"

fail() {
  printf '%s\n' "$*" >&2
  exit 1
}

"$sync" --help >/dev/null

if "$sync" >/dev/null 2>&1; then
  fail "expected missing mode to fail"
fi

if "$sync" --write --only nope >/dev/null 2>&1; then
  fail "expected unknown scope to fail"
fi

if "$sync" --write --check >/dev/null 2>&1; then
  fail "expected conflicting modes to fail"
fi

if "$sync" --write-baseline --only contracts >/dev/null 2>&1; then
  fail "expected --write-baseline with --only to fail"
fi

if "$sync" --write --only api --changed >/dev/null 2>&1; then
  fail "expected --only with --changed to fail"
fi

printf '%s\n' "sync_generated argument checks passed."
