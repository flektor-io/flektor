#!/usr/bin/env sh

set -eu

repository_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repository_root"
current=$(git config --local --get core.hooksPath || true)
if [ -n "$current" ] && [ "$current" != ".githooks" ]; then
  printf '%s\n' "core.hooksPath is already set; leaving it unchanged: $current" >&2
  exit 1
fi
git config --local core.hooksPath .githooks
printf '%s\n' "Installed the optional security pre-push hook."
printf '%s\n' "Remove it with: git config --local --unset core.hooksPath"
