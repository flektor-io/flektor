#!/usr/bin/env bash
set -euo pipefail

root=$(git rev-parse --show-toplevel)
cd "$root"
export FLEKTOR_CONTRIBUTE_BASH="$BASH"
exec "${PYTHON:-python3}" -B scripts/internal/contribute.py "$@"
