#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repository_root"

deny_version="0.20.2"
audit_version="0.22.2"
if ! command -v cargo-deny >/dev/null 2>&1; then
  printf '%s\n' "cargo-deny $deny_version is required. Install it with:" >&2
  printf '%s\n' "  cargo install cargo-deny --version 0.20.2 --locked" >&2
  exit 1
fi
installed_deny_version=$(cargo deny --version | awk '{print $2}')
if [ "$installed_deny_version" != "$deny_version" ]; then
  printf '%s\n' "cargo-deny $deny_version is required; found $installed_deny_version." >&2
  exit 1
fi

if ! command -v cargo-audit >/dev/null 2>&1; then
  printf '%s\n' "cargo-audit $audit_version is required. Install it with:" >&2
  printf '%s\n' "  cargo install cargo-audit --version 0.22.2 --locked" >&2
  exit 1
fi
installed_audit_version=$(cargo audit --version | awk '{print $2}')
if [ "$installed_audit_version" != "$audit_version" ]; then
  printf '%s\n' "cargo-audit $audit_version is required; found $installed_audit_version." >&2
  exit 1
fi

cargo deny --all-features --locked check all
"$script_dir/check_lgpl_rejection.sh"
cargo audit

printf '%s\n' "Dependency policy and advisory checks passed."
