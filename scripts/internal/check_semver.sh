#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repository_root"

baseline_phase=$(python3 "$script_dir/compatibility_baseline.py" --phase)
if [ "$baseline_phase" = "pre-publication" ]; then
  printf '%s\n' "SKIP SemVer comparison: Flektor 0.1.0 has not been published, so there is no released Rust API to compare against. The versioned API snapshots remain enforced by ./scripts/check.sh api; this gate activates against v0.1.0 after publication."
  exit 0
fi

required_version="0.50.0"
if ! command -v cargo-semver-checks >/dev/null 2>&1; then
  printf '%s\n' "cargo-semver-checks $required_version is required. Install it with:" >&2
  printf '%s\n' "  cargo install cargo-semver-checks --version $required_version --locked" >&2
  exit 1
fi
installed_version=$(cargo-semver-checks --version | awk '{print $NF}')
if [ "$installed_version" != "$required_version" ]; then
  printf '%s\n' "cargo-semver-checks $required_version is required; found $installed_version." >&2
  exit 1
fi

baseline_ref=$(python3 "$script_dir/compatibility_baseline.py")

run_check() {
  feature_set=$1
  shift
  if cargo semver-checks check-release --baseline-rev "$baseline_ref" -p flektor-sdk "$@"; then
    printf '%s\n' "SemVer compatibility passed ($feature_set features)."
    return 0
  fi
  printf '%s\n' "SemVer incompatibilities were detected ($feature_set features)." >&2
  return 1
}

default_status=0
all_status=0
run_check default --default-features || default_status=$?
run_check all --all-features || all_status=$?

if [ "$default_status" -ne 0 ] || [ "$all_status" -ne 0 ]; then
  printf '%s\n' "SemVer compatibility failed against $baseline_ref." >&2
  exit 1
fi
