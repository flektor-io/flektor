#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repository_root"

required_version="0.9.0"
if ! command -v cargo-llvm-cov >/dev/null 2>&1; then
  printf '%s\n' "cargo-llvm-cov $required_version is required. Install it with:" >&2
  printf '%s\n' "  cargo install cargo-llvm-cov --version 0.9.0 --locked" >&2
  exit 1
fi
installed_version=$(cargo llvm-cov --version | awk '{print $2}')
if [ "$installed_version" != "$required_version" ]; then
  printf '%s\n' "cargo-llvm-cov $required_version is required; found $installed_version." >&2
  exit 1
fi

coverage_dir="$repository_root/target/coverage"
mkdir -p "$coverage_dir"

case "$(rustc -vV | sed -n 's/^host: //p')" in
  *-apple-darwin)
    : "${CARGO_PROFILE_TEST_OPT_LEVEL:=1}"
    export CARGO_PROFILE_TEST_OPT_LEVEL
    ;;
esac

# `core` measures only the packages of the blocking core ring, for a pull request.
case ${FLEKTOR_COVERAGE_SCOPE:-workspace} in
  workspace)
    scope="--workspace --exclude flektor-app-benchmarks --exclude rdkafka"
    ;;
  core)
    scope="-p flektor-contracts -p flektor-core -p flektor-runtime -p flektor-host -p flektor-sdk
      -p flektor-connector-http -p flektor-connector-http-provider
      -p flektor-connector-sql -p flektor-connector-sql-provider"
    ;;
  *)
    printf '%s\n' "FLEKTOR_COVERAGE_SCOPE must be workspace or core." >&2
    exit 2
    ;;
esac

# shellcheck disable=SC2086
cargo llvm-cov \
  $scope \
  --all-targets \
  --all-features \
  --locked \
  --json \
  --summary-only \
  --output-path "$coverage_dir/coverage.json" \
  -- \
  --test-threads=1

printf '%s\n' "Coverage report written to:" \
  "  $coverage_dir/coverage.json"

set -- --report "$coverage_dir/coverage.json" --summary-output "$coverage_dir/coverage-summary.json"
if [ "${FLEKTOR_COVERAGE_SCOPE:-workspace}" = core ]; then
  set -- "$@" --targets scripts/config/coverage-core-targets.json
fi
if [ -n "${FLEKTOR_COVERAGE_PREVIOUS:-}" ]; then
  set -- "$@" --previous "$FLEKTOR_COVERAGE_PREVIOUS"
fi
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  set -- "$@" --step-summary "$GITHUB_STEP_SUMMARY"
fi

python3 "$script_dir/check_coverage_threshold.py" "$@"
