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

cargo llvm-cov \
  --workspace \
  --exclude flektor-app-benchmarks \
  --exclude rdkafka \
  --all-targets \
  --all-features \
  --locked \
  --json \
  --summary-only \
  --output-path "$coverage_dir/coverage.json" \
  -- \
  --test-threads=1

cargo llvm-cov \
  --no-clean \
  --workspace \
  --exclude flektor-app-benchmarks \
  --exclude rdkafka \
  --all-targets \
  --all-features \
  --locked \
  --summary-only \
  --text \
  --output-path "$coverage_dir/coverage.txt" \
  -- \
  --test-threads=1

printf '%s\n' "Coverage report written to:" \
  "  $coverage_dir/coverage.json" \
  "  $coverage_dir/coverage.txt"

set -- --report "$coverage_dir/coverage.json" --summary-output "$coverage_dir/coverage-summary.json"
if [ -n "${FLEKTOR_COVERAGE_PREVIOUS:-}" ]; then
  set -- "$@" --previous "$FLEKTOR_COVERAGE_PREVIOUS"
fi
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  set -- "$@" --step-summary "$GITHUB_STEP_SUMMARY"
fi

python3 "$script_dir/check_coverage_threshold.py" "$@"
