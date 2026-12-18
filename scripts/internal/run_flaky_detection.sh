#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repository_root"

readonly runs=3
output_dir=${FLEKTOR_FLAKY_OUTPUT:-target/flaky}
PROPTEST_RNG_SEED=${PROPTEST_RNG_SEED:-20261004}
export PROPTEST_RNG_SEED
mkdir -p "$output_dir"
rm -f "$output_dir"/run-*.log "$output_dir"/run-*.exit "$output_dir/flaky-report.json"

set --
failed_runs=0
run=1
while [ "$run" -le "$runs" ]; do
  log="$output_dir/run-$run.log"
  printf '%s\n' "flaky detection: run $run of $runs (PROPTEST_RNG_SEED=$PROPTEST_RNG_SEED)"
  run_status=0
  cargo test --workspace --exclude rdkafka --locked --no-fail-fast >"$log" 2>&1 || run_status=$?
  printf '%s\n' "$run_status" >"$output_dir/run-$run.exit"
  if [ "$run_status" -ne 0 ]; then
    failed_runs=$((failed_runs + 1))
  fi
  set -- "$@" "$log"
  run=$((run + 1))
done

# shellcheck disable=SC2086
report_status=0
python3 "$script_dir/flaky_report.py" --output "$output_dir/flaky-report.json" "$@" || report_status=$?
if [ "$failed_runs" -ne 0 ]; then
  printf '%s\n' "$failed_runs of $runs workspace test runs failed; see the run logs and flaky-report.json" >&2
  exit 1
fi
exit "$report_status"
