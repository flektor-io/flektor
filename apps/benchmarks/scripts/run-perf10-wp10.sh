#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
output_directory="${FLEKTOR_BENCH_WP10_OUTPUT_DIR:-$repo_root/target/profiling/perf10-wp10}"
warmup_seconds="${FLEKTOR_BENCH_WP10_WARMUP:-60}"
steady_state_seconds="${FLEKTOR_BENCH_WP10_SECONDS:-600}"
p99_budget_nanos=200000000
mkdir -p "$output_directory"

for allocator in system jemalloc; do
  if [[ "$allocator" == "system" ]]; then
    features="decision-workflow"
  else
    features="decision-workflow,alloc-jemalloc"
  fi

  printf '==> PERF-10 WP10 allocator: %s\n' "$allocator"
  for rate in 10 25 50; do
    output="$output_directory/perf10-wp10-${allocator}-${rate}rps.json"
    printf 'Running 50-node compact B39 at %s offers/s\n' "$rate"
    FLEKTOR_BENCH_LANE=decision_load_compact \
    FLEKTOR_BENCH_NODES=50 \
    FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
    FLEKTOR_BENCH_RATE="$rate" \
    FLEKTOR_BENCH_CLIENTS="$((rate * 2))" \
    FLEKTOR_BENCH_WARMUP="$warmup_seconds" \
    FLEKTOR_BENCH_SECONDS="$steady_state_seconds" \
    FLEKTOR_BENCH_VCPUS=4 \
    FLEKTOR_BENCH_FEATURES="$features" \
    FLEKTOR_BENCH_OUTPUT="$output" \
      "$repo_root/apps/benchmarks/scripts/run-perf10-container.sh"

    p99_nanos="$(jq -er '.measurements[0].successfulEngineOverhead.p99Nanos | numbers' "$output")"
    actual_rate="$(jq -er '.measurements[0].offeredRateCallsPerSecond | numbers' "$output")"
    generator_limited="$(jq -r '.measurements[0].generatorRateLimited' "$output")"
    printf 'Successful engine overhead p99: %s ns (budget %s ns)\n' \
      "$p99_nanos" "$p99_budget_nanos"
    printf 'Actual offered rate: %s calls/s (target %s calls/s)\n' "$actual_rate" "$rate"
    if [[ "$generator_limited" == "true" ]]; then
      printf 'Stopped %s allocator sweep at %s offers/s: the generator missed its target\n' \
        "$allocator" "$rate"
      break
    fi
    if ((p99_nanos > p99_budget_nanos)); then
      printf 'Stopped %s allocator sweep at %s offers/s: p99 exceeded 200 ms\n' \
        "$allocator" "$rate"
      break
    fi
  done
done
