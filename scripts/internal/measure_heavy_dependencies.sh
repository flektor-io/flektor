#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
output_dir="${1:-$repo_root/target/heavy-dependency-measurement}"
target_dir="${CARGO_TARGET_DIR:-$output_dir/cargo-target}"

mkdir -p "$output_dir" "$target_dir"
export CARGO_TARGET_DIR="$target_dir"
export CARGO_INCREMENTAL=0

cargo tree --duplicates --locked >"$output_dir/cargo-tree-duplicates.txt"
cargo metadata --locked --no-deps >"$output_dir/cargo-metadata.json"

run_build() {
    local label="$1"
    shift
    local run="$1"
    shift
    local log="$output_dir/${label}.${run}.log"
    local timing="$output_dir/${label}.${run}.time"
    {
        /usr/bin/time -p cargo build "$@"
    } >"$log" 2>"$timing"
}

run_measurement_set() {
    local run="$1"
    run_build plugin-host "$run" -p flektor-sdk --no-default-features --features plugin-host --locked
    run_build python "$run" -p flektor-sdk --no-default-features --features python --locked
    run_build dataframe "$run" -p flektor-sdk --no-default-features --features dataframe --locked
    run_build sdk-no-default "$run" -p flektor-sdk --no-default-features --locked
}

run_measurement_set clean
run_measurement_set warm

du -sk "$target_dir" >"$output_dir/target-size-kib.txt"
find "$target_dir" -type f \( -name '*.rlib' -o -name '*.dylib' -o -name '*.so' -o -name '*.a' \) \
    -print0 | xargs -0 -r du -k >"$output_dir/artifact-sizes-kib.txt"

printf 'measurement output: %s\n' "$output_dir"
printf 'target directory: %s\n' "$target_dir"
printf 'duplicate dependency tree: %s\n' "$output_dir/cargo-tree-duplicates.txt"
