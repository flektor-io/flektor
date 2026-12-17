#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
fixture="$repository_root/plugins/host/tests/wasm-guest-fixture"
target_dir="$repository_root/target/wasm-guest-fixture"
wasm_module="$repository_root/target/wasm32-unknown-unknown/release/flektor_wasm_guest_fixture.wasm"
component="$target_dir/flektor-reference-component.wasm"

mkdir -p "$target_dir"

CARGO_TARGET_DIR="$repository_root/target" cargo build \
  --manifest-path "$fixture/Cargo.toml" \
  --locked \
  --release \
  --target wasm32-unknown-unknown \
  --lib

CARGO_TARGET_DIR="$repository_root/target" cargo run \
  --manifest-path "$fixture/Cargo.toml" \
  --locked \
  --release \
  --bin componentize \
  -- "$wasm_module" "$component"
