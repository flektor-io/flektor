#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
fixture="$repository_root/plugins/host/tests/wasm-guest-fixture"
component="$repository_root/target/wasm-guest-fixture/flektor-reference-component.wasm"

sh "$script_dir/build_wasm_guest_fixture.sh"

CARGO_TARGET_DIR="$repository_root/target" FLEKTOR_WASM_FIXTURE_COMPONENT="$component" cargo test \
  --manifest-path "$repository_root/Cargo.toml" \
  --locked \
  --package flektor-host \
  --features plugin-wasm \
  --lib \
  plugin_host::wasm::tests::concurrent_compilation_of_distinct_components_respects_the_permits \
  -- \
  --ignored \
  --exact

CARGO_TARGET_DIR="$repository_root/target" FLEKTOR_WASM_FIXTURE_COMPONENT="$component" cargo test \
  --manifest-path "$repository_root/Cargo.toml" \
  --locked \
  --package flektor-host \
  --features plugin-wasm \
  --lib \
  plugin_host::wasm::tests::cancellation_drops_the_guest_and_releases_its_instance_permit \
  -- \
  --ignored \
  --exact

CARGO_TARGET_DIR="$repository_root/target" FLEKTOR_WASM_FIXTURE_COMPONENT="$component" cargo test \
  --manifest-path "$fixture/Cargo.toml" \
  --locked \
  --release \
  --test host_component \
  -- --ignored
