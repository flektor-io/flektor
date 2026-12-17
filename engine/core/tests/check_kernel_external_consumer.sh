#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
temporary_root="$(mktemp -d "${TMPDIR:-/tmp}/flektor-kernel-consumer.XXXXXX")"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$repo_root/target}"
export CARGO_TARGET_DIR
trap 'rm -rf "$temporary_root"' EXIT

cargo package \
  --locked \
  --offline \
  --allow-dirty \
  --no-verify \
  --config "patch.crates-io.flektor-contracts.path=\"$repo_root/engine/host-api\"" \
  --config "patch.crates-io.flektor-plugin-sdk.path=\"$repo_root/plugins/api\"" \
  --manifest-path "$repo_root/engine/core/Cargo.toml"

archive="$(find "$repo_root/target/package" -maxdepth 1 -type f -name 'flektor-core-*.crate' -print | sort | tail -n 1)"
if [[ -z "$archive" ]]; then
  echo "cargo package did not produce a flektor-core archive" >&2
  exit 1
fi

tar -xzf "$archive" -C "$temporary_root"
mkdir -p "$temporary_root/consumer/src"
cat > "$temporary_root/consumer/Cargo.toml" <<EOF
[package]
name = "flektor-kernel-consumer"
version = "0.1.0"
edition = "2024"

[dependencies]
flektor-core = { path = "$temporary_root/flektor-core-$(basename "$archive" .crate | sed 's/^flektor-core-//')", default-features = false, features = ["kernel"] }

[patch.crates-io]
flektor-contracts = { path = "$repo_root/engine/host-api" }
flektor-plugin-sdk = { path = "$repo_root/plugins/api" }
EOF
cat > "$temporary_root/consumer/src/main.rs" <<'EOF'
use flektor_core::kernel::{KernelDefinition, KernelProfile};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let document = br#"{
        "api_version":"1.0.0",
        "workflow":{"id":"external-kernel-consumer","entry":["finish"]},
        "nodes":[{"id":"finish","operation":"core.end","input":{"ok":true}}]
    }"#;
    let definition = KernelDefinition::compile(document, &KernelProfile::v1())?;
    assert!(definition.required_operations().is_empty());
    Ok(())
}
EOF

consumer_manifest="$temporary_root/consumer/Cargo.toml"
cargo check --offline --manifest-path "$consumer_manifest"
cargo tree --offline --manifest-path "$consumer_manifest" --edges normal --prefix none > "$temporary_root/dependency-closure.txt"
if grep -Eq '^flektor-(runtime|sdk|host) v' "$temporary_root/dependency-closure.txt"; then
  echo "the packaged kernel consumer unexpectedly depends on Runtime, SDK, or Host" >&2
  exit 1
fi
grep -E '^flektor-(core|contracts|plugin-sdk) v' "$temporary_root/dependency-closure.txt"
echo "Packaged flektor-core kernel consumer compiled; dependency closure excludes Runtime, SDK, and Host"
