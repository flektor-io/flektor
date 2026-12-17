#!/usr/bin/env bash
set -euo pipefail

target="${1:?target triple is required}"
artifact_profile="${2:?native artifact profile is required}"
revision="${3:?source revision is required}"
if [[ "$artifact_profile" != universal ]]; then
  echo "unsupported native artifact profile: $artifact_profile" >&2
  exit 2
fi
case "$target" in
  x86_64-unknown-linux-gnu) image="quay.io/pypa/manylinux_2_28_x86_64" ;;
  aarch64-unknown-linux-gnu) image="quay.io/pypa/manylinux_2_28_aarch64" ;;
  *) echo "unsupported glibc build target: $target" >&2; exit 2 ;;
esac

repository_root="$(cd "$(dirname "$0")/../.." && pwd)"
rust_home="$RUNNER_TEMP/flektor-rust-home"
mkdir -p "$rust_home"
docker run --rm \
  --user "$(id -u):$(id -g)" \
  -e HOME=/rust-home \
  -e CARGO_HOME=/rust-home/.cargo \
  -e RUSTUP_HOME=/rust-home/.rustup \
  -e TARGET="$target" \
  -e ARTIFACT_PROFILE="$artifact_profile" \
  -e FLEKTOR_SOURCE_REVISION="$revision" \
  -e CARGO_TARGET_DIR="$repository_root/target/native-host-build/$target/$artifact_profile" \
  -v "$rust_home:/rust-home" \
  -v "$repository_root:$repository_root" \
  -w "$repository_root" \
  "$image" bash -euo pipefail -c '
    curl --fail --silent --show-error https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.100.1
    export PATH="$CARGO_HOME/bin:$PATH"
    rustup target add "$TARGET" --toolchain 1.100.1
    cargo +1.100.1 test -p flektor-app-loopback --lib --test bridge_lifecycle \
      --no-default-features --features universal --target "$TARGET" --locked -- --nocapture
    cargo +1.100.1 build -p flektor-app-loopback --lib --no-default-features \
      --features universal --target "$TARGET" --release --locked
    cargo +1.100.1 build -p flektor-app-loopback --no-default-features \
      --features universal --bin flektor-engine-host --target "$TARGET" --release --locked
  '
