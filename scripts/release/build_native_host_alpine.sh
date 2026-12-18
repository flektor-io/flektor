#!/usr/bin/env bash
set -euo pipefail

target="${1:?target triple is required}"
artifact_profile="${2:?native artifact profile is required}"
source_revision="${3:?source revision is required}"
repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

case "$target" in
  x86_64-unknown-linux-musl) container_platform=linux/amd64 ;;
  aarch64-unknown-linux-musl) container_platform=linux/arm64 ;;
  *)
    echo "unsupported Alpine native Host target: $target" >&2
    exit 2
    ;;
esac

case "$artifact_profile" in
  universal) ;;
  *)
    echo "unsupported native artifact profile: $artifact_profile" >&2
    exit 2
    ;;
esac

cargo_home="${CARGO_HOME:-$HOME/.cargo}"
cargo_build_jobs="${FLEKTOR_CARGO_BUILD_JOBS:-4}"
if [[ ! "$cargo_build_jobs" =~ ^[1-9][0-9]*$ ]]; then
  echo "FLEKTOR_CARGO_BUILD_JOBS must be a positive integer" >&2
  exit 2
fi
mkdir -p "$cargo_home/registry" "$cargo_home/git"

docker run --rm --platform "$container_platform" \
  --volume "$repository_root:/workspace" \
  --volume "$cargo_home/registry:/usr/local/cargo/registry" \
  --volume "$cargo_home/git:/usr/local/cargo/git" \
  --workdir /workspace \
  --env TARGET="$target" \
  --env ARTIFACT_PROFILE="$artifact_profile" \
  --env FLEKTOR_SOURCE_REVISION="$source_revision" \
  --env CARGO_TARGET_DIR="/workspace/target/native-host-build/$target/$artifact_profile" \
  --env "CARGO_BUILD_JOBS=$cargo_build_jobs" \
  --env RUSTFLAGS="-C target-feature=-crt-static" \
  rust:1.100.1-alpine sh -euc '
    apk add --no-cache build-base protobuf-dev pkgconf openssl-dev perl cmake linux-headers
    host="$(rustc -vV | sed -n "s/^host: //p")"
    if [ "$host" != "$TARGET" ]; then
      echo "Alpine Rust host $host does not match requested target $TARGET" >&2
      exit 2
    fi
    cargo test -p flektor-app-loopback --test bridge_lifecycle \
      --no-default-features --features universal --target "$TARGET" --locked -- --nocapture
    cargo build -p flektor-app-loopback --lib --no-default-features \
      --features universal --target "$TARGET" --release --locked
    cargo build -p flektor-app-loopback --no-default-features \
      --features universal --bin flektor-engine-host --target "$TARGET" --release --locked
  '
