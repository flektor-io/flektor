#!/usr/bin/env bash
set -euo pipefail

target="${1:?target triple is required}"
repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

case "$target" in
  x86_64-unknown-linux-musl) container_platform=linux/amd64 ;;
  aarch64-unknown-linux-musl) container_platform=linux/arm64 ;;
  *)
    echo "unsupported Alpine CLI target: $target" >&2
    exit 2
    ;;
esac

cargo_home="${CARGO_HOME:-$HOME/.cargo}"
cargo_build_jobs="${FLEKTOR_CARGO_BUILD_JOBS:-4}"
if [[ ! "$cargo_build_jobs" =~ ^[1-9][0-9]*$ ]]; then
  echo "FLEKTOR_CARGO_BUILD_JOBS must be a positive integer" >&2
  exit 2
fi
mkdir -p "$cargo_home/registry" "$cargo_home/git" \
  "$repository_root/target/$target" "$repository_root/target/cli-builds/$target"

docker run --rm --platform "$container_platform" \
  --volume "$repository_root:/workspace" \
  --volume "$cargo_home/registry:/usr/local/cargo/registry" \
  --volume "$cargo_home/git:/usr/local/cargo/git" \
  --workdir /workspace \
  --env TARGET="$target" \
  --env CARGO_TARGET_DIR=/workspace/target \
  --env RUSTC_WRAPPER=/workspace/scripts/release/rustc_with_jemalloc.sh \
  --env "CARGO_BUILD_JOBS=$cargo_build_jobs" \
  --env HOST_UID="$(id -u)" \
  --env HOST_GID="$(id -g)" \
  rust:1.100.1-alpine sh -euc '
    # The container runs as root, but the caller stages the binary and reuses these files.
    trap "chown -R $HOST_UID:$HOST_GID /workspace/target/$TARGET /workspace/target/cli-builds/$TARGET \
      /usr/local/cargo/registry /usr/local/cargo/git" EXIT
    apk add --no-cache build-base jemalloc protobuf-dev pkgconf openssl-dev perl cmake linux-headers
    host="$(rustc -vV | sed -n "s/^host: //p")"
    if [ "$host" != "$TARGET" ]; then
      echo "Alpine Rust host $host does not match requested target $TARGET" >&2
      exit 2
    fi
    protoc --version
    cargo build --package flektor-app-cli --bin flektorctl \
      --target "$TARGET" --release --locked
    cp "/workspace/target/$TARGET/release/flektorctl" \
      "/workspace/target/cli-builds/$TARGET/flektorctl"
  '
