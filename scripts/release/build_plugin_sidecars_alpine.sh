#!/usr/bin/env bash
set -euo pipefail

target="${1:?target triple is required}"
case "$target" in
  x86_64-unknown-linux-musl) docker_platform=linux/amd64 ;;
  aarch64-unknown-linux-musl) docker_platform=linux/arm64 ;;
  *)
    echo "unsupported Alpine plugin target: $target" >&2
    exit 2
    ;;
esac

image="rust:1.100.1-alpine"
repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cache_root="${FLEKTOR_LINUX_BUILDER_CACHE:-${HOME}/.cache/flektor-linux-builder-alpine}"
builder_cargo_jobs="${FLEKTOR_CARGO_BUILD_JOBS:-3}"
if [[ ! "$builder_cargo_jobs" =~ ^[1-9][0-9]*$ ]]; then
  echo "FLEKTOR_CARGO_BUILD_JOBS must be a positive integer" >&2
  exit 2
fi
mkdir -p "$cache_root/registry" "$cache_root/git"
docker pull "$image"
image_reference="$(docker image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$image" | awk 'NF { print; exit }')"
if [[ -z "$image_reference" ]]; then
  echo "Docker image has no immutable repository digest: $image" >&2
  exit 1
fi
printf 'Using %s\n' "$image_reference"

# The bundled SASL predates C23, the default standard of the C compiler in this image.
run_builder() {
  local mode="$1"
  shift
  docker run --rm --platform "$docker_platform" "$@" \
    --env SIDECAR_MODE="$mode" \
    --volume "$repository_root:/workspace" \
    --volume "$cache_root/registry:/usr/local/cargo/registry" \
    --volume "$cache_root/git:/usr/local/cargo/git" \
    --workdir /workspace \
    --env TARGET="$target" \
    --env CARGO_TARGET_DIR=/workspace/target \
    --env RUSTC_WRAPPER=/workspace/scripts/release/rustc_with_jemalloc.sh \
    --env "CARGO_BUILD_JOBS=$builder_cargo_jobs" \
    --env CARGO_PROFILE_DEV_DEBUG=0 \
    --env CFLAGS=-std=gnu17 \
  "$image_reference" sh -euc '
    apk add --no-cache bash build-base cmake cyrus-sasl-dev jemalloc krb5-dev linux-headers \
      openssl-dev perl pkgconf protobuf-dev python3 zlib-dev
    host="$(rustc -vV | sed -n "s/^host: //p")"
    if [ "$host" != "$TARGET" ]; then
      echo "Alpine Rust host $host does not match requested target $TARGET" >&2
      exit 2
    fi
    protoc --version
    if [ "$SIDECAR_MODE" = --only-privileged-tests ]; then
      . scripts/release/delegate_container_cgroups.sh
      # Landlock does not match an executable on the shared directory of Docker Desktop.
      export CARGO_TARGET_DIR=/var/tmp/flektor-privileged-tests
    fi
    python3 scripts/release/build_plugin_sidecars.py "$TARGET" "$SIDECAR_MODE"
  '
}

run_builder --only-privileged-tests --privileged --cgroupns=private
run_builder --without-privileged-tests
