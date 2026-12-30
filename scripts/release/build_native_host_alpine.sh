#!/usr/bin/env bash
set -euo pipefail

target="${1:?target triple is required}"
artifact_profile="${2:?native artifact profile is required}"
source_revision="${3:?source revision is required}"
repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
native_build_root="${FLEKTOR_NATIVE_BUILD_ROOT:-$repository_root/target/native-host-build}"
mkdir -p "$native_build_root"
native_build_root="$(cd "$native_build_root" && pwd -P)"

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
rustflags="${RUSTFLAGS:-}"
rustflags="${rustflags:+$rustflags }--remap-path-prefix /workspace=/flektor --remap-path-prefix /usr/local/cargo=/cargo --remap-path-prefix /usr/local/rustup=/rustup -C target-feature=-crt-static"
if [[ ! "$cargo_build_jobs" =~ ^[1-9][0-9]*$ ]]; then
  echo "FLEKTOR_CARGO_BUILD_JOBS must be a positive integer" >&2
  exit 2
fi
mkdir -p "$cargo_home/registry" "$cargo_home/git"

docker run --rm --platform "$container_platform" \
  --volume "$repository_root:/workspace" \
  --volume "$native_build_root:/native-build" \
  --volume "$cargo_home/registry:/usr/local/cargo/registry" \
  --volume "$cargo_home/git:/usr/local/cargo/git" \
  --workdir /workspace \
  --env TARGET="$target" \
  --env ARTIFACT_PROFILE="$artifact_profile" \
  --env FLEKTOR_SOURCE_REVISION="$source_revision" \
  --env CARGO_TARGET_DIR="/native-build/$target/$artifact_profile" \
  --env RUSTC_WRAPPER=/workspace/scripts/release/rustc_with_jemalloc.sh \
  --env "CARGO_BUILD_JOBS=$cargo_build_jobs" \
  --env "RUSTFLAGS=$rustflags" \
  --env HOST_UID="$(id -u)" \
  --env HOST_GID="$(id -g)" \
  rust:1.100.1-alpine sh -euc '
    # The container runs as root, but the caller writes the build record and reuses these files.
    trap "chown -R $HOST_UID:$HOST_GID /native-build /usr/local/cargo/registry /usr/local/cargo/git" EXIT
    apk add --no-cache build-base jemalloc protobuf-dev pkgconf openssl-dev perl cmake linux-headers
    host="$(rustc -vV | sed -n "s/^host: //p")"
    if [ "$host" != "$TARGET" ]; then
      echo "Alpine Rust host $host does not match requested target $TARGET" >&2
      exit 2
    fi
    cargo test -p flektor-app-loopback --test bridge_lifecycle \
      --no-default-features --features universal --target "$TARGET" --locked -- --nocapture
    cargo build -p flektor-app-loopback --lib --no-default-features \
      --features universal --target "$TARGET" --release --locked
    cargo build -p flektor-app-process-launcher \
      --bin flektor-process-host --target "$TARGET" --release --locked
    FLEKTOR_LOOPBACK_LIBRARY="$CARGO_TARGET_DIR/$TARGET/release/libflektor_host_loopback.so" \
      cargo test -p flektor-app-process-launcher --test managed_process \
        --target "$TARGET" --release --locked -- --nocapture
    rustc -vV > "$CARGO_TARGET_DIR/$TARGET/release/.rustc-vV.txt"
  '

artifact_dir="$native_build_root/$target/$artifact_profile/$target/release"
docker_image_digest="$(docker image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' rust:1.100.1-alpine | awk 'NF { print; exit }')"
if [[ -z "$docker_image_digest" ]]; then
  echo "Docker image has no immutable repository digest: rust:1.100.1-alpine" >&2
  exit 1
fi
python3 "$repository_root/scripts/release/native_build_record.py" write \
  --record "$artifact_dir/build-record.json" \
  --source-revision "$source_revision" \
  --target "$target" \
  --rustc-version-file "$artifact_dir/.rustc-vV.txt" \
  --library "$artifact_dir/libflektor_host_loopback.so" \
  --process-host "$artifact_dir/flektor-process-host" \
  --command "scripts/release/build_native_host_alpine.sh $target $artifact_profile $source_revision" \
  --builder-path /workspace \
  --builder-path /usr/local/cargo \
  --builder-path /usr/local/rustup \
  --docker-image rust:1.100.1-alpine \
  --docker-image-digest "$docker_image_digest"
rm -f "$artifact_dir/.rustc-vV.txt"
