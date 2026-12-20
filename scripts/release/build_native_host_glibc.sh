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
  x86_64-unknown-linux-gnu)
    image="quay.io/pypa/manylinux_2_28_x86_64"
    docker_platform="linux/amd64"
    ;;
  aarch64-unknown-linux-gnu)
    image="quay.io/pypa/manylinux_2_28_aarch64"
    docker_platform="linux/arm64"
    ;;
  *) echo "unsupported glibc build target: $target" >&2; exit 2 ;;
esac

repository_root="$(cd "$(dirname "$0")/../.." && pwd)"
runner_temp="${RUNNER_TEMP:-${TMPDIR:-/tmp}}"
mkdir -p "$runner_temp"
runner_temp="$(cd "$runner_temp" && pwd -P)"
rust_home="$runner_temp/flektor-rust-home"
mkdir -p "$rust_home"
native_build_root="${FLEKTOR_NATIVE_BUILD_ROOT:-$repository_root/target/native-host-build}"
mkdir -p "$native_build_root"
native_build_root="$(cd "$native_build_root" && pwd -P)"
rustflags="${RUSTFLAGS:-}"
rustflags="${rustflags:+$rustflags }--remap-path-prefix /workspace=/flektor --remap-path-prefix /rust-home/.cargo=/cargo --remap-path-prefix /rust-home/.rustup=/rustup"
host_uid="$(id -u)"
host_gid="$(id -g)"
docker run --rm --platform "$docker_platform" -i \
  -e HOME=/rust-home \
  -e CARGO_HOME=/rust-home/.cargo \
  -e RUSTUP_HOME=/rust-home/.rustup \
  -e HOST_UID="$host_uid" \
  -e HOST_GID="$host_gid" \
  -e TARGET="$target" \
  -e ARTIFACT_PROFILE="$artifact_profile" \
  -e FLEKTOR_SOURCE_REVISION="$revision" \
  -e CARGO_TARGET_DIR="/native-build/$target/$artifact_profile" \
  -e "RUSTFLAGS=$rustflags" \
  -v "$rust_home:/rust-home" \
  -v "$native_build_root:/native-build" \
  -v "$repository_root:/workspace" \
  -w /workspace \
  "$image" bash -euo pipefail -s <<'CONTAINER_SCRIPT'
    dnf install -y curl shadow-utils unzip
    case "$(uname -m)" in
      x86_64)
        protoc_arch=x86_64
        protoc_sha256=d99c011b799e9e412064244f0be417e5d76c9b6ace13a2ac735330fa7d57ad8f
        ;;
      aarch64)
        protoc_arch=aarch_64
        protoc_sha256=4b96bc91f8b54d829b8c3ca2207ff1ceb774843321e4fa5a68502faece584272
        ;;
      *) echo "unsupported protoc host architecture: $(uname -m)" >&2; exit 2 ;;
    esac
    protoc_archive="/tmp/protoc-33.0-linux-$protoc_arch.zip"
    curl --fail --silent --show-error --location \
      "https://github.com/protocolbuffers/protobuf/releases/download/v33.0/protoc-33.0-linux-$protoc_arch.zip" \
      --output "$protoc_archive"
    echo "$protoc_sha256  $protoc_archive" | sha256sum --check --status
    unzip -q "$protoc_archive" -d /usr/local
    rm -f "$protoc_archive"
    protoc --version | grep -Fx "libprotoc 33.0"
    groupadd --non-unique --gid "$HOST_GID" flektor-builder
    useradd --non-unique --uid "$HOST_UID" --gid "$HOST_GID" \
      --no-create-home --home-dir /rust-home --shell /bin/bash flektor-builder
    mkdir -p "$CARGO_HOME" "$CARGO_TARGET_DIR"
    chown -R "$HOST_UID:$HOST_GID" /rust-home "$CARGO_TARGET_DIR"
    runuser --user flektor-builder --preserve-environment -- bash -euo pipefail -s <<'BUILDER_SCRIPT'
      curl --fail --silent --show-error https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.100.1
      export PATH="$CARGO_HOME/bin:$PATH"
      rustup target add "$TARGET" --toolchain 1.100.1
      cargo +1.100.1 test -p flektor-app-loopback --lib --test bridge_lifecycle \
        --no-default-features --features universal --target "$TARGET" --locked -- --nocapture
      cargo +1.100.1 build -p flektor-app-loopback --lib --no-default-features \
        --features universal --target "$TARGET" --release --locked
      cargo +1.100.1 build -p flektor-app-process-launcher \
        --bin flektor-process-host --target "$TARGET" --release --locked
      FLEKTOR_LOOPBACK_LIBRARY="$CARGO_TARGET_DIR/$TARGET/release/libflektor_host_loopback.so" \
        cargo +1.100.1 test -p flektor-app-process-launcher --test managed_process \
          --target "$TARGET" --release --locked -- --nocapture
      rustc +1.100.1 -vV > "$CARGO_TARGET_DIR/$TARGET/release/.rustc-vV.txt"
BUILDER_SCRIPT
CONTAINER_SCRIPT

artifact_dir="$native_build_root/$target/$artifact_profile/$target/release"
docker_image_digest="$(docker image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$image" | awk 'NF { print; exit }')"
if [[ -z "$docker_image_digest" ]]; then
  echo "Docker image has no immutable repository digest: $image" >&2
  exit 1
fi
python3 "$repository_root/scripts/release/native_build_record.py" write \
  --record "$artifact_dir/build-record.json" \
  --source-revision "$revision" \
  --target "$target" \
  --rustc-version-file "$artifact_dir/.rustc-vV.txt" \
  --library "$artifact_dir/libflektor_host_loopback.so" \
  --process-host "$artifact_dir/flektor-process-host" \
  --command "scripts/release/build_native_host_glibc.sh $target $artifact_profile $revision" \
  --builder-path /workspace \
  --builder-path /rust-home/.cargo \
  --builder-path /rust-home/.rustup \
  --docker-image "$image" \
  --docker-image-digest "$docker_image_digest"
rm -f "$artifact_dir/.rustc-vV.txt"
