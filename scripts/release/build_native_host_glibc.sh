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
host_uid="$(id -u)"
host_gid="$(id -g)"
docker run --rm \
  -e HOME=/rust-home \
  -e CARGO_HOME=/rust-home/.cargo \
  -e RUSTUP_HOME=/rust-home/.rustup \
  -e HOST_UID="$host_uid" \
  -e HOST_GID="$host_gid" \
  -e TARGET="$target" \
  -e ARTIFACT_PROFILE="$artifact_profile" \
  -e FLEKTOR_SOURCE_REVISION="$revision" \
  -e CARGO_TARGET_DIR="$repository_root/target/native-host-build/$target/$artifact_profile" \
  -v "$rust_home:/rust-home" \
  -v "$repository_root:$repository_root" \
  -w "$repository_root" \
  "$image" bash -euo pipefail -c '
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
    runuser --user flektor-builder --preserve-environment -- bash -euo pipefail -c '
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
  '
