#!/usr/bin/env bash
set -euo pipefail

target="${1:?target triple is required}"
case "$target" in
  x86_64-unknown-linux-gnu)
    image="quay.io/pypa/manylinux_2_28_x86_64"
    docker_platform="linux/amd64"
    ;;
  aarch64-unknown-linux-gnu)
    image="quay.io/pypa/manylinux_2_28_aarch64"
    docker_platform="linux/arm64"
    ;;
  *)
    echo "unsupported Docker plugin target: $target" >&2
    exit 2
    ;;
esac
repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cache_root="${FLEKTOR_LINUX_BUILDER_CACHE:-${HOME}/.cache/flektor-linux-builder}"
builder_cargo_jobs="${FLEKTOR_CARGO_BUILD_JOBS:-3}"
if [[ ! "$builder_cargo_jobs" =~ ^[1-9][0-9]*$ ]]; then
  echo "FLEKTOR_CARGO_BUILD_JOBS must be a positive integer" >&2
  exit 2
fi
mkdir -p "$cache_root"
docker pull "$image"
image_reference="$(docker image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$image" | awk 'NF { print; exit }')"
if [[ -z "$image_reference" ]]; then
  echo "Docker image has no immutable repository digest: $image" >&2
  exit 1
fi
printf 'Using %s\n' "$image_reference"

host_uid="$(id -u)"
host_gid="$(id -g)"
rustflags="-C debuginfo=0 --remap-path-prefix /workspace=/flektor --remap-path-prefix /rust-home/.cargo=/cargo --remap-path-prefix /rust-home/.rustup=/rustup"
run_builder() {
  local mode="$1"
  shift
  docker run --rm --platform "$docker_platform" -i "$@" \
  --env SIDECAR_MODE="$mode" \
  --volume "$repository_root:/workspace" \
  --volume "$cache_root:/rust-home" \
  --workdir /workspace \
  --env TARGET="$target" \
  --env HOST_UID="$host_uid" \
  --env HOST_GID="$host_gid" \
  --env HOME=/rust-home \
  --env CARGO_HOME=/rust-home/.cargo \
  --env RUSTUP_HOME=/rust-home/.rustup \
  --env CARGO_TARGET_DIR=/workspace/target \
  --env "CARGO_BUILD_JOBS=$builder_cargo_jobs" \
  --env CARGO_PROFILE_DEV_DEBUG=0 \
  --env "RUSTFLAGS=$rustflags" \
  "$image_reference" bash -euo pipefail -s <<'CONTAINER_SCRIPT'
dnf install -y curl shadow-utils unzip python3 cyrus-sasl-devel \
  perl-IPC-Cmd perl-Time-Piece gcc-c++

if [[ "$(uname -m)" != "${TARGET%%-*}" ]]; then
  echo "manylinux builder architecture $(uname -m) does not match $TARGET" >&2
  exit 2
fi
case "$(uname -m)" in
  x86_64)
    protoc_arch=x86_64
    protoc_sha256=d99c011b799e9e412064244f0be417e5d76c9b6ace13a2ac735330fa7d57ad8f
    ;;
  aarch64)
    protoc_arch=aarch_64
    protoc_sha256=4b96bc91f8b54d829b8c3ca2207ff1ceb774843321e4fa5a68502faece584272
    ;;
  *)
    echo "unsupported manylinux builder architecture: $(uname -m)" >&2
    exit 2
    ;;
esac
protoc_archive="/tmp/protoc-33.0-linux-$protoc_arch.zip"
curl --fail --silent --show-error --location \
  "https://github.com/protocolbuffers/protobuf/releases/download/v33.0/protoc-33.0-linux-$protoc_arch.zip" \
  --output "$protoc_archive"
echo "$protoc_sha256  $protoc_archive" | sha256sum --check
unzip -q "$protoc_archive" -d /usr/local
protoc --version | grep -Fx 'libprotoc 33.0'

groupadd --non-unique --gid "$HOST_GID" flektor-builder
useradd --non-unique --uid "$HOST_UID" --gid "$HOST_GID" \
  --no-create-home --home-dir /rust-home --shell /bin/bash flektor-builder
mkdir -p "$CARGO_HOME" "$RUSTUP_HOME" /workspace/target /workspace/dist/plugin-builds
chown -R "$HOST_UID:$HOST_GID" /rust-home
chown "$HOST_UID:$HOST_GID" /workspace/target /workspace/dist/plugin-builds

if [[ "$SIDECAR_MODE" == --only-privileged-tests ]]; then
  . scripts/release/delegate_container_cgroups.sh
  chown -R "$HOST_UID:$HOST_GID" "$FLEKTOR_PLUGIN_CGROUP_ROOT" /sys/fs/cgroup/init
  chown "$HOST_UID:$HOST_GID" /sys/fs/cgroup/cgroup.procs
  # Landlock does not match an executable on the shared directory of Docker Desktop.
  export CARGO_TARGET_DIR=/var/tmp/flektor-privileged-tests
  install -d -o "$HOST_UID" -g "$HOST_GID" "$CARGO_TARGET_DIR"
fi

runuser --user flektor-builder --preserve-environment -- bash -euo pipefail -s <<'BUILDER_SCRIPT'
curl --fail --silent --show-error https://sh.rustup.rs \
  | sh -s -- -y --profile minimal --default-toolchain 1.100.1
export PATH="$CARGO_HOME/bin:$PATH"
rustup target add "$TARGET" --toolchain 1.100.1
python3.15 scripts/release/build_plugin_sidecars.py "$TARGET" "$SIDECAR_MODE"
BUILDER_SCRIPT
CONTAINER_SCRIPT
}

run_builder --only-privileged-tests --privileged --cgroupns=private
run_builder --without-privileged-tests
