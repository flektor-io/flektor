#!/usr/bin/env bash
set -euo pipefail

target="${1:?musl target triple is required}"
repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source_revision="${GITHUB_SHA:-$(git -C "$repository_root" rev-parse HEAD)}"

case "$target" in
  x86_64-unknown-linux-musl) consumer_platform=linux/amd64 ;;
  aarch64-unknown-linux-musl) consumer_platform=linux/arm64 ;;
  *)
    echo "unsupported musl SDK smoke target: $target" >&2
    exit 2
    ;;
esac

if [[ "${FLEKTOR_SKIP_MUSL_BUILD:-0}" != "1" ]]; then
  "$repository_root/scripts/release/build_native_host_alpine.sh" "$target" universal "$source_revision"
fi

library="$repository_root/target/native-host-build/$target/universal/$target/release/libflektor_host_loopback.so"
process_host="$repository_root/target/native-host-build/$target/universal/$target/release/flektor-engine-host"
pack_dir="$repository_root/target/musl-sdk-consumer"
mkdir -p "$pack_dir"

bridge_libraries="$(python3 -c 'import json,sys; print(json.dumps({sys.argv[1] + "/runtime": sys.argv[2]}))' "$target" "$library")"
process_hosts="$(python3 -c 'import json,sys; print(json.dumps({sys.argv[1] + "/runtime": sys.argv[2]}))' "$target" "$process_host")"

(
  cd "$repository_root/sdk/typescript"
  bun install --frozen-lockfile
  FLEKTOR_SKIP_NATIVE_BUILD=1 \
  FLEKTOR_SOURCE_REVISION="$source_revision" \
  FLEKTOR_BRIDGE_LIBRARIES="$bridge_libraries" \
  FLEKTOR_PROCESS_HOSTS="$process_hosts" \
    bun run build
)

FLEKTOR_SKIP_NATIVE_BUILD=1 \
FLEKTOR_SOURCE_REVISION="$source_revision" \
FLEKTOR_BRIDGE_LIBRARIES="$bridge_libraries" \
FLEKTOR_PROCESS_HOSTS="$process_hosts" \
  python3 "$repository_root/scripts/release/package_native_hosts.py"
test -f "$repository_root/sdk/typescript/packages/sdk/dist/bin/manifest.json"

(
  cd "$repository_root/sdk/typescript/packages/sdk"
  npm pack --pack-destination "$pack_dir"
)
cp "$repository_root/sdk/typescript/scripts/smoke-installed-package.mjs" "$pack_dir/smoke-installed-package.mjs"

docker run --rm --platform "$consumer_platform" \
  --volume "$repository_root:/workspace" \
  --workdir /workspace/target/musl-sdk-consumer \
  --env FLEKTOR_NATIVE_RUNTIME_ASSET_DIR=/workspace/target/sdk-host-assets \
  --env FLEKTOR_SKIP_NATIVE_BUILD=1 \
  --env MUSL_BRIDGE_LIBRARY="/workspace/target/native-host-build/$target/runtime/$target/release/libflektor_host_loopback.so" \
  --env MUSL_PROCESS_HOST="/workspace/target/native-host-build/$target/runtime/$target/release/flektor-engine-host" \
  node:22.17.0-alpine sh -euc '
    apk add --no-cache musl-utils >/dev/null
    ldd "$MUSL_BRIDGE_LIBRARY"
    ldd "$MUSL_PROCESS_HOST"
    npm init --yes >/dev/null
    npm install --no-audit --no-fund /workspace/target/musl-sdk-consumer/*.tgz
    node /workspace/target/musl-sdk-consumer/smoke-installed-package.mjs
  '
