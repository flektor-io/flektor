#!/usr/bin/env bash
# Exercise the managed service profile against an ephemeral TLS Redis fixture.
set -euo pipefail

repo_root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo_root"
if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
  printf '%s\n' 'SKIP: Docker is unavailable; the Redis service fixture was not started.'
  exit 0
fi
if ! command -v bun >/dev/null 2>&1 || [[ "$(bun --version)" != '1.5.0' ]]; then
  printf '%s\n' 'Bun 1.5.0 is required for the service profile integration suite.' >&2
  exit 1
fi

tmp_root=$(mktemp -d "${TMPDIR:-/tmp}/flektor-service-e2e.XXXXXX")
container_name="flektor-service-e2e-$$"
manifest_link="$repo_root/sdk/typescript/packages/sdk/src/bin/manifest.json"
linked_manifest=0
cleanup() {
  docker rm -f "$container_name" >/dev/null 2>&1 || true
  if [[ "$linked_manifest" == 1 ]]; then rm -f "$manifest_link"; fi
  rm -rf "$tmp_root"
}
trap cleanup EXIT
if [[ -e "$manifest_link" || -L "$manifest_link" ]]; then
  printf '%s\n' 'Refusing to replace the existing SDK source manifest.' >&2
  exit 1
fi

target=$(rustc -vV | awk '/^host:/ { print $2 }')
FLEKTOR_SOURCE_REVISION=$(git rev-parse HEAD)
export FLEKTOR_SOURCE_REVISION
./scripts/check.sh evidence
build_root=${CARGO_TARGET_DIR:-"$repo_root/target"}
if [[ "${FLEKTOR_SERVICE_E2E_SKIP_BUILD:-0}" != 1 ]]; then
  if [[ "$target" == *-apple-darwin ]]; then export CARGO_PROFILE_RELEASE_STRIP=none; fi
  cargo build --release --locked -p flektor-app-loopback --no-default-features \
    --features universal --lib --bin flektor-engine-host
  cargo build --release --locked -p flektor-app-process-launcher --bin flektor-process-host
fi
export FLEKTOR_SERVICE_E2E_ROOT="$tmp_root"
export FLEKTOR_SERVICE_E2E_BUILD_ROOT="$build_root/release"
export FLEKTOR_SERVICE_E2E_TARGET="$target"
python3 - <<'PY'
import json
import importlib.util
import os
import shutil
from pathlib import Path

packaging_path = Path.cwd() / 'scripts/release/package_native_hosts.py'
spec = importlib.util.spec_from_file_location('flektor_package_native_hosts', packaging_path)
if spec is None or spec.loader is None:
    raise RuntimeError('could not load the repository native-host packager')
packaging = importlib.util.module_from_spec(spec)
spec.loader.exec_module(packaging)

root = Path(os.environ['FLEKTOR_SERVICE_E2E_ROOT'])
target = os.environ['FLEKTOR_SERVICE_E2E_TARGET']
build = Path(os.environ['FLEKTOR_SERVICE_E2E_BUILD_ROOT'])
shutil.copyfile(Path.cwd() / 'LICENSE', root / 'LICENSE')
os.environ['FLEKTOR_SKIP_NATIVE_BUILD'] = '1'
os.environ['FLEKTOR_BRIDGE_LIBRARIES'] = json.dumps({
    f'{target}/universal': str(build / packaging.LIBRARY_BY_TARGET[target]),
})
os.environ['FLEKTOR_PROCESS_HOSTS'] = json.dumps({
    f'{target}/universal': str(build / packaging.PROCESS_HOST_BY_TARGET[target]),
})
packaging.ROOT = root
packaging.main()
PY
asset_root="$tmp_root/target/sdk-host-assets"
ln -s "$asset_root/manifest.json" "$manifest_link"
linked_manifest=1
fixture="$repo_root/connectors/sql/provider/tests/fixtures/postgres-tls"
docker create --name "$container_name" -p 127.0.0.1::6379 --entrypoint redis-server \
  redis:7.4-alpine --port 0 --tls-port 6379 --tls-cert-file /tmp/server-cert.pem \
  --tls-key-file /tmp/server-key.pem --tls-ca-cert-file /tmp/ca-cert.pem \
  --tls-auth-clients no --requirepass service-fixture-password >/dev/null
docker cp "$fixture/server-cert.pem" "$container_name:/tmp/server-cert.pem"
docker cp "$fixture/server-key.pem" "$container_name:/tmp/server-key.pem"
docker cp "$fixture/ca-cert.pem" "$container_name:/tmp/ca-cert.pem"
docker start "$container_name" >/dev/null
port=$(docker port "$container_name" 6379/tcp | awk -F: 'NR==1 {print $NF}')
for attempt in $(seq 1 50); do
  if docker exec "$container_name" redis-cli --tls --cacert /tmp/ca-cert.pem \
    -a service-fixture-password -h 127.0.0.1 -p 6379 ping 2>/dev/null | grep -q PONG; then
    break
  fi
  if [[ "$attempt" == 50 ]]; then docker logs "$container_name"; exit 1; fi
  sleep 0.2
done
export SDK05_REDIS_ORIGIN="rediss://127.0.0.1:$port"
export SDK05_REDIS_URL="$SDK05_REDIS_ORIGIN"
export SDK05_REDIS_PASSWORD='service-fixture-password'
SDK05_REDIS_CA=$(cat "$fixture/ca-cert.pem")
export SDK05_REDIS_CA
export FLEKTOR_SERVICE_E2E=1
export FLEKTOR_NATIVE_RUNTIME_ASSET_DIR="$asset_root"
export FLEKTOR_CACHE_DIR="$tmp_root/cache"
(cd sdk/typescript && bun test packages/sdk/src/__tests__/service-profile.e2e.test.ts "$@")
