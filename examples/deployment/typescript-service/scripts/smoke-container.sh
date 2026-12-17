#!/usr/bin/env bash
set -euo pipefail

image="${1:-flektor-typescript-service:smoke}"
name="flektor-service-smoke-${RANDOM}-${RANDOM}"
container="$(docker run --detach \
  --name "$name" \
  --network none \
  --read-only \
  --tmpfs /var/cache/flektor:rw,nosuid,nodev,size=512m,uid=1000,gid=1000 \
  --tmpfs /tmp:rw,nosuid,nodev,size=64m,uid=1000,gid=1000 \
  "$image")"
cleanup() {
  docker rm --force "$container" >/dev/null 2>&1 || true
}
trap cleanup EXIT

ready=false
for _ in $(seq 1 60); do
  if docker exec "$container" node --input-type=module -e \
    'const response = await fetch("http://127.0.0.1:3000/readyz"); process.exit(response.status === 200 ? 0 : 1)' \
    >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 1
done
if [[ "$ready" != true ]]; then
  docker logs "$container"
  echo "service did not become ready" >&2
  exit 1
fi

docker exec "$container" node --input-type=module -e '
  import assert from "node:assert/strict";
  import { readdirSync, statSync } from "node:fs";
  const staged = "/opt/flektor/runtime";
  const archives = readdirSync(staged).filter((name) => name.endsWith(".zip"));
  assert.ok(archives.length > 0, "the image must contain its staged runtime archive");
  assert.equal(statSync(staged).mode & 0o222, 0, "staged runtime directory must be read-only");
  assert.ok(readdirSync("/var/cache/flektor/native-runtimes").length > 0,
    "offline startup must extract the verified runtime into the writable cache");
'

docker exec --detach "$container" node /app/scripts/smoke-client.mjs
started=false
for _ in $(seq 1 15); do
  if docker logs "$container" 2>&1 | grep -q '"event":"run_started"'; then
    started=true
    break
  fi
  sleep 1
done
if [[ "$started" != true ]]; then
  docker logs "$container"
  echo "smoke workflow did not start" >&2
  exit 1
fi

sleep 1
stop_started=$SECONDS
docker stop --time 45 "$container" >/dev/null
stop_elapsed=$((SECONDS - stop_started))
exit_code="$(docker wait "$container")"
if [[ "$exit_code" != 0 || "$stop_elapsed" -ge 45 ]]; then
  docker logs "$container"
  echo "service did not exit cleanly within the termination grace period" >&2
  exit 1
fi

if ! docker logs "$container" 2>&1 | grep -q '"event":"run_completed"'; then
  docker logs "$container"
  echo "the accepted run did not finish before shutdown" >&2
  exit 1
fi
if ! docker logs "$container" 2>&1 | grep -q '"event":"shutdown_drain_finished","drained":true'; then
  docker logs "$container"
  echo "shutdown did not drain the accepted run" >&2
  exit 1
fi

result_file="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/flektor-service-smoke-result-${RANDOM}.json"
docker cp "$container:/var/cache/flektor/smoke-result.json" "$result_file" >/dev/null
node --input-type=module - "$result_file" <<'NODE'
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const result = JSON.parse(readFileSync(process.argv[2], 'utf8'));
assert.equal(result.statusCode, 200);
assert.equal(result.body.ok, true);
assert.equal(result.body.result.status, 'succeeded');
NODE
rm -f "$result_file"
echo "offline image startup and graceful drain passed (${stop_elapsed}s)"
