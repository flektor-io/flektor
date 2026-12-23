#!/usr/bin/env bash
# Start the durable Compose example with a disposable authority and identity provider, kill a server
# during work, and check that another one finishes it. Needs Docker and OpenSSL 3.
set -euo pipefail

export FLEKTOR_SERVER_IMAGE="${1:-flektor-server:local}"
export FLEKTOR_POSTGRES_IMAGE="${2:?usage: smoke-durable.sh <server image> <postgres image> <python image>}"
issuer_image="${3:?name an image with Python 3 for the local identity provider}"
example="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && { pwd -W 2>/dev/null || pwd; })"
# shellcheck source=examples/deployment/server/scripts/fixture.sh
. "$example/scripts/fixture.sh"
# Git Bash on Windows would rewrite the container paths below.
export MSYS_NO_PATHCONV=1
work="$(mktemp -d)"
FLEKTOR_SECRETS="$(cd "$work" && { pwd -W 2>/dev/null || pwd; })"
project="flektor-smoke-$$"
password="$(openssl rand -hex 24)"
export FLEKTOR_SECRETS
export FLEKTOR_DATABASE_URL="postgres://postgres:$password@postgres:5432/flektor?sslrootcert=/run/secrets/authority"

compose() { docker compose --project-name "$project" --file "$example/durable/compose.yaml" "$@"; }
cleanup() {
  docker rm --force "$project-issuer" >/dev/null 2>&1 || true
  compose down --volumes --timeout 1 >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT
fail() {
  compose logs --tail 20 server >&2
  echo "$1" >&2
  exit 1
}

cd "$work"
printf '%s' "$password" > database-password
make_certificates
make_identity_key smoke
token="$(make_token smoke)"
cp "$example/durable/server.json" server.json
cp "$example/scripts/issuer.py" issuer/

compose up --detach --wait postgres 2>/dev/null || fail "PostgreSQL did not start"
docker run --detach --name "$project-issuer" --network "${project}_default" --network-alias issuer \
  --mount "type=bind,source=$FLEKTOR_SECRETS/issuer,target=/issuer,readonly" --workdir /issuer \
  "$issuer_image" python3 issuer.py >/dev/null

if compose run --rm --no-deps server >refused.log 2>&1; then fail "a server started before the migration"; fi
grep -q "durable storage is unavailable" refused.log || fail "$(cat refused.log)"
compose up --detach --scale server=2 2>/dev/null || fail "the servers did not start"

client() { # <server number> <flektorctl arguments>
  local server="$project-server-$1"; shift
  docker run --rm --network "container:$server" --env FLEKTOR_TOKEN="$token" \
    --env FLEKTOR_ENDPOINT=http://127.0.0.1:50051 --env FLEKTOR_ORGANIZATION=acme \
    --env FLEKTOR_PROJECT=orders --env FLEKTOR_ENVIRONMENT=test \
    --mount "type=bind,source=$FLEKTOR_SECRETS/slow.json,target=/slow.json,readonly" \
    --entrypoint /usr/local/bin/flektorctl "$FLEKTOR_SERVER_IMAGE" "$@"
}
api() { # <server number> <method> <body>: prints the JSON answer
  docker run --rm --network "container:$project-server-$1" --env TOKEN="$token" --env BODY="$3" \
    "$issuer_image" python3 -c '
import os, sys, urllib.request
url = "http://127.0.0.1:3000/flektor.api.v1.WorkflowService/" + sys.argv[1]
headers = {"authorization": "Bearer " + os.environ["TOKEN"], "content-type": "application/json"}
request = urllib.request.Request(url, os.environ["BODY"].encode(), headers)
print(urllib.request.urlopen(request).read().decode())' "$2"
}
retry() {
  for _ in $(seq 1 60); do "$@" >last.log 2>&1 && return; sleep 0.5; done
  fail "$(cat last.log)"
}
status() { api 2 GetWorkflowStatus "{\"scope\":$scope,\"execution\":$execution}" | tr -d ' '; }

cat > slow.json <<'JSON'
{"apiVersion": "1.0.0", "workflow": {"id": "slow-order", "entry": ["wait"]},
 "nodes": [{"id": "wait", "operation": "core.delay", "input": {"durationMs": 8000}},
           {"id": "finish", "operation": "core.end", "input": {"answer": 42}}],
 "edges": [{"from": "wait", "to": "finish"}]}
JSON
scope='{"organization":"acme","project":"orders","environment":"test"}'
for server in 1 2; do retry docker exec "$project-server-$server" true; done
retry client 1 register /slow.json
start="{\"scope\":$scope,\"workflowId\":\"slow-order\",\"workflowVersion\":\"1.0.0\",\"inputJson\":\"{}\",\"idempotencyKey\":\"order-1\"}"
execution="$(api 1 StartWorkflow "$start" | tr -d ' ' | sed -E 's/.*"execution":(\{[^}]*\}).*/\1/')"
[[ "$execution" == {*} ]] || fail "the start has no execution: $execution"
docker kill "$project-server-1" >/dev/null
killed=$SECONDS
for _ in $(seq 1 60); do status > last.log 2>&1 || true; grep -q '"terminal":true' last.log && break; sleep 0.5; done
grep -q '"status":"succeeded"' last.log || fail "the second server did not finish the work: $(cat last.log)"
echo "the second server finished the work $((SECONDS - killed)) s after the kill"

stopping=$SECONDS
docker stop --time 15 "$project-server-2" >/dev/null
[[ "$(docker inspect --format '{{.State.ExitCode}}' "$project-server-2")" == 0 ]] || fail "the server did not exit cleanly"
echo "SIGTERM stopped it in $((SECONDS - stopping)) s"
compose restart postgres >/dev/null 2>&1
docker start "$project-server-2" >/dev/null
retry status
grep -q '"status":"succeeded"' last.log || fail "the restarted database lost the execution"
docker logs "$project-server-2" 2>&1 | grep -qF -e "$token" -e "$password" && fail "the server printed a secret"
echo "migration, verified caller, takeover, SIGTERM, and restart of both passed"
