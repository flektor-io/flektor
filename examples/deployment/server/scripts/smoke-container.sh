#!/usr/bin/env bash
# Start the image offline, run one order, restart it, and stop it with SIGTERM.
set -euo pipefail

image="${1:-flektor-server:local}"
# Git Bash on Windows prints a Windows path with -W; other shells do not have that option.
repository="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && { pwd -W 2>/dev/null || pwd; })"
expected='{"orderId":42,"status":"processed"}'
token="$(od -An -N48 -tx1 /dev/urandom | tr -d ' \n')"
export MSYS_NO_PATHCONV=1 # Git Bash would rewrite the container paths below.
workflow="$repository/examples/deployment/server/order.json"

container="$(FLEKTOR_TOKEN="$token" docker run --detach \
  --network none --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  --env FLEKTOR_TOKEN --env FLEKTOR_ORGANIZATION=acme \
  --mount "type=bind,source=$workflow,target=/order.json,readonly" \
  "$image")"
trap 'docker rm --force "$container" >/dev/null 2>&1 || true' EXIT

fail() {
  docker logs "$container" >&2
  echo "$1" >&2
  exit 1
}

control() {
  docker exec --env FLEKTOR_ENDPOINT=http://127.0.0.1:50051 --env FLEKTOR_PROJECT=orders \
    --env FLEKTOR_ENVIRONMENT=test "$container" flektorctl "$@"
}

# Leaves the execution ID of the order in `execution`.
run_order() {
  local output
  for _ in $(seq 1 60); do
    if output="$(control run /order.json --input '{"orderId":42}' --output json 2>&1)"; then
      output="$(tr -d ' \n' <<<"$output")"
      grep -qF "$expected" <<<"$output" || fail "unexpected order output"
      execution="$(sed -E 's/.*"executionId":"([^"]+)".*/\1/' <<<"$output")"
      return
    fi
    sleep 0.5
  done
  fail "the order did not run: $output"
}

[[ "$(docker inspect --format '{{.Config.User}}' "$image")" == "65532:65532" ]] || fail "the image runs as root"
started=$SECONDS
run_order
echo "first order after $((SECONDS - started)) s"
docker logs "$container" 2>&1 | grep -qF "$token" && fail "the server printed its token"

first="$execution"
control execution get "$first" --output json >/dev/null || fail "the finished order is not retained"
docker restart --time 15 "$container" >/dev/null
lost=""
for _ in $(seq 1 60); do
  lost="$(control execution get "$first" --output json 2>&1)" && fail "volatile state survived a restart"
  grep -q EXECUTION_NOT_FOUND <<<"$lost" && break
  sleep 0.5
done
grep -q EXECUTION_NOT_FOUND <<<"$lost" || fail "the restarted server did not answer"
run_order

stopping=$SECONDS
docker stop --time 15 "$container" >/dev/null
[[ "$(docker inspect --format '{{.State.ExitCode}}' "$container")" == 0 ]] || fail "the server did not exit cleanly"
echo "offline start, order, volatile restart, and SIGTERM passed (stop $((SECONDS - stopping)) s)"
