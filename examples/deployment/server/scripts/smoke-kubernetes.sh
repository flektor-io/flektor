#!/usr/bin/env bash
# Check the Kubernetes manifests in a new namespace of a disposable cluster. The nodes must already have
# the images. Needs kubectl, OpenSSL 3, and a KUBECONFIG that names the disposable cluster. Set
# SKIP_NETWORK_POLICY=1 only for a cluster that does not enforce NetworkPolicy.
set -euo pipefail

: "${KUBECONFIG:?name the configuration of a disposable cluster}"
postgres_image="${1:?usage: smoke-kubernetes.sh <postgres image> <python image>}"
python_image="${2:?name an image with Python 3}"
example="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && { pwd -W 2>/dev/null || pwd; })"
# shellcheck source=examples/deployment/server/scripts/fixture.sh
. "$example/scripts/fixture.sh"
export MSYS_NO_PATHCONV=1 # Git Bash would rewrite the container paths below.
namespace="flektor-smoke-$$"
work="$(mktemp -d)"
k() { kubectl --namespace "$namespace" "$@"; }
cleanup() {
  kubectl delete namespace "$namespace" --wait=false >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT
fail() {
  k get pods >&2 || true
  k logs --selector app=flektor-server --tail 5 --prefix >&2 || true
  echo "$1" >&2
  exit 1
}

cd "$work"
make_certificates
make_identity_key first
token="$(make_token first)"
password="$(openssl rand -hex 24)"
printf '%s' "$password" > database-password
printf '%s' "postgres://postgres:$password@postgres:5432/flektor?sslrootcert=/etc/flektor/authority/authority.pem" > url
openssl rand -hex 48 > token
cp "$example/scripts/issuer.py" issuer/
cp "$example/scripts/load.py" .
order() { # <workflow ID> <delay in milliseconds>
  printf '{"apiVersion":"1.0.0","workflow":{"id":"%s","entry":["wait"]},"nodes":[' "$1"
  printf '{"id":"wait","operation":"core.delay","input":{"durationMs":%d}},' "$2"
  printf '{"id":"finish","operation":"core.end","input":{"answer":42}}],"edges":[{"from":"wait","to":"finish"}]}'
}
order order 300 > order.json
order slow-order 12000 > slow.json

kubectl create namespace "$namespace" >/dev/null
k create configmap flektor-authority --from-file=authority.pem >/dev/null
k create secret generic flektor-database --from-file=url >/dev/null
k create secret generic flektor-admin --from-file=token >/dev/null
k create secret generic smoke-fixture --from-file=database.pem --from-file=database.key --from-file=database-password >/dev/null
k create secret generic smoke-issuer --from-file=issuer >/dev/null
k create configmap smoke-client --from-file=load.py --from-file=order.json --from-file=slow.json >/dev/null
sed -e "s#POSTGRES_IMAGE#$postgres_image#" -e "s#PYTHON_IMAGE#$python_image#" \
  "$example/kubernetes/smoke-dependencies.yaml" | k apply --filename - >/dev/null
k rollout status deployment/postgres --timeout=90s >/dev/null || fail "PostgreSQL did not start"
k wait --for=condition=Ready pod/issuer pod/client pod/stranger --timeout=60s >/dev/null || fail "the fixtures did not start"

k apply --filename "$example/kubernetes/migrate.yaml" >/dev/null
k wait --for=condition=Complete job/flektor-migrate --timeout=60s >/dev/null || fail "the migration failed"
k apply --filename "$example/kubernetes/durable.yaml" --filename "$example/kubernetes/volatile.yaml" >/dev/null
k rollout status deployment/flektor-server --timeout=90s >/dev/null || fail "the servers are not ready"
k rollout status deployment/flektor-server-volatile --timeout=60s >/dev/null || fail "the volatile server is not ready"

register() { # <service> <file>
  k exec client --container cli -- env FLEKTOR_TOKEN="$token" FLEKTOR_ENDPOINT="http://$1:50051" \
    FLEKTOR_ORGANIZATION=acme FLEKTOR_PROJECT=orders FLEKTOR_ENVIRONMENT=test \
    flektorctl workflow register "/files/$2" >/dev/null
}
load() { # <service> <seconds>
  k exec client --container python -- env TOKEN="$token" API="http://$1:3000" python3 /files/load.py "$2"
}
api() { # <method> <body>
  k exec client --container python -- env TOKEN="$token" BODY="$2" python3 -c '
import os, sys, urllib.request
url = "http://flektor-server:3000/flektor.api.v1.WorkflowService/" + sys.argv[1]
headers = {"authorization": "Bearer " + os.environ["TOKEN"], "content-type": "application/json"}
print(urllib.request.urlopen(urllib.request.Request(url, os.environ["BODY"].encode(), headers), timeout=10).read().decode())' "$1" | tr -d ' '
}
retry() {
  for _ in $(seq 1 20); do "$@" 2>last.log && return; sleep 1; done
  fail "$(cat last.log)"
}
retry register flektor-server order.json
register flektor-server slow.json
retry register flektor-server-volatile order.json
echo "volatile server: $(load flektor-server-volatile 3)"

reach='import sys, urllib.request; print(urllib.request.urlopen(sys.argv[1], timeout=3).status)'
[[ "$(k exec client --container python -- python3 -c "$reach" http://flektor-server:3000/readyz)" == 200 ]] || fail "the client is blocked"
if k exec stranger -- python3 -c "$reach" http://flektor-server:3000/readyz >/dev/null 2>&1; then
  [[ "${SKIP_NETWORK_POLICY:-}" == 1 ]] || fail "another pod reached the server: does this cluster enforce NetworkPolicy?"
  echo "network: SKIPPED the policy check, because this cluster does not enforce NetworkPolicy"
fi
if k exec client --container python -- python3 -c "$reach" http://flektor-server:50052/ >/dev/null 2>&1; then fail "administration is reachable"; fi
[[ -z "$(k get services --output jsonpath='{.items[?(@.spec.type!="ClusterIP")].metadata.name}')" ]] || fail "a service is public"
echo "network: no service is public and administration is not reachable"

scope='{"organization":"acme","project":"orders","environment":"test"}'
started="$(api StartWorkflow "{\"scope\":$scope,\"workflowId\":\"slow-order\",\"workflowVersion\":\"1.0.0\",\"inputJson\":\"{}\",\"idempotencyKey\":\"order-1\"}")"
execution="$(sed -E 's/.*"execution":(\{[^}]*\}).*/\1/' <<<"$started")"
load flektor-server 25 > load.log 2>&1 & loading=$!
begun=$SECONDS
k delete pod --selector app=flektor-server --wait=false --grace-period=0 --force >/dev/null 2>&1
k rollout status deployment/flektor-server --timeout=60s >/dev/null || fail "the pods were not replaced"
echo "both pods killed: ready again after $((SECONDS - begun)) s"
k scale deployment/flektor-server --replicas=3 >/dev/null
k rollout status deployment/flektor-server --timeout=60s >/dev/null || fail "the scale-out failed"
connections="$(k exec deployment/postgres -- psql --username postgres --dbname flektor --tuples-only --no-align \
  --command "select count(*) from pg_stat_activity where datname = 'flektor' and pid <> pg_backend_pid()")"
begun=$SECONDS
k rollout restart deployment/flektor-server >/dev/null
k rollout status deployment/flektor-server --timeout=120s >/dev/null || fail "the rolling update failed"
echo "3 replicas used $connections database connections; rolling update took $((SECONDS - begun)) s"
wait "$loading" || fail "orders were lost: $(cat load.log)"
echo "load during replacement, scale-out, and update: $(cat load.log)"
finished=""
for _ in $(seq 1 30); do
  finished="$(api GetWorkflowStatus "{\"scope\":$scope,\"execution\":$execution}" 2>&1)" && grep -q '"terminal":true' <<<"$finished" && break
  sleep 1
done
grep -q '"status":"succeeded"' <<<"$finished" || fail "the order that ran during the replacement did not finish: $finished"

ready() { k get deployment/flektor-server --output jsonpath='{.status.readyReplicas}'; }
until_ready() { # <expected replicas>
  for _ in $(seq 1 90); do [[ "$(ready)" == "$1" ]] && return; sleep 1; done
  fail "expected '$1' ready replicas, found '$(ready)'"
}
load flektor-server 20 > load.log 2>&1 & loading=$!
sleep 3
k scale deployment/postgres --replicas=0 >/dev/null
begun=$SECONDS; until_ready ""
echo "database stopped: no server is ready after $((SECONDS - begun)) s"
k scale deployment/postgres --replicas=1 >/dev/null
begun=$SECONDS; until_ready 3
echo "database started: 3 servers are ready after $((SECONDS - begun)) s"
wait "$loading" || fail "orders were lost in the outage: $(cat load.log)"
echo "load during the outage: $(cat load.log)"

restarts() { k get pods --selector app=flektor-server --output jsonpath='{.items[*].status.containerStatuses[0].restartCount}'; }
before="$(restarts)"
make_identity_key second
k exec --stdin issuer -- sh -c 'cat > /keys/jwks.json' < issuer/jwks.json
token="$(make_token second)"
begun=$SECONDS
until load flektor-server 1 >/dev/null 2>&1; do ((SECONDS - begun < 90)) || fail "the new signing key was not accepted"; done
[[ "$(restarts)" == "$before" ]] || fail "a server restarted during the key rotation"
echo "new signing key accepted by the servers after $((SECONDS - begun)) s without a restart"
logs="$(k logs --selector app=flektor-server --tail=-1)"
if grep -qF -e "$token" -e "$password" -e "$(cat token)" <<<"$logs"; then fail "a server printed a secret"; fi
echo "Kubernetes profiles passed"
