#!/usr/bin/env bash
# Install the staged npm tarballs of one target outside the checkout and run them.
set -euo pipefail

target="${1:?target triple is required}"
candidate_dir="$(cd "${2:?candidate TypeScript directory is required}" && pwd)"
consumer_dir="${3:?consumer directory is required}"
repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

runtime_package="$(python3 - "$repository_root" "$target" <<'PY'
import json
import sys
from pathlib import Path

path = Path(sys.argv[1]) / "sdk/metadata/inventory/native-host-support.json"
support = json.loads(path.read_text(encoding="utf-8"))
target = next(item for item in support["targets"] if item["triple"] == sys.argv[2])
sys.stdout.write(f"{target['npmPackage']} {support['sdkVersion']}")
PY
)"
sdk_version="${runtime_package#* }"
runtime_package="${runtime_package% *}"
runtime_name="${runtime_package#@}"

mkdir -p "$consumer_dir"
consumer_dir="$(cd "$consumer_dir" && pwd)"
cp "$candidate_dir/flektor-io-sdk-${sdk_version}.tgz" "$consumer_dir/sdk.tgz"
cp "$candidate_dir/${runtime_name//\//-}-${sdk_version}.tgz" "$consumer_dir/runtime.tgz"
cp "$repository_root/sdk/typescript/scripts/smoke-installed-package.mjs" "$consumer_dir/smoke.mjs"
cat > "$consumer_dir/run.sh" <<'RUN'
set -eu
npm init --yes >/dev/null
npm install --no-audit --no-fund ./sdk.tgz ./runtime.tgz
for profile in runtime service testing; do
  FLEKTOR_SMOKE_PROFILE="$profile" node ./smoke.mjs
done
RUN

case "$target" in
  *-unknown-linux-musl)
    # npm rejects a musl package on a glibc runner.
    docker run --rm --user "$(id -u):$(id -g)" --env HOME=/tmp \
      --volume "$consumer_dir:/consumer" --workdir /consumer \
      node:26.14.0-alpine sh ./run.sh
    ;;
  *)
    (cd "$consumer_dir" && bash ./run.sh)
    ;;
esac
