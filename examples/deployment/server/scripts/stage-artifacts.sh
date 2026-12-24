#!/usr/bin/env bash
# Copy the server binaries and their notices into the image build context, with checksums.
set -euo pipefail

binaries="${1:?usage: stage-artifacts.sh <directory with flektor-server and flektorctl>}"
example="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repository="$(cd "$example/../../.." && pwd)"
stage="$example/.build"

rm -rf "$stage"
mkdir -p "$stage"
for binary in flektor-server flektorctl; do
  install -m 0555 "$binaries/$binary" "$stage/$binary"
done
install -m 0444 "$repository/LICENSE" "$repository/THIRD-PARTY-NOTICES.txt" "$stage/"
cd "$stage"
sha256sum flektor-server flektorctl LICENSE THIRD-PARTY-NOTICES.txt > SHA256SUMS
