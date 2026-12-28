#!/usr/bin/env bash
set -euo pipefail

if [[ "${1:-}" != "" && "${1:-}" != "--sbom-only" ]]; then
  echo "usage: $0 [--sbom-only]" >&2
  exit 2
fi

bin_dir="$HOME/.local/bin"
mkdir -p "$bin_dir"
work_dir="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/flektor-release-tools.XXXXXX")"
trap 'rm -rf "$work_dir"' EXIT

syft_archive="syft_1.54.0_linux_amd64.tar.gz"
curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 \
  "https://github.com/anchore/syft/releases/download/v1.54.0/$syft_archive" \
  --output "$work_dir/$syft_archive"
printf '%s  %s\n' \
  '54a87372498168b2d033e876fd41fa4e8035b872699e525a57046e1f2f09c860' \
  "$work_dir/$syft_archive" | sha256sum --check --status
tar -xzf "$work_dir/$syft_archive" -C "$bin_dir" syft

if [[ "${1:-}" != "--sbom-only" ]]; then
  curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 \
    'https://github.com/google/osv-scanner/releases/download/v2.6.0/osv-scanner_linux_amd64' \
    --output "$bin_dir/osv-scanner"
  printf '%s  %s\n' \
    'ca69b3d3cd08f889a49dc0a383122f71cc528b83803671df5fd874d97485b108' \
    "$bin_dir/osv-scanner" | sha256sum --check --status
  chmod 0755 "$bin_dir/osv-scanner"
fi

# Docker Hub index digest for cyclonedx/cyclonedx-cli 0.33.1.
docker pull 'cyclonedx/cyclonedx-cli@sha256:252c2e26f468c25fea1e63ecde1bc3198ad6e9dbb57f5ed3236bddcb2281b3a7'
echo "$bin_dir" >> "$GITHUB_PATH"
"$bin_dir/syft" version
if [[ "${1:-}" != "--sbom-only" ]]; then
  "$bin_dir/osv-scanner" --version
fi
