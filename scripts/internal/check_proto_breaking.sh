#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repository_root"

required_version="1.76.0"
if ! command -v buf >/dev/null 2>&1; then
  printf '%s\n' "buf $required_version is required. Install the pinned Buf CLI before running this check." >&2
  exit 1
fi
installed_version=$(buf --version)
if [ "$installed_version" != "$required_version" ]; then
  printf '%s\n' "buf $required_version is required; found $installed_version." >&2
  exit 1
fi

baseline_ref=$(python3 "$script_dir/compatibility_baseline.py" --surface protobuf)

for module in contracts/1.0.0/proto transport/proto hosting/proto/plugin; do
  if buf breaking "$module" \
    --against ".git#ref=$baseline_ref,subdir=$module"; then
    printf '%s\n' "Protobuf compatibility matches baseline $baseline_ref: $module."
  else
    printf '%s\n' "Protobuf compatibility check failed against $baseline_ref: $module." >&2
    exit 1
  fi
done
