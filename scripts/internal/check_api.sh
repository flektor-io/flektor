#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repository_root"

python3 "$script_dir/release_candidate_baseline.py"

case $# in
  0) set -- flektor-contracts flektor-core flektor-runtime flektor-host flektor-plugin-sdk flektor-sdk ;;
  2)
    if [ "$1" != "--package" ]; then
      printf '%s\n' "Usage: check_api.sh [--package <public-package>]" >&2
      exit 2
    fi
    case "$2" in
      flektor-contracts|flektor-core|flektor-runtime|flektor-host|flektor-plugin-sdk|flektor-sdk) set -- "$2" ;;
      *) printf '%s\n' "Unknown public package: $2" >&2; exit 2 ;;
    esac
    ;;
  *) printf '%s\n' "Usage: check_api.sh [--package <public-package>]" >&2; exit 2 ;;
esac

required_version="0.52.0"
if ! command -v cargo-public-api >/dev/null 2>&1; then
  printf '%s\n' "cargo-public-api $required_version is required. Install it with:" >&2
  printf '%s\n' "  cargo install cargo-public-api --version $required_version --locked" >&2
  exit 1
fi
installed_version=$(cargo public-api --version | awk '{print $NF}')
if [ "$installed_version" != "$required_version" ]; then
  printf '%s\n' "cargo-public-api $required_version is required; found $installed_version." >&2
  exit 1
fi

baseline_root="$repository_root/api/public-api"
manifest_for() {
  case "$1" in
    flektor-contracts) printf '%s\n' "$repository_root/engine/host-api/Cargo.toml" ;;
    flektor-core) printf '%s\n' "$repository_root/engine/core/Cargo.toml" ;;
    flektor-runtime) printf '%s\n' "$repository_root/engine/runtime/Cargo.toml" ;;
    flektor-host) printf '%s\n' "$repository_root/hosting/Cargo.toml" ;;
    flektor-plugin-sdk) printf '%s\n' "$repository_root/plugins/api/Cargo.toml" ;;
    flektor-sdk) printf '%s\n' "$repository_root/sdk/rust/Cargo.toml" ;;
  esac
}

tmp_root=$(mktemp -d "${TMPDIR:-/tmp}/flektor-api.XXXXXX")
lock_hash_before=$(git hash-object "$repository_root/Cargo.lock")
trap 'rm -rf "$tmp_root"' EXIT HUP INT TERM

for package in "$@"; do
  for profile in default no-default-features all-features; do
    baseline="$baseline_root/$package/$profile.txt"
    raw="$tmp_root/$package-$profile.txt"
    case "$profile" in
      default) cargo public-api --manifest-path "$(manifest_for "$package")" --simplified --color never >"$raw" ;;
      no-default-features) cargo public-api --manifest-path "$(manifest_for "$package")" --no-default-features --simplified --color never >"$raw" ;;
      all-features) cargo public-api --manifest-path "$(manifest_for "$package")" --all-features --simplified --color never >"$raw" ;;
    esac
    if [ ! -f "$baseline" ]; then
      printf '%s\n' "Missing API baseline: $baseline" >&2
      exit 1
    fi
    if ! diff -u "$baseline" "$raw"; then
      printf '%s\n' "Public API changed for $package ($profile)." >&2
      printf '%s\n' "If intentional, regenerate and review with: ./scripts/sync_generated.sh --write --only api" >&2
      exit 1
    fi
  done
done

for package in flektor-contracts flektor-core flektor-runtime flektor-host flektor-plugin-sdk flektor-sdk; do
  if [ ! -d "$baseline_root/$package" ]; then
    printf '%s\n' "Missing API baseline directory: $baseline_root/$package" >&2
    exit 1
  fi
done
if [ -e "$baseline_root/flektor-kernel" ]; then
  printf '%s\n' "Obsolete Rust kernel package baseline remains under $baseline_root/flektor-kernel." >&2
  printf '%s\n' "Remove it through: ./scripts/sync_generated.sh --write --only api" >&2
  exit 1
fi
if [ -e "$repository_root/sdk/rust/protocol-generated" ]; then
  printf '%s\n' "Obsolete SDK protobuf copies remain; remove them with: ./scripts/sync_generated.sh --write --only protobuf" >&2
  exit 1
fi

lock_hash_after=$(git hash-object "$repository_root/Cargo.lock")
if [ "$lock_hash_before" != "$lock_hash_after" ]; then
  printf '%s\n' "cargo-public-api changed Cargo.lock; API checks must not rewrite the lockfile." >&2
  exit 1
fi

printf '%s\n' "Public API snapshots match."
