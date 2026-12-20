#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repository_root"
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-1}
export CARGO_INCREMENTAL=${CARGO_INCREMENTAL:-0}

packages="flektor-plugin-sdk flektor-contracts flektor-core flektor-runtime flektor-host flektor-sdk"
python3 "$script_dir/check_published_packages.py"

for package in $packages; do
  printf 'Checking publishable package %s...\n' "$package"
  cargo check -p "$package" --lib --locked
  cargo package --list -p "$package" --locked --allow-dirty >/dev/null
done

minimal_versions_root=$(mktemp -d "${TMPDIR:-/tmp}/flektor-minimal-versions.XXXXXX")
original_lock_hash=$(git hash-object "$repository_root/Cargo.lock")
original_lock_backup="$minimal_versions_root/Cargo.lock"
cp -p "$repository_root/Cargo.lock" "$original_lock_backup"

restore_lockfile() {
  cp -p "$original_lock_backup" "$repository_root/Cargo.lock"
}

cleanup() {
  restore_lockfile
  rm -rf "$minimal_versions_root"
}

trap cleanup EXIT HUP INT TERM

printf '%s\n' "Resolving direct dependencies to their minimum compatible versions..."
cargo +nightly-2026-10-03 update --manifest-path "$repository_root/Cargo.toml" \
  -Z direct-minimal-versions

for package in $packages; do
  printf 'Checking minimal direct dependency versions for %s...\n' "$package"
  cargo +nightly-2026-10-03 check --manifest-path "$repository_root/Cargo.toml" \
    --locked -p "$package" --lib
done

printf '%s\n' "Checking the SDK authoring profile with minimal direct dependency versions..."
cargo +nightly-2026-10-03 check --manifest-path "$repository_root/Cargo.toml" \
  --locked -p flektor-sdk --lib --no-default-features --features authoring

restore_lockfile
final_lock_hash=$(git hash-object "$repository_root/Cargo.lock")
if [ "$original_lock_hash" != "$final_lock_hash" ]; then
  printf '%s\n' "Minimal-version validation modified the workspace Cargo.lock." >&2
  exit 1
fi

printf '%s\n' "Published Rust package profiles pass direct minimal-version checks."
