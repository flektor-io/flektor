#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repository_root"

if ! command -v rustup >/dev/null 2>&1 || ! rustup toolchain list | grep -Eq '^1\.95\.0(-|[[:space:]])'; then
  printf '%s\n' "Rust 1.95.0 is required for the MSRV check." >&2
  printf '%s\n' "Install it with: rustup toolchain install 1.95.0 --profile minimal --component rustfmt" >&2
  exit 1
fi

status=0

run_check() {
  description=$1
  shift
  printf '\n==> %s\n' "$description"
  if "$@"; then
    printf '<== %s passed\n' "$description"
    return 0
  else
    result=$?
    printf '<== %s failed with status %s\n' "$description" "$result" >&2
    return "$result"
  fi
}

run_check "Rust 1.95 toolchain" rustup run 1.95.0 rustc --version --verbose || status=1
run_check "workspace check on Rust 1.95" \
  rustup run 1.95.0 cargo check --workspace --exclude flektor-app-benchmarks --exclude rdkafka --all-targets --all-features --locked || status=1
# A pull request only compiles at the MSRV; the scheduled run on main also runs the tests.
if [ "${FLEKTOR_MSRV_SCOPE:-all}" != check ]; then
  run_check "workspace tests on Rust 1.95" \
    rustup run 1.95.0 cargo test --workspace --exclude flektor-app-benchmarks --exclude rdkafka --all-targets --all-features --locked -- --test-threads=1 || status=1
fi

for package in flektor-plugin-sdk flektor-contracts flektor-core flektor-runtime flektor-host flektor-sdk flektor-connector-http flektor-connector-s3 flektor-connector-decision-table flektor-infrastructure-identity-oidc flektor-connector-http-provider flektor-connector-s3-provider flektor-cli; do
  run_check "independent package on Rust 1.95: $package" \
    rustup run 1.95.0 cargo check -p "$package" --lib --all-features --locked || status=1
done

exit "$status"
