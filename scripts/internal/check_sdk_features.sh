#!/usr/bin/env sh

set -eu

repository_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$repository_root"
. "$script_dir/timing.sh"

run_step "common SDK session contract" python3 "$script_dir/check_session_inventory.py"
run_step "Rust SDK and native runtime product profiles" python3 "$script_dir/check_sdk_product_profiles.py"

skip_no_default=0
exhaustive=1
for argument in "$@"; do
  case "$argument" in
    --skip-no-default) skip_no_default=1 ;;
    --profiles-only) exhaustive=0 ;;
    *)
      printf '%s\n' "Usage: check_sdk_features.sh [--skip-no-default] [--profiles-only]" >&2
      exit 2
      ;;
  esac
done

run_step "SDK default features" cargo check -p flektor-sdk --locked
if [ "$skip_no_default" -eq 0 ]; then
  run_step "SDK without default features" cargo check -p flektor-sdk --no-default-features --locked
fi

if [ "$exhaustive" -eq 1 ]; then
  run_step "SDK feature matrix" \
    cargo hack check -p flektor-sdk --each-feature --exclude-features default \
      --exclude-no-default-features --exclude-all-features --locked
fi

run_step "SDK authoring profile parity" \
  cargo test -p flektor-sdk --no-default-features --features authoring --test authoring_profile_parity --locked
run_step "SDK runtime profile authoring parity" \
  cargo test -p flektor-sdk --no-default-features --features runtime --test authoring_profile_parity --locked

run_step "SDK all features" cargo check -p flektor-sdk --all-features --locked
run_step "Native runtime feature" cargo check -p flektor-app-loopback --no-default-features --features runtime --locked
