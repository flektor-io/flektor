#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repository_root"

if ! command -v bun >/dev/null 2>&1; then
  printf '%s\n' "Bun is required for the TypeScript contract checks." >&2
  exit 1
fi
required_bun_version="1.4.5"
installed_bun_version=$(bun --version)
if [ "$installed_bun_version" != "$required_bun_version" ]; then
  printf '%s\n' "Bun $required_bun_version is required; found $installed_bun_version." >&2
  exit 1
fi

before=$(mktemp "${TMPDIR:-/tmp}/flektor-contracts-before.XXXXXX")
after=$(mktemp "${TMPDIR:-/tmp}/flektor-contracts-after.XXXXXX")
trap 'rm -f "$before" "$after"' EXIT HUP INT TERM

git status --porcelain=v1 --untracked-files=all >"$before"
# The bundle outputs under sdk/typescript/packages/*/.generated are gitignored, so a fresh checkout
# has none. Materialize them first; drift in tracked files (manifest, baseline) is still reported
# by the git status comparison at the end of this script.
contracts_phase=${FLEKTOR_CONTRACTS_PHASE:-all}
case $contracts_phase in
  all|checks|typescript) ;;
  *)
    printf '%s\n' "FLEKTOR_CONTRACTS_PHASE must be all, checks, or typescript." >&2
    exit 2
    ;;
esac

python3 "$repository_root/scripts/internal/generate_contract_bundle.py" --write
python3 "$repository_root/scripts/internal/generate_execution_status.py" --check

if [ "$contracts_phase" = all ] || [ "$contracts_phase" = checks ]; then
  python3 "$repository_root/scripts/internal/generate_contract_bundle.py" --check
  python3 "$repository_root/scripts/internal/check_error_catalog_text.py"
  python3 "$repository_root/scripts/internal/check_generated_manifest.py"
  python3 "$repository_root/scripts/internal/check_contract_ownership.py"
  python3 "$repository_root/scripts/internal/check_support_rings.py"
  python3 "$repository_root/scripts/tests/test_contract_bundle.py"
  python3 "$repository_root/scripts/internal/check_durable_migrations.py"
  cargo test --locked -p flektor-runtime --lib native_operator_identity_fixture_matches_registered_operators
  # The C header, Rust exports, and frozen native ABI component must stay in sync.
  FLEKTOR_FORCE_NATIVE_BUILD=1 cargo test --locked -p flektor-app-loopback --test contract_documentation
fi

if [ "$contracts_phase" = all ] || [ "$contracts_phase" = typescript ]; then
  # Managed TypeScript Host tests use the locally built bridge and should not need a published release.
  export FLEKTOR_FORCE_NATIVE_BUILD=1
  unset FLEKTOR_SKIP_NATIVE_BUILD
  python3 "$repository_root/scripts/release/package_native_hosts.py"
  # Subsequent TypeScript checks rebuild the SDK several times; reuse this revision-pinned artifact.
  export FLEKTOR_SKIP_NATIVE_BUILD=1
  export FLEKTOR_NATIVE_RUNTIME_ASSET_DIR="$repository_root/target/sdk-host-assets"
  export FLEKTOR_CACHE_DIR="$repository_root/target/sdk-host-test-cache"

  (
    cd "$repository_root/sdk/typescript"
    bun install --frozen-lockfile
    if [ "${1:-}" = "--wasm" ] || [ ! -f .generated/wasm/flektor_sdk_shared_core_wasm.js ]; then
      bun run generate:wasm
    fi
    if [ "${1:-}" = "--wasm" ] || [ ! -f .generated/wasm-decision-table/flektor_decision_table_wasm.js ]; then
      bun run generate:wasm:decision-table
    fi
    if [ "${1:-}" = "--wasm" ] || [ ! -f .generated/wasm-kernel/flektor_sdk.js ]; then
      bun run generate:wasm-kernel
    fi
    bun run check
    if [ "${1:-}" = "--wasm" ]; then
      bun run check:wasm
      bun run check:wasm:decision-table
      bun run test:wasm:package
    fi
  )
fi

git status --porcelain=v1 --untracked-files=all >"$after"
if ! diff -u "$before" "$after"; then
  printf '%s\n' "Contract checks changed versioned or generated files." >&2
  printf '%s\n' "Regenerate intentionally, review the diff, and commit the generated output:" >&2
  printf '%s\n' "  ./scripts/sync_generated.sh --write --only authoring,contracts,dts" >&2
  printf '%s\n' "Then re-run: ./scripts/check.sh contracts --wasm" >&2
  exit 1
fi

printf '%s\n' "Contract and generated-file checks passed without repository changes."
