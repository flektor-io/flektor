#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/.." && pwd)
cd "$repository_root"

mode=""
only=""
changed=0
required_bun_version="1.4.5"

usage() {
  cat <<'EOF'
Usage:
  ./scripts/sync_generated.sh --write [--only <scopes>] [--changed]
  ./scripts/sync_generated.sh --write-baseline
  ./scripts/sync_generated.sh --check [--only <scopes>] [--changed]
  ./scripts/sync_generated.sh --help

Regenerate or validate checked-in generated surfaces without CI auto-updating
baselines. Review the resulting diff before committing.

Scopes (comma-separated for --only):
  authoring  Rust authoring semantic + manifest digests from authoring.schema.json
  schemas    HostOptions and runtime configuration schemas from the Rust registry
  contracts  Neutral contract bundle outputs and related digests
  operation-catalog  Versioned operator catalog, authoring patterns, and derived operation schema
  admin-catalog  Generated Host Admin permissions and operation catalogs
  api        Public Rust API baselines under api/public-api/
  dts        TypeScript declaration baselines under sdk/typescript/api/typescript/
  cli        Generated flektorctl docs under docs/reference/cli.md
  host-options-types  Typed HostOptions sections and language parity inventory
  execution-status  Rust and TypeScript execution status enums from the versioned schema
  protobuf  Remove obsolete SDK protobuf copies; Host builds them from protocol contracts
  package-assets  Versioned JSON resources embedded by standalone Core and Runtime packages
  decision-records  Concise records and legacy-anchor pointers for closed RFCs
  references  Configuration, errors, metrics, operations, and capability reference pages
  feature-guides  English feature guide slugs, legacy path aliases, and the compatibility index

Defaults:
  Without --only or --changed, all scopes run.
  With --changed, scopes are inferred from git paths relative to HEAD.

`--write-baseline` rebuilds the bundle from its canonical component files, refreshes
`contracts/1.0.0/contract-baseline.json`, and regenerates the bundle outputs. This advances the
compatibility checkpoint; use it only after reviewing an intentional contract change.

Examples:
  ./scripts/sync_generated.sh --write
  ./scripts/sync_generated.sh --write-baseline
  ./scripts/sync_generated.sh --check --only api,contracts
  ./scripts/sync_generated.sh --write --only cli
  ./scripts/sync_generated.sh --write --changed
EOF
}

fail() {
  printf '%s\n' "$*" >&2
  exit 1
}

require_bun() {
  if ! command -v bun >/dev/null 2>&1; then
    fail "Bun $required_bun_version is required for the dts scope."
  fi
  installed_bun_version=$(bun --version)
  if [ "$installed_bun_version" != "$required_bun_version" ]; then
    fail "Bun $required_bun_version is required for the dts scope; found $installed_bun_version."
  fi
}

parse_only() {
  raw=$1
  old_ifs=$IFS
  IFS=,
  # shellcheck disable=SC2086
  set -- $raw
  IFS=$old_ifs
  for item in "$@"; do
    case $item in
      authoring|schemas|contracts|operation-catalog|admin-catalog|api|dts|cli|host-options-types|execution-status|protobuf|package-assets|decision-records|references|feature-guides) ;;
      "") ;;
      *) fail "Unknown scope '$item'. Expected authoring, schemas, contracts, operation-catalog, admin-catalog, api, dts, cli, host-options-types, execution-status, protobuf, package-assets, decision-records, references, or feature-guides." ;;
    esac
  done
}

scope_selected() {
  name=$1
  if [ -z "$only" ]; then
    return 0
  fi
  case ",$only," in
    *",$name,"*) return 0 ;;
    *) return 1 ;;
  esac
}

infer_scopes_from_paths() {
  python3 "$repository_root/scripts/internal/generated_scopes.py" --changed --root "$repository_root"
}

write_authoring() {
  printf '%s\n' "Writing authoring semantic artifacts..."
  python3 "$repository_root/scripts/internal/generate_authoring_contract.py"
}

check_authoring() {
  printf '%s\n' "Checking authoring semantic artifacts..."
  before_semantic=$(mktemp "${TMPDIR:-/tmp}/flektor-authoring-semantic.XXXXXX")
  before_manifest=$(mktemp "${TMPDIR:-/tmp}/flektor-authoring-manifest.XXXXXX")
  cp "$repository_root/sdk/rust/src/authoring_semantic.rs" "$before_semantic"
  cp "$repository_root/sdk/metadata/generated/generated-manifest.json" "$before_manifest"
  status=0
  if ! python3 "$repository_root/scripts/internal/generate_authoring_contract.py"; then
    cp "$before_semantic" "$repository_root/sdk/rust/src/authoring_semantic.rs"
    cp "$before_manifest" "$repository_root/sdk/metadata/generated/generated-manifest.json"
    rm -f "$before_semantic" "$before_manifest"
    fail "Authoring generation failed."
  fi
  if ! diff -q "$before_semantic" "$repository_root/sdk/rust/src/authoring_semantic.rs" >/dev/null; then
    status=1
    diff -u "$before_semantic" "$repository_root/sdk/rust/src/authoring_semantic.rs" || true
  fi
  if ! diff -q "$before_manifest" "$repository_root/sdk/metadata/generated/generated-manifest.json" >/dev/null; then
    status=1
    diff -u "$before_manifest" "$repository_root/sdk/metadata/generated/generated-manifest.json" || true
  fi
  cp "$before_semantic" "$repository_root/sdk/rust/src/authoring_semantic.rs"
  cp "$before_manifest" "$repository_root/sdk/metadata/generated/generated-manifest.json"
  rm -f "$before_semantic" "$before_manifest"
  if [ "$status" -ne 0 ]; then
    fail "Authoring generated files are stale. Repair with: ./scripts/sync_generated.sh --write --only authoring,contracts"
  fi
  printf '%s\n' "Authoring semantic artifacts match."
}

write_contracts() {
  printf '%s\n' "Generating contract bundle outputs from canonical component files..."
  python3 "$repository_root/scripts/internal/generate_kernel_conformance.py"
  python3 "$repository_root/scripts/internal/generate_contract_bundle.py" --write
}

write_contract_baseline() {
  printf '%s\n' "Rebuilding the contract bundle and refreshing its compatibility checkpoint..."
  python3 "$repository_root/scripts/internal/generate_contract_bundle.py" --write-baseline
}

check_contracts() {
  printf '%s\n' "Checking contract bundle outputs..."
  python3 "$repository_root/scripts/internal/generate_kernel_conformance.py" --check
  python3 "$repository_root/scripts/internal/generate_execution_status.py" --check
  if ! python3 "$repository_root/scripts/internal/generate_contract_bundle.py" --check; then
    fail "Contract bundle outputs are stale. Repair with: ./scripts/sync_generated.sh --write --only contracts"
  fi
  if ! python3 "$repository_root/scripts/internal/check_generated_manifest.py"; then
    fail "Generated manifest digests are stale. Repair with: ./scripts/sync_generated.sh --write --only authoring,contracts"
  fi
  printf '%s\n' "Contract bundle outputs match."
  printf '%s\n' "For bundle unit tests and the TypeScript/Wasm gate, run: ./scripts/check.sh contracts --wasm"
}

write_operation_catalog() {
  printf '%s\n' "Generating the versioned operation catalog from operator descriptors..."
  python3 "$repository_root/scripts/internal/generate_operation_catalog.py" --write
}

check_operation_catalog() {
  printf '%s\n' "Checking the versioned operation catalog against operator descriptors..."
  python3 "$repository_root/scripts/internal/generate_operation_catalog.py" --check
}

write_admin_catalog() {
  printf '%s\n' "Writing Host Admin permission and operation catalogs..."
  python3 "$repository_root/scripts/internal/generate_admin_catalog.py" --write
}

check_admin_catalog() {
  printf '%s\n' "Checking Host Admin permission and operation catalogs..."
  python3 "$repository_root/scripts/internal/generate_admin_catalog.py" --check
}

write_schemas() {
  printf '%s\n' "Writing configuration schemas from the Rust registry..."
  python3 "$repository_root/scripts/internal/generate_host_options_schema.py" --write
}

check_schemas() {
  printf '%s\n' "Checking configuration schemas against the Rust registry..."
  python3 "$repository_root/scripts/internal/generate_host_options_schema.py" --check
}

require_public_api() {
  required_version="0.52.0"
  if ! command -v cargo-public-api >/dev/null 2>&1; then
    fail "cargo-public-api $required_version is required. Install it with: cargo install cargo-public-api --version $required_version --locked"
  fi
  installed_version=$(cargo public-api --version | awk '{print $NF}')
  if [ "$installed_version" != "$required_version" ]; then
    fail "cargo-public-api $required_version is required; found $installed_version."
  fi
}

write_api() {
  require_public_api
  printf '%s\n' "Writing public API baselines..."
  baseline_root="$repository_root/api/public-api"
  lock_hash_before=$(git hash-object "$repository_root/Cargo.lock")
  tmp_root=$(mktemp -d "${TMPDIR:-/tmp}/flektor-api-update.XXXXXX")
  trap 'rm -rf "$tmp_root"' EXIT HUP INT TERM
  for entry in \
    flektor-contracts:engine/host-api \
    flektor-core:engine/core \
    flektor-runtime:engine/runtime \
    flektor-host:hosting \
    flektor-plugin-sdk:plugins/api \
    flektor-sdk:sdk/rust; do
    package=${entry%%:*}
    package_path=${entry#*:}
    mkdir -p "$tmp_root/$package"
    for profile in default no-default-features all-features; do
      output="$tmp_root/$package/$profile.txt"
      case "$profile" in
        default) cargo public-api --manifest-path "$repository_root/$package_path/Cargo.toml" --simplified --color never >"$output" ;;
        no-default-features) cargo public-api --manifest-path "$repository_root/$package_path/Cargo.toml" --no-default-features --simplified --color never >"$output" ;;
        all-features) cargo public-api --manifest-path "$repository_root/$package_path/Cargo.toml" --all-features --simplified --color never >"$output" ;;
      esac
    done
  done
  lock_hash_after=$(git hash-object "$repository_root/Cargo.lock")
  if [ "$lock_hash_before" != "$lock_hash_after" ]; then
    rm -rf "$tmp_root"
    fail "cargo-public-api changed Cargo.lock; refusing to update baselines."
  fi
  for package in flektor-contracts flektor-core flektor-runtime flektor-host flektor-plugin-sdk flektor-sdk; do
    mkdir -p "$baseline_root/$package"
    for profile in default no-default-features all-features; do
      mv "$tmp_root/$package/$profile.txt" "$baseline_root/$package/$profile.txt"
    done
  done
  rm -rf "$baseline_root/flektor-kernel"
  python3 "$repository_root/scripts/internal/sync_session_rust_surface.py"
  rm -rf "$tmp_root"
  printf '%s\n' "Updated public API baselines under api/public-api/."
}

check_api() {
  printf '%s\n' "Checking public API baselines..."
  "$repository_root/scripts/internal/check_api.sh"
}

write_cli() {
  printf '%s\n' "Writing flektorctl docs..."
  python3 "$repository_root/scripts/internal/generate_cli_docs.py"
}

check_cli() {
  printf '%s\n' "Checking flektorctl docs..."
  if ! python3 "$repository_root/scripts/internal/generate_cli_docs.py" --check; then
    fail "docs/reference/cli.md is stale. Repair with: ./scripts/sync_generated.sh --write --only cli"
  fi
  printf '%s\n' "flektorctl docs match."
}

write_host_options_types() {
  printf '%s\n' "Writing typed HostOptions SDK surfaces..."
  python3 "$repository_root/scripts/internal/generate_host_options_types.py" --write
}

check_host_options_types() {
  printf '%s\n' "Checking typed HostOptions SDK surfaces..."
  if ! python3 "$repository_root/scripts/internal/generate_host_options_types.py" --check; then
    fail "HostOptions type artifacts are stale. Repair with: ./scripts/sync_generated.sh --write --only host-options-types"
  fi
}

write_execution_status() {
  printf '%s\n' "Writing SDK execution status types from the versioned schema..."
  python3 "$repository_root/scripts/internal/generate_execution_status.py" --write
}

check_execution_status() {
  printf '%s\n' "Checking SDK execution status types..."
  python3 "$repository_root/scripts/internal/generate_execution_status.py" --check
}

write_packaged_protobuf() {
  printf '%s\n' "Removing obsolete packaged SDK protobuf copies..."
  rm -rf "$repository_root/sdk/rust/protocol-generated"
}

check_packaged_protobuf() {
  if [ -e "$repository_root/sdk/rust/protocol-generated" ]; then
    fail "Obsolete SDK protobuf copies remain. Repair with: ./scripts/sync_generated.sh --write --only protobuf"
  fi
  printf '%s\n' "The Host build owns generated protobuf outputs."
}

write_package_assets() {
  printf '%s\n' "Copying versioned JSON resources into standalone package sources..."
  python3 "$repository_root/scripts/internal/generate_package_assets.py" --write
}

check_package_assets() {
  printf '%s\n' "Checking standalone package JSON resources..."
  python3 "$repository_root/scripts/internal/generate_package_assets.py" --check
}

write_decision_records() {
  printf '%s\n' "Writing closed RFC decision records and compatibility pointers..."
  python3 "$repository_root/scripts/internal/generate_decision_records.py" --write
}

check_decision_records() {
  printf '%s\n' "Checking closed RFC decision records and compatibility pointers..."
  python3 "$repository_root/scripts/internal/generate_decision_records.py" --check
}

write_references() {
  printf '%s\n' "Writing generated reference documentation..."
  python3 "$repository_root/scripts/internal/generate_reference_docs.py" --write
  python3 "$repository_root/scripts/internal/render_status.py" --write
}

check_references() {
  printf '%s\n' "Checking generated reference documentation..."
  python3 "$repository_root/scripts/internal/generate_reference_docs.py" --check
  python3 "$repository_root/scripts/internal/render_status.py" --check
}

write_feature_guides() {
  printf '%s\n' "Writing legacy feature-guide aliases and the compatibility index..."
  python3 "$repository_root/scripts/internal/generate_feature_guide_aliases.py" --write
}

check_feature_guides() {
  printf '%s\n' "Checking legacy feature-guide aliases and the compatibility index..."
  python3 "$repository_root/scripts/internal/generate_feature_guide_aliases.py" --check
}

write_dts() {
  require_bun
  printf '%s\n' "Writing TypeScript declaration baselines..."
  (
    cd "$repository_root/sdk/typescript"
    bun install --frozen-lockfile
    bun run generate
    bun run build
    bun scripts/update-dts-baselines.ts
  )
}

check_dts() {
  require_bun
  printf '%s\n' "Checking TypeScript declaration baselines..."
  (
    cd "$repository_root/sdk/typescript"
    bun install --frozen-lockfile
    bun run generate
    bun run build
    bun run check:dts
  )
}

while [ "$#" -gt 0 ]; do
  case $1 in
    --help|-h)
      usage
      exit 0
      ;;
    --write)
      [ -z "$mode" ] || fail "Specify only one of --write, --write-baseline, or --check."
      mode="write"
      shift
      ;;
    --write-baseline)
      [ -z "$mode" ] || fail "Specify only one of --write, --write-baseline, or --check."
      mode="write-baseline"
      shift
      ;;
    --check)
      [ -z "$mode" ] || fail "Specify only one of --write, --write-baseline, or --check."
      mode="check"
      shift
      ;;
    --only)
      [ "$#" -ge 2 ] || fail "--only requires a comma-separated scope list."
      only=$2
      parse_only "$only"
      shift 2
      ;;
    --changed)
      changed=1
      shift
      ;;
    *)
      fail "Unknown argument: $1"
      ;;
  esac
done

[ -n "$mode" ] || fail "Specify --write, --write-baseline, or --check. Use --help for usage."

if [ "$mode" = "write-baseline" ]; then
  if [ -n "$only" ] || [ "$changed" -eq 1 ]; then
    fail "--write-baseline does not accept --only or --changed."
  fi
  write_contract_baseline
  printf '%s\n' "Contract compatibility baseline updated. Review the diff before committing."
  exit 0
fi

if [ "$changed" -eq 1 ]; then
  if [ -n "$only" ]; then
    fail "Use either --only or --changed, not both."
  fi
  only=$(infer_scopes_from_paths)
  printf '%s\n' "Inferred scopes from changed paths: $only"
fi

ran=0
if scope_selected authoring; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_authoring
  else
    check_authoring
  fi
fi
if scope_selected schemas; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_schemas
  else
    check_schemas
  fi
fi
if scope_selected operation-catalog; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_operation_catalog
  else
    check_operation_catalog
  fi
fi
if scope_selected contracts; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_contracts
  else
    check_contracts
  fi
fi
if scope_selected admin-catalog; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_admin_catalog
  else
    check_admin_catalog
  fi
fi
if scope_selected api; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_api
  else
    check_api
  fi
fi
if scope_selected dts; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_dts
  else
    check_dts
  fi
fi
if scope_selected cli; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_cli
  else
    check_cli
  fi
fi
if scope_selected host-options-types; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_host_options_types
  else
    check_host_options_types
  fi
fi
if scope_selected execution-status; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_execution_status
  else
    check_execution_status
  fi
fi
if scope_selected protobuf; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_packaged_protobuf
  else
    check_packaged_protobuf
  fi
fi
if scope_selected package-assets; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_package_assets
  else
    check_package_assets
  fi
fi
if scope_selected decision-records; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_decision_records
  else
    check_decision_records
  fi
fi
if scope_selected references; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_references
  else
    check_references
  fi
fi
if scope_selected feature-guides; then
  ran=1
  if [ "$mode" = "write" ]; then
    write_feature_guides
  else
    check_feature_guides
  fi
fi
[ "$ran" -eq 1 ] || fail "No scopes selected."

if [ "$mode" = "write" ]; then
  printf '%s\n' "Generated outputs updated. Review the diff before committing."
else
  printf '%s\n' "Selected generated surfaces are up to date."
fi
