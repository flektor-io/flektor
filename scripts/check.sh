#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/.." && pwd)
internal="$script_dir/internal"
tests="$script_dir/tests"
cd "$repository_root"
. "$internal/timing.sh"

usage() {
  cat <<'EOF'
Usage:
  ./scripts/check.sh                 Stable Rust validation (default)
  ./scripts/check.sh <suite> [args]  Specialized suite
  ./scripts/check.sh --help

Suites:
  guards          Repository guards that need no compilation
  stable          Architecture, fmt, check, clippy, tests, docs, SDK, Wasm
  affected        Fast repository guards and check/clippy/test for selected packages
  auto [options]  Select, run and record the checks of the current branch
  disk [options]   Read-only target inventory and disk budget status
  evidence        Print the current source-tree evidence identity as JSON
  plan [options]  Explain the advisory validation plan for changed paths
  fast            Check one package library (default features; no tests)
  architecture    Dependency-boundary and hidden bridge inventory gate
  sdk-features [--skip-no-default]
                  flektor-sdk feature matrix (omit the no-default check when stable already ran it)
  published-sdk   Published Rust package profile lints, minimal versions, and clean consumers
  api             Public Rust API snapshots (cargo-public-api)
  semver          Published Rust API compatibility (explicit pre-publication skip)
  contracts       Generated contracts / TypeScript / optional --wasm
  changelog       Generated release changelog and commit baseline
  release-version Shared SDK version consistency and release tag validation
  proto-breaking  Protobuf compatibility against the protocol baseline in api/compatibility-baseline.json (buf)
  gates-selftest  Inject known API, protobuf, and contract breakages into temporary worktrees
  kernel-suite    Local PERF-17 kernel short suite behind its isolation gate (`isolation`, `run`; never in CI or `all`)
  perf-gates      Local allocation-count and growth-slope gate of the B39 sequential lane (PERF-14; never in CI or `all`)
  conformance     Node-Rust conformance matrix (forwards remaining args)
  evidence-manifest Validate the declared GA evidence matrix structure and referenced files
  plugins         Plugin protocol fixtures
  workers         Rust and TypeScript worker protocol test suites
  loom            Runtime synchronization models (Loom)
  coverage        llvm-cov reports with global and per-component gates (scripts/config/coverage-targets.json)
  flaky           Run cargo test --workspace three times and report inconsistent outcomes
  mutants         Run the accepted domain/state cargo-mutants pilot
  dependencies    cargo-deny + cargo-audit policy
  security-static Immutable action pins, workflow analysis, redacted secret scanning, optional Trivy images
  msrv            Rust 1.95.0 check + test
  generated       sync_generated --check (forwards remaining args)
  cli-docs        Generated flektorctl docs drift check
  docs            Complete documentation checks, including Rust snippets (links accept --paths)
  docs-prose      Partial feedback: language and Markdown links (links accept --paths)
  docs-snippets   Partial feedback: Rust documentation snippets and doctests
  env             Verify local development tools (forwards --for <suite>)
  regen           Regenerate and check generated scopes selected by the diff
  scripts         Unit/smoke tests for repository scripts
  tooling-inventory Check the complete scripts/internal entry-point inventory
  all             stable + sdk-features + generated + cli-docs + scripts

Day-to-day entry points:
  ./scripts/check.sh
  ./scripts/check.sh fast <package> [--features <list>] [--no-default-features]
  ./scripts/sync_generated.sh --help

Implementation helpers live under scripts/internal/; tests under scripts/tests/.
EOF
}

fast_usage_error() {
  printf '%s\n' "Usage: ./scripts/check.sh fast <package> [--features <list>] [--no-default-features]" >&2
  printf '%s\n' "The fast check accepts only package feature options; use cargo check directly for other targets or options." >&2
  exit 2
}

run_fast_package_check() {
  [ "$#" -ge 1 ] || fast_usage_error
  package=$1
  case $package in
    ''|-*) fast_usage_error ;;
  esac
  shift

  no_default_features=0
  features_set=0
  features=
  while [ "$#" -gt 0 ]; do
    case $1 in
      --no-default-features)
        [ "$no_default_features" -eq 0 ] || fast_usage_error
        no_default_features=1
        shift
        ;;
      --features)
        [ "$features_set" -eq 0 ] && [ "$#" -ge 2 ] || fast_usage_error
        features=$2
        case $features in
          ''|-*) fast_usage_error ;;
        esac
        features_set=1
        shift 2
        ;;
      *)
        fast_usage_error
        ;;
    esac
  done

  target_flag=--lib
  if [ "$package" = flektor-app-benchmarks ]; then
    target_flag=--bins
  fi

  if [ "$no_default_features" -eq 1 ]; then
    if [ "$features_set" -eq 1 ]; then
      run_step "cargo check $package (no default features: $features)" \
        cargo check -p "$package" "$target_flag" --locked --no-default-features --features "$features"
    else
      run_step "cargo check $package (no default features)" \
        cargo check -p "$package" "$target_flag" --locked --no-default-features
    fi
  elif [ "$features_set" -eq 1 ]; then
    run_step "cargo check $package (features: $features)" \
      cargo check -p "$package" "$target_flag" --locked --features "$features"
  else
    run_step "cargo check $package" cargo check -p "$package" "$target_flag" --locked
  fi
}

run_workspace_tests() {
  test_threads=${FLEKTOR_TEST_THREADS:-1}
  if [ "${FLEKTOR_HOST_API_TEST_THREADS+x}" ]; then
    host_api_test_threads=$FLEKTOR_HOST_API_TEST_THREADS
  elif [ "${FLEKTOR_TEST_THREADS+x}" ]; then
    host_api_test_threads=$test_threads
  else
    host_api_test_threads=4
  fi

  case $test_threads in
    ''|0|*[!0-9]*)
      printf '%s\n' "FLEKTOR_TEST_THREADS must be a positive integer." >&2
      return 2
      ;;
  esac
  case $host_api_test_threads in
    ''|0|*[!0-9]*)
      printf '%s\n' "FLEKTOR_HOST_API_TEST_THREADS must be a positive integer." >&2
      return 2
      ;;
  esac

  case "$(rustc -vV | sed -n 's/^host: //p')" in
    *-apple-darwin)
      # Keep debug symbols and assertions while shrinking unwind data below ld64's DWARF-offset limit.
      # The compact-unwind entry has only 24 bits for a DWARF FDE offset.
      run_step "workspace tests ($test_threads threads)" \
        env CARGO_PROFILE_TEST_OPT_LEVEL=1 cargo test "$@" \
          --exclude flektor-contracts --exclude flektor-app-benchmarks --exclude rdkafka -- --test-threads="$test_threads"
      run_step "Host API tests ($host_api_test_threads threads)" \
        env CARGO_PROFILE_TEST_OPT_LEVEL=1 cargo test -p flektor-contracts \
          --all-targets --all-features --locked -- --test-threads="$host_api_test_threads"
      ;;
    *)
      run_step "workspace tests ($test_threads threads)" \
        cargo test "$@" --exclude flektor-contracts --exclude flektor-app-benchmarks --exclude rdkafka -- --test-threads="$test_threads"
      run_step "Host API tests ($host_api_test_threads threads)" \
        cargo test -p flektor-contracts --all-targets --all-features --locked \
          -- --test-threads="$host_api_test_threads"
      ;;
  esac
}

run_docs() {
  run_docs_prose "$@"
  run_docs_snippets
}

run_docs_prose() {
  run_step "permanent documentation language" python3 "$internal/check_doc_language.py"
  run_step "documentation links" python3 "$internal/check_doc_links.py" "$@"
}

run_docs_snippets() {
  run_step "Rust documentation snippets" python3 "$internal/verify_rust_doc_snippets.py"
}

run_stable() {
  run_step "disk guard" python3 "$internal/disk_inventory.py" --guard
  stable_part=${FLEKTOR_STABLE_PART:-all}
  case $stable_part in
    all|static|tests|package) ;;
    *)
      printf '%s\n' "FLEKTOR_STABLE_PART must be all, static, tests, or package." >&2
      return 2
      ;;
  esac
  if [ "$stable_part" = all ] || [ "$stable_part" = static ]; then
    run_stable_static
  fi
  if [ "$stable_part" = all ] || [ "$stable_part" = package ]; then
    run_step "published Rust package owners" python3 "$internal/check_published_packages.py"
  fi
  if [ "$stable_part" = all ] || [ "$stable_part" = tests ]; then
    run_workspace_tests --workspace --all-targets --all-features --locked
  fi
}

# The benchmark allocator features are mutually exclusive, so --all-features cannot compile this package.
run_benchmark_checks() {
  run_step "benchmark targets (compatible features)" \
    cargo check -p flektor-app-benchmarks --all-targets --locked --features decision-workflow,memory-diagnostics,conformance,runtime,messaging,sql,cache-benchmark,campaign-metrics
  run_step "benchmark Clippy absolute-path lint" \
    cargo clippy -p flektor-app-benchmarks --all-targets --locked --no-deps \
      --no-default-features \
      --features components,secret-env,secret-file,graph,graph-code,runtime,conformance,sql,postgres-state,cache-benchmark,decimal,decision-workflow,expressions,stage-metrics,campaign-metrics,memory-diagnostics,messaging \
      -- -D clippy::absolute_paths
}

run_stable_static() {
  run_step "architecture boundaries" python3 "$internal/check_architecture.py"
  run_step "embedded Control authorization inventory" python3 "$internal/check_control_authorization.py"
  run_step "observability emission contract" python3 "$internal/check_observability.py"
  run_step "classified configuration inventory" python3 "$internal/check_configuration_inventory.py"
  run_step "Host port profile inventory" python3 "$internal/check_port_profile_inventory.py" --check
  run_step "configuration inventory unit tests" \
    env PYTHONPATH="$internal:$tests${PYTHONPATH:+:$PYTHONPATH}" \
    python3 -m unittest test_check_configuration_inventory
  run_step "hidden bridge inventory" python3 "$internal/hidden_bridges.py" --check
  run_step "declared layer dependencies" python3 "$internal/check_layers.py"
  run_step "target crate naming map" python3 "$internal/check_crate_names.py"
  run_step "contract ownership" python3 "$internal/check_contract_ownership.py"
  run_step "first-party license manifests" python3 "$internal/check_license_manifests.py"
  run_step "unused Cargo dependencies" cargo machete --skip-target-dir --skip connectors/messaging/provider/vendor
  run_step "Rust formatting" cargo fmt --all -- --check
  run_step "workspace check (all targets and features)" \
    cargo check --workspace --exclude flektor-app-benchmarks --exclude rdkafka \
      --all-targets --all-features --locked
  run_step "fuzz module is unavailable to normal consumers" \
    python3 "$internal/check_fuzz_module_visibility.py"
  run_step "workspace Clippy (all targets and features)" \
    cargo clippy --workspace --exclude flektor-app-benchmarks --exclude rdkafka \
      --all-targets --all-features --locked --no-deps -- -D warnings
  run_benchmark_checks
  run_step "workspace rustdoc" env 'RUSTDOCFLAGS=-D warnings' cargo doc --workspace \
    --exclude flektor-app-benchmarks --exclude rdkafka --all-features --no-deps --locked
  run_docs
  run_step "SDK without default features" cargo check -p flektor-sdk --no-default-features --locked
  run_step "SDK Wasm bindings (release-size)" \
    cargo check -p flektor-sdk --no-default-features --features kernel-bindings \
      --target wasm32-unknown-unknown --profile release-size --locked
}

run_script_tests() {
  (
    cd "$tests"
    # Fixtures run this script again; without an empty value they would reset this run's timings.
    run_step "repository script unit tests" \
      env FLEKTOR_TIMINGS_FILE= PYTHONPATH="$internal${PYTHONPATH:+:$PYTHONPATH}" python3 -m unittest \
      test_check_architecture \
      test_ci_affected \
      test_ci_changed_sdks \
      test_ci_contention \
      test_control_cadence \
      test_plan_change \
      test_component_loops \
      test_change_classes \
      test_check_suites \
      test_hidden_bridges \
      test_check_layers \
      test_check_published_packages \
      test_rust_toolchain \
      test_check_license_manifests \
      test_third_party_licenses \
      test_release_license_workflow \
      test_artifact_size_workflows \
      test_artifact_sizes \
      test_wasm_size_report \
      test_check_coverage_threshold \
      test_check_postgres_service_evidence \
      test_check_configuration_inventory \
      test_check_control_authorization \
      test_check_source_concentration \
      test_maintainability_report \
      test_port_profile_inventory \
      test_flaky_report \
      test_mutants_report \
      test_timing \
      test_measure_dev_loop \
      test_disk_inventory \
      test_scratch_registry \
      test_evidence_id \
      test_contract_ownership \
      test_facade_corpus \
      test_list_diagnostic_codes \
      test_remote_sdk_readmes \
      test_authoring_parity \
      test_plugin_protocol \
      test_seed_corpus \
      test_generate_sboms \
      test_console_supply_chain \
      test_fuzz_module_visibility \
      test_audit_ecosystems \
      test_dependency_exceptions \
      test_lockfile_registry \
      test_security_static \
      test_check_connector_growth \
      test_first_party_catalog \
      test_connector_status \
      test_host_options_schema \
      test_render_status \
      test_ga_evidence \
      test_package_native_hosts \
      test_package_cli \
      test_sign_release_artifacts \
      test_publish_plugin_packages \
      test_plugin_independent_release \
      test_first_release_scope \
      test_contract_bundle \
      test_workflow_openapi \
      test_capacity_duration \
      test_gates_selftest \
      test_clippy_replacements \
      test_tooling_inventory \
      test_platform_workflows \
      test_workflow_trust \
      test_doc_links \
      test_check_doc_language \
      test_rust_doc_snippets \
      test_verify_quickstarts \
      test_typescript_build_order \
      test_typescript_consumer \
      test_guides \
      test_repository_setup \
      test_check_error_messages \
      test_error_catalog_text \
      test_session_inventory \
      test_sync_session_rust_surface \
      test_sync_session_typescript_surface \
      test_rustls_crypto_provider \
      test_observability \
      test_check_codeowners \
      test_check_dco \
      test_contribute \
      test_contribution_policy \
      test_auto_check \
      test_governance_docs \
      test_admin_catalog_generation \
      test_certify_plugin_release_key \
      test_compatibility_baseline \
      test_compose_pages_site \
      test_renew_plugin_index \
      test_conformance \
      test_connector_promotion \
      test_run_connector_promotion \
      test_contract_workflow_paths \
      test_data_handling_doc \
      test_dependabot_config \
      test_docs_lanes \
      test_expression_catalog_generation \
      test_fetch_plugin_registry \
      test_fuzz_workflow \
      test_generate_cli_docs \
      test_generated_scopes \
      test_glibc_floor \
      test_heavy_dependency_measurement \
      test_host_options_type_generation \
      test_operation_authoring_schema \
      test_owner_feature_graph \
      test_perf12_cpu_guard \
      test_proto_breaking_paths \
      test_publish_crate_artifact \
      test_quarterly_dependency_review \
      test_reference_docs \
      test_release_candidate_digests \
      test_release_docker_scripts \
      test_release_prepare \
      test_release_state \
      test_server_helm_chart \
      test_schema_compatibility \
      test_sdk_playground \
      test_sdk_product_profiles \
      test_sustained_load \
      test_tool_inventory \
      test_changelog \
      test_release_version \
      test_release_notes \
      test_release_workflow \
      test_commit_lint
  )
  run_step "error-message interpolation policy" python3 "$internal/check_error_messages.py"
  run_step "connector growth policy gate" python3 "$internal/check_connector_growth.py"
  run_step "CODEOWNERS layer and path coverage" python3 "$internal/check_codeowners.py"
  run_step "release security contact policy" python3 "$internal/check_release_placeholders.py"
  run_step "commit lint baseline" python3 "$internal/check_commit_messages.py" --check-baseline
  run_step "versioning policy links" python3 "$internal/check_policy_links.py"
  # The changelog candidate is a release obligation: it is stale after any merge to main.
  if [ "${FLEKTOR_SKIP_RELEASE_CHECKS:-0}" != 1 ]; then
    run_step "generated changelog" python3 "$internal/changelog.py" --check
  fi
  run_step "first-party license manifests" python3 "$internal/check_license_manifests.py"
  run_step "generated sync script test" "$tests/test_sync_generated.sh"
  run_step "fast check script test" "$tests/test_check_fast.sh"
  run_step "SDK feature script test" sh "$tests/test_check_sdk_features.sh"
}

run_affected_package_checks() {
  [ "$#" -ge 1 ] || {
    printf '%s\n' "Usage: ./scripts/check.sh affected [--docs] <package>..." >&2
    exit 2
  }
  include_docs=0
  if [ "$1" = "--docs" ]; then
    include_docs=1
    shift
  fi
  [ "$#" -ge 1 ] || {
    printf '%s\n' "The affected suite requires at least one Cargo package." >&2
    exit 2
  }

  affected_part=${FLEKTOR_STABLE_PART:-all}
  case $affected_part in
    all|static|tests) ;;
    *)
      printf '%s\n' "FLEKTOR_STABLE_PART must be all, static, or tests for the affected suite." >&2
      exit 2
      ;;
  esac

  run_step "disk guard" python3 "$internal/disk_inventory.py" --guard
  # The fuzz visibility and documentation snippet checks run Cargo offline.
  run_step "locked Cargo dependencies" cargo fetch --locked

  package_args=
  all_features_args=
  check_benchmarks=0
  check_embedded_sdk=0
  for package in "$@"; do
    case $package in
      ''|*[!a-zA-Z0-9_-]*)
        printf '%s\n' "Invalid Cargo package name: $package" >&2
        exit 2
        ;;
    esac
    case $package in
      flektor-connector-*|flektor-plugin-sdk) check_embedded_sdk=1 ;;
    esac
    package_args="$package_args -p $package"
    if [ "$package" = flektor-app-benchmarks ]; then
      check_benchmarks=1
    else
      all_features_args="$all_features_args -p $package"
    fi
  done
  set -f

  if [ "$affected_part" != tests ]; then
    run_affected_static_checks
  fi
  if [ "$affected_part" != static ]; then
    run_affected_tests
  fi

  if [ "$include_docs" -eq 1 ] && [ "$affected_part" != tests ]; then
    run_docs
  fi
}

run_repository_guards() {
  run_step "architecture boundaries" python3 "$internal/check_architecture.py"
  run_step "embedded Control authorization inventory" python3 "$internal/check_control_authorization.py"
  run_step "observability emission contract" python3 "$internal/check_observability.py"
  run_step "classified configuration inventory" python3 "$internal/check_configuration_inventory.py"
  run_step "Host port profile inventory" python3 "$internal/check_port_profile_inventory.py" --check
  run_step "configuration inventory unit tests" \
    env PYTHONPATH="$internal:$tests${PYTHONPATH:+:$PYTHONPATH}" \
    python3 -m unittest test_check_configuration_inventory
  run_step "hidden bridge inventory" python3 "$internal/hidden_bridges.py" --check
  run_step "declared layer dependencies" python3 "$internal/check_layers.py"
  run_step "target crate naming map" python3 "$internal/check_crate_names.py"
  run_step "contract ownership" python3 "$internal/check_contract_ownership.py"
  run_step "published Rust package owners" python3 "$internal/check_published_packages.py"
  run_step "first-party license manifests" python3 "$internal/check_license_manifests.py"
  run_step "fuzz module is unavailable to normal consumers" python3 "$internal/check_fuzz_module_visibility.py"
}

run_affected_static_checks() {
  run_repository_guards
  run_step "CI Cargo graph selector tests" \
    env PYTHONPATH="$internal:$tests${PYTHONPATH:+:$PYTHONPATH}" \
    python3 -m unittest test_ci_affected test_ci_changed_sdks
  run_step "Rust formatting" cargo fmt --all -- --check

  run_step "affected Cargo check (product features)" \
    cargo check $package_args --all-targets --locked
  if [ -n "$all_features_args" ]; then
    run_step "affected Cargo check (all features)" \
      cargo check $all_features_args --all-targets --all-features --locked
  fi
  run_step "affected Cargo Clippy (product features)" \
    cargo clippy $package_args --all-targets --locked -- -D warnings
  if [ -n "$all_features_args" ]; then
    run_step "affected Cargo Clippy (all features)" \
      cargo clippy $all_features_args --all-targets --all-features --locked -- -D warnings
  fi
  if [ "$check_benchmarks" -eq 1 ]; then
    run_benchmark_checks
  fi
  if [ "$check_embedded_sdk" -eq 1 ]; then
    run_step "affected SDK reexport API" \
      sh "$internal/check_api.sh" --package flektor-sdk
  fi
}

# Tests run once, as in the stable suite: with all features, or with the product features for the
# benchmark package, whose features cannot be combined.
run_affected_tests() {
  # Like the stable suite, run tests serially: parallel service containers miss their deadlines.
  test_threads=${FLEKTOR_TEST_THREADS:-1}
  if [ "$check_benchmarks" -eq 1 ]; then
    run_step "affected Cargo tests (benchmarks)" \
      cargo test -p flektor-app-benchmarks --all-targets --locked -- --test-threads="$test_threads"
  fi
  if [ -n "$all_features_args" ]; then
    run_step "affected Cargo tests (all features)" \
      cargo test $all_features_args --all-targets --all-features --locked -- --test-threads="$test_threads"
  fi
}

run_all() {
  run_stable
  run_step "SDK feature matrix" "$internal/check_sdk_features.sh" --skip-no-default
  run_step "generated files" "$script_dir/sync_generated.sh" --check
  run_step "package local native Host" python3 "$repository_root/scripts/release/package_native_hosts.py"
  run_step "CLI documentation drift" python3 "$internal/generate_cli_docs.py" --check
  run_script_tests
}

suite=${1:-stable}
# Some steps change directory, so a relative output path has to be resolved first.
case ${FLEKTOR_TIMINGS_FILE-target/timings.json} in
  "" | /* | [A-Za-z]:*) ;;
  *) FLEKTOR_TIMINGS_FILE=$PWD/${FLEKTOR_TIMINGS_FILE-target/timings.json} ;;
esac
reset_timings
finish_timings() {
  result=$?
  trap - EXIT
  timing_target=$(timings_file)
  if [ -n "$timing_target" ] && [ -f "$timing_target" ]; then
    python3 "$internal/timing_summary.py" --timings "$timing_target" || true
    if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
      python3 "$internal/timing_summary.py" --timings "$timing_target" >>"$GITHUB_STEP_SUMMARY" || true
    fi
  fi
  exit "$result"
}
trap finish_timings EXIT
case $suite in
  -h|--help|help)
    usage
    exit 0
    ;;
  stable|"")
    run_stable
    ;;
  auto)
    shift
    # Each selected suite records its own timings, so this wrapper records none.
    trap - EXIT
    exec python3 "$internal/auto_check.py" "$@"
    ;;
  fast)
    shift
    run_fast_package_check "$@"
    ;;
  guards)
    run_repository_guards
    ;;
  affected)
    shift
    run_affected_package_checks "$@"
    ;;
  architecture)
    run_step "architecture boundaries" python3 "$internal/check_architecture.py"
    run_step "hidden bridge inventory" python3 "$internal/hidden_bridges.py" --check
    run_step "declared layer dependencies" python3 "$internal/check_layers.py"
    run_step "target crate naming map" python3 "$internal/check_crate_names.py"
    ;;
  sdk-features|sdk_features|features)
    shift
    run_step "SDK feature matrix" "$internal/check_sdk_features.sh" "$@"
    ;;
  published-sdk|published_sdk)
    [ "$#" -eq 1 ] || { printf '%s\n' "Usage: ./scripts/check.sh published-sdk" >&2; exit 2; }
    run_step "published SDK manifests and clean consumers" "$internal/check_published_sdk.sh"
    ;;
  api)
    run_step "public API snapshots" "$internal/check_api.sh"
    ;;
  semver)
    run_step "SemVer compatibility" "$internal/check_semver.sh"
    ;;
  contracts)
    shift
    run_step "contract validation" "$internal/check_contracts.sh" "$@"
    ;;
  proto-breaking|proto_breaking)
    run_step "Protobuf compatibility" "$internal/check_proto_breaking.sh"
    ;;
  gates-selftest|gates_selftest)
    run_step "compatibility gate self-test" python3 "$internal/gates_selftest.py"
    ;;
  kernel-suite|kernel_suite)
    shift
    run_step "kernel short suite" python3 "$repository_root/apps/benchmarks/scripts/check_kernel_suite.py" "${@:-run}"
    ;;
  perf-gates|perf_gates)
    shift
    run_step "allocation count and slope gate" python3 "$repository_root/apps/benchmarks/scripts/check_allocation_gate.py" check "$@"
    ;;
  changelog)
    shift
    run_step "commit lint baseline" python3 "$internal/check_commit_messages.py" --check-baseline
    run_step "versioning policy links" python3 "$internal/check_policy_links.py"
    if [ "$#" -eq 0 ]; then
      run_step "generated changelog" python3 "$internal/changelog.py" --check
    else
      run_step "changelog operation" python3 "$internal/changelog.py" "$@"
    fi
    ;;
  release-version)
    shift
    run_step "release version consistency" python3 "$internal/release_version.py" --check "$@"
    ;;
  conformance)
    shift
    run_step "Graph and Code diagnostic corpus" python3 "$internal/list_diagnostic_codes.py" --check
    run_step "shared facade corpus shape" python3 "$internal/check_facade_corpus.py"
    run_step "Node-Rust conformance" python3 "$internal/conformance.py" "$@"
    ;;
  evidence-manifest)
    run_step "evidence manifest structure" python3 "$internal/check_ga_evidence.py"
    ;;
  disk)
    shift
    run_step "disk inventory" python3 "$internal/disk_inventory.py" "$@"
    ;;
  evidence)
    run_step "source evidence identity" python3 "$internal/evidence_id.py"
    ;;
  plan)
    shift
    run_step "advisory change plan" python3 "$internal/plan_change.py" "$@"
    ;;
  plugins)
    run_step "plugin protocol tests" python3 -m unittest discover -s "$tests" -p "test_plugin_protocol.py"
    ;;
  workers)
    run_step "Rust worker-stream contract tests" \
      cargo test -p flektor-contracts --lib --features testing \
        ports::worker_stream::tests:: --locked
    run_step "Rust worker transport tests" \
      cargo test -p flektor-host --features protocol worker_activation_ --locked
    run_step "TypeScript Graph and Code worker protocol tests" \
      sh -c 'cd "$1" && bun test --preload ../../scripts/test-engine-preload.ts src/__tests__/protocol-worker.test.ts src/__tests__/code-worker.test.ts' \
      sh "$repository_root/sdk/typescript/packages/client"
    ;;
  loom)
    loom_rustflags="${RUSTFLAGS:+$RUSTFLAGS }--cfg loom"
    run_step "runtime Loom models" env LOOM_MAX_PREEMPTIONS=3 RUSTFLAGS="$loom_rustflags" \
      cargo test -p flektor-app-benchmarks-runtime-loom-tests --lib loom_ --release --locked
    ;;
  coverage)
    run_step "workspace coverage" "$internal/check_coverage.sh"
    ;;
  flaky)
    run_step "three-run workspace flakiness detection" "$internal/run_flaky_detection.sh"
    ;;
  mutants)
    run_step "domain and planner mutation pilots" "$internal/run_mutants.sh"
    ;;
  dependencies|deps|security)
    run_step "dependency policy" "$internal/check_dependencies.sh"
    run_step "canonical fingerprints with consumer serde_json features" \
      cargo test --locked -p flektor-contracts \
        --features serde_json/preserve_order,serde_json/arbitrary_precision \
        --lib fingerprint_canonicalizes_objects_and_rejects_unsafe_integers
    ;;
  security-static)
    shift
    run_step "static repository security checks" python3 "$internal/security_static.py" "$@"
    ;;
  msrv)
    run_step "MSRV validation" "$internal/check_msrv.sh"
    ;;
  generated|sync)
    shift
    if [ "$#" -eq 0 ]; then
      run_step "generated file drift" "$script_dir/sync_generated.sh" --check
    else
      run_step "generated file sync" "$script_dir/sync_generated.sh" "$@"
    fi
    ;;
  cli-docs|cli_docs|cli)
    run_step "CLI documentation drift" python3 "$internal/generate_cli_docs.py" --check
    ;;
  docs)
    shift
    run_docs "$@"
    ;;
  docs-prose)
    shift
    printf '%s\n' 'Partial documentation feedback: Rust snippets are not checked.'
    run_docs_prose "$@"
    ;;
  docs-snippets)
    shift
    if [ "$#" -ne 0 ]; then
      printf '%s\n' 'Usage: ./scripts/check.sh docs-snippets' >&2
      exit 2
    fi
    printf '%s\n' 'Partial documentation feedback: language and links are not checked.'
    run_docs_snippets
    ;;
  env)
    shift
    if ! command -v python3 >/dev/null 2>&1; then
      printf '%s\n' "Python 3.11 or newer is required; install it to run the environment checker." >&2
      exit 1
    fi
    run_step "development environment" python3 "$internal/check_env.py" "$@"
    ;;
  regen)
    shift
    run_step "regenerate affected generated scopes" python3 "$internal/regen_affected.py" "$@"
    ;;
  scripts)
    run_script_tests
    run_step "first release scope and deferred guide claims" \
      python3 "$internal/check_first_release_scope.py"
    run_step "release version consistency" python3 "$internal/release_version.py" --check
    run_step "source concentration ratchet" python3 "$internal/check_source_concentration.py"
    run_step "classified configuration inventory" python3 "$internal/check_configuration_inventory.py"
    run_step "Host port profile inventory" python3 "$internal/check_port_profile_inventory.py" --check
    ;;
  tooling-inventory)
    run_step "tooling entry-point inventory" python3 "$internal/tooling_inventory.py" --check
    ;;
  all)
    run_all
    ;;
  *)
    printf '%s\n' "Unknown suite: $suite" >&2
    printf '%s\n' "Run ./scripts/check.sh --help for available suites." >&2
    exit 2
    ;;
esac
