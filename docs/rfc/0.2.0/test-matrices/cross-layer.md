# Cross-layer verification

[Guide](../README.md) · [Individual work orders](../pull-requests/README.md)

Use the named test as a historical search key. Resolve it at the current SHA and record any
rename or replacement. Execute the additional scenario against each applicable SDK and transport.
A passed library test alone cannot close a service case.

| PR | Earlier test or search key | Additional assertion |
| --- | --- | --- |
| 12B | `rfc020_12b_internal_worker_archive_does_not_replace_the_session_consumer`; `rfc020_12b_session_archive_routes_all_operations_with_the_selected_scope`; `rfc020_12b_session_inventory_covers_archive_and_worker_operations`; `rfc020_12b_exposes_the_archive_on_the_session_and_its_scoped_view`; `rfc020_12b_exercises_all_archive_operations_through_the_sdk_client` | Reject an internal-only Worker route at equal inventory size; invoke all nine operations from public session facades and verify base and derived scope on each wire request. |
| 13A | `rfc020_13a_public_constructors_build_and_round_trip_sections`; `rfc020_13a_rejects_passwordless_redis_before_connecting`; TypeScript `rfc020_13a_projects_every_adapter_section_for_rust_constructor_wire_compatibility` | Compile a public Rust consumer, preserve the old PostgreSQL literal/default wire shape, project all nine sections unchanged through the TypeScript reader, and reject malformed or conflicting configuration before a connector starts. |
| 17B | application::domain_expressions::consts::tests::a_constant_name_over_the_length_limit_is_rejected | Compare numeric boundaries and illegal references in both runtimes |
| 17A | domain::error::code::tests::workflow_version_lifecycle_errors_are_terminal_conflicts | Stable paths for malformed graphs and contradictory aliases |
| 19B | domain::state::snapshot::durable::tests::a_pending_outbox_a_claim_or_a_subscription_blocks_compaction | No partial intent after interrupting either side of commit |
| 21A | domain::state::kv::durable::tests::a_mutation_on_an_entity_scope_requires_a_fencing_token | Both schedules of a race leave one effective transition |
| 15C | domain::state::human_task::durable::tests::an_equivalent_completion_is_idempotent_and_a_different_one_conflicts | Retry same ID, then change payload and expect conflict |
| 20C | replay_check::tests::replay_check_uses_migration_analysis_and_rejects_incomplete_history | History after snapshot compaction replays without external I/O |
| 21A | embedded_host::schedules::dispatch::tests::manual_trigger_applies_the_schedule_overlap_and_records_the_skip_reason | Test missed schedules, overlap, DST gap and repeated local time |
| 22K | domain::entity::tests::duplicate_handlers_and_invalid_schemas_are_rejected | Concurrent keys progress while same-key updates serialize |
| 25D | telemetry::catalog::tests::worker_credit_stall_metrics_use_only_the_queue_class_label | Lost lease and exhausted credits reject stale completion |
| 18A | host::internal::tests::health_over_grpc_and_connect_json_share_redacted_readiness | Cancel between open and first frame, reconnect with cursor |
| 25D | plugin_host::protocol::tests::describe_digest_matches_canonical_content_and_signed_manifest | Version mismatch and verified guest shutdown |
| 25D | code::code_contracts::activation::tests::code_completion_decodes_to_common_vm_commands | Recover worker after restart with pinned definition |
| 26A | client::tests::tests::unstructured_http_errors_redact_body_and_retain_status | Unknown code and synthetic secret never leak through cause |
| 29A | transport_impl::panic_containment::tests::panicking_grpc_handler_returns_internal_error_and_service_keeps_serving | Stop child process during readiness and release bound listener |
| 26B | domain::state::trace::tests::output_budget_prioritizes_node_policy_before_workflow_all | Stalled collector does not block bounded shutdown |
| 26B | ports::authorization::tests::tenant_operators_cannot_configure_quotas_or_offboard_organizations | Identical logical IDs remain isolated across organizations |
| 12B | domain::error::code::tests::unknown_wire_error_code_is_internal | Previous client negotiates separately from durable worker pin |

## Minimum matrix

| Path | Positive | Negative | Recovery |
| --- | --- | --- | --- |
| Rust and TS authoring | YAML and JSON round trip | invalid shape with path | reparse valid document after failure |
| Kernel | manual and automatic tape | unsupported operation or escaped binding | dispose and repeat from identical input |
| Stateless managed | same order output | durable feature request denied | close twice, fresh session has no assumed history |
| Stateful managed | persistent command and read | stale revision and wrong scope | replace Host and verify receipt and effect ledger |
| Remote | negotiated supported feature | missing grant, unsupported pin | bounded reconnect, query original command |
| Built-in provider | real destination assertion | missing feature or unhealthy dependency | resume without changing authority |
| Custom adapter | compile public consumer and observe operation | incomplete contract or ambiguous write | release SDK resources once and reconcile intent |
| Package | default quickstart from local archive | mismatched binary and missing peer | clean install on same verified target |

## Review record

Keep one row per language, target, mode, provider and case. Report the exact SHA and digest,
owner and compiling owners, changed paths, commands, package hashes, service versions, expected
and actual output, observed side effects, test counts, skipped reasons, teardown result and
rollback observation. Include a redacted failing observation before the fix and matching evidence
afterward. Verify the real side effect independently of the response. Preserve the primary error.

Classify a missing service, early return, empty filter or ignored test as pending. Mark unsupported
only when a contract excludes that path and the negative case ran. A changed artifact invalidates
prior results. Require all applicable rows before 29B. Follow the [standard gates](../../implementation-0.2.0.md#completion-criteria).

### RFC 13A evidence

The regression baseline is `e3c7b3ab3c0b22f08ae81ad8652a142ad45fce19`, the 12B squash on
`feat/release-0.2.0`. Before the implementation, the public Rust API accepted a Redis ACL username
without a password and returned successfully from `HostOptions::build`; the endpoint was
`redis://127.0.0.1:1`, so no Redis service was present and the test made no network connection.
The baseline named test passed, confirming the invalid configuration reached the builder.

The implementation test `sdk/rust/tests/host_options_constructors.rs` checks that this input now
fails at `hostConfig.coordination.password`, that a PostgreSQL enum literal keeps its exact old
serialization, and that constructors for each Host section build and round-trip through serde. It
also rejects invalid URLs, unsafe external plaintext, duplicate source names and bindings,
conflicting internal topics, missing quarantine and storage modules, and duplicate routes. It
accepts an S3 blobs-only selection without requiring the PostgreSQL artifacts module. A static
TypeScript test sends every adapter section through `HostOptionsProjection.hostConfig` and asserts
that the wire object is unchanged.

Commands run during implementation:

```sh
cargo test --locked -p flektor-sdk --features testing,postgres --test host_options_constructors rfc020_13a_baseline_passwordless_redis_reaches_host_validation -- --nocapture
cargo test --locked -p flektor-sdk --features testing,postgres --test host_options_constructors rfc020_13a -- --nocapture
cargo test --locked -p flektor-sdk --features testing,postgres,kafka,s3,vault,audit,identity-oidc,server --test host_options_constructors rfc020_13a -- --nocapture
(cd sdk/typescript/packages/sdk && FLEKTOR_CACHE_DIR=/tmp/flektor-sdk-host-test-cache bun run test)
(cd sdk/typescript && bun test packages/sdk/src/__tests__/runtime-api.test.ts -t 'rfc020_13a projects every adapter section for Rust constructor wire compatibility')
cargo check --locked -p flektor-sdk --features testing,postgres,kafka,s3,redis
```

The baseline regression was 1/1. After the change, the named Rust case passed 11/11 with
`testing,postgres`, and 11/11 with `testing,postgres,kafka,s3,vault,audit,identity-oidc,server`.
The current feature-conditioned code also passed `cargo check` with `testing,postgres,kafka,s3,redis`
(without `audit`), and the TypeScript adapter projection case passed 1/1.

`./scripts/check.sh contracts` passed on the final implementation tree after the runtime cache was
pointed at the repository test cache and the test process had permission to bind its loopback ports.
It completed in 1,221 seconds with Python 3.15.2 through `uv`, Bun 1.5.0, Node 24.23.0, and
Binaryen 133. TypeScript build, typecheck, and test batches reported 13/13, 24/24, and 26/26 tasks
successful; the SDK package test row reported 203 passed, 20 skipped, and 0 failed. The skipped SDK
rows require explicitly provisioned PostgreSQL, service profiles, HTTP ingress or migration
integration and remain separate from the 13A preflight cases. The suite also passed the packaged
kernel Wasm checks for 73 shared cases, two schema/profile gates, and an external-handler run. Run
SDK TypeScript tests with loopback access; a sandbox `listen EPERM` is an environment block and is
not a test result.

The consistency check in `acceptance.md` was executed with `uv run --python 3.15` and verified all
64 work orders. `cargo fmt --all` and the focused Rust checks passed after the final feature-gating
cleanup. The final report must include the exact implementing commit SHA, `tree_digest`, all
commands and test counts, the local Docker integration result, and the CI evidence for that SHA.

Additional repository gates on this worktree passed: `api` (59 s), `generated` (580 s),
`dependencies` (23 s, including one canonical-fingerprint test), `semver` (default and all-feature
profiles; 196/196 checks passed in both), `sdk-features` (33/33 feature combinations plus profile
parity and native runtime checks), and `docs` (2,261 links, 14 compiled snippets, and 5 SDK/plugin
doctests). Python-based checks ran with Python 3.15.2 through `uv`; Bun checks used Bun 1.5.0.

`./scripts/check.sh security-static` did not pass. Its action-pin, actionlint, and lockfile-registry
checks passed, but Gitleaks reported repository findings only in unchanged paths and could not scan
the branch commit range because this task branch has no upstream ref. Zizmor reported two existing
workflow findings. None of the finding paths overlap this RFC's changed paths. Keep this gate
pending owner review; do not record it as passed or add exceptions for unrelated findings here.

The MSRV gate verified the workspace and its independent owner packages with Rust 1.95.0, but its
workspace test stage could not close locally: 17 of 25 cluster harness tests failed while creating
their effect-destination fixture (`Operation not permitted`); 5 passed and 3 manually configured
capacity/soak cases were ignored. Treat that gate as blocked by the local test environment, not as a
pass. The full stable gate must also be recorded with its final current-tree result before this
work order is closed.

Final full-gate observation for this worktree: `./scripts/check.sh` completed 26 static, lint,
documentation, and build steps successfully, then failed at `workspace tests (1 threads)`. The
cluster harness reported 5 passed, 17 failed, and 3 ignored; each failure was during PostgreSQL
fixture startup. The local Docker daemon diagnostic from the focused retry was a read-only
containerd metadata database (`/var/lib/desktop-containerd/daemon/io.containerd.metadata.v1.bolt/meta.db`).
The 3 ignored tests are the manually configured durable capacity campaign, multi-hour cluster soak,
and open-load capacity matrix. The full gate therefore did not pass, and its cluster results need
fresh CI evidence on the submitted commit.
