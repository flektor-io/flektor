# Cross-layer verification

[Guide](../README.md) · [Individual work orders](../pull-requests/README.md)

Use the named test as a historical search key. Resolve it at the current SHA and record any
rename or replacement. Execute the additional scenario against each applicable SDK and transport.
A passed library test alone cannot close a service case.

| PR | Earlier test or search key | Additional assertion |
| --- | --- | --- |
| 12B | `rfc020_12b_internal_worker_archive_does_not_replace_the_session_consumer`; `rfc020_12b_session_archive_routes_all_operations_with_the_selected_scope`; `rfc020_12b_session_inventory_covers_archive_and_worker_operations`; `rfc020_12b_exposes_the_archive_on_the_session_and_its_scoped_view`; `rfc020_12b_exercises_all_archive_operations_through_the_sdk_client` | Reject an internal-only Worker route at equal inventory size; invoke all nine operations from public session facades and verify base and derived scope on each wire request. |
| 14A | `rfc020_14a` | Prove a follower is attached before leader departure; use fake timers for independent deadlines; verify one waiter can leave without aborting peers, last departure retires the generation, late ignored-abort results cannot register or remove a replacement, and close through a scoped view closes the shared session. |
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
