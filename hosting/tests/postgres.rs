//! PostgreSQL integration tests for the Host-owned storage implementation.

#[path = "postgres/batch_preview.rs"]
mod batch_preview;
#[path = "postgres/batch_recovery.rs"]
mod batch_recovery;
#[path = "postgres/external_execution_journal.rs"]
mod external_execution_journal;
#[path = "postgres/migration_apply.rs"]
mod migration_apply;
#[path = "postgres/postgres_archive.rs"]
mod postgres_archive;
#[path = "postgres/postgres_backlog_alerts.rs"]
mod postgres_backlog_alerts;
#[path = "postgres/postgres_blob_refs.rs"]
mod postgres_blob_refs;
#[cfg(feature = "audit")]
#[path = "postgres/postgres_business_audit.rs"]
mod postgres_business_audit;
#[path = "postgres/postgres_command_receipts.rs"]
mod postgres_command_receipts;
#[path = "postgres/postgres_commit_round_trips.rs"]
mod postgres_commit_round_trips;
#[path = "postgres/postgres_conformance.rs"]
mod postgres_conformance;
#[path = "postgres/postgres_dead_connections.rs"]
mod postgres_dead_connections;
#[path = "postgres/postgres_definition_transfer.rs"]
mod postgres_definition_transfer;
#[path = "postgres/postgres_delivery_view.rs"]
mod postgres_delivery_view;
#[path = "postgres/postgres_delta_chain.rs"]
mod postgres_delta_chain;
#[path = "postgres/postgres_entities.rs"]
mod postgres_entities;
#[path = "postgres/postgres_failures.rs"]
mod postgres_failures;
#[path = "postgres/postgres_flow_control_releases.rs"]
mod postgres_flow_control_releases;
#[path = "postgres/postgres_human_tasks.rs"]
mod postgres_human_tasks;
#[path = "postgres/postgres_ingress.rs"]
mod postgres_ingress;
#[path = "postgres/postgres_job_outbox.rs"]
mod postgres_job_outbox;
#[path = "postgres/postgres_journal_patches.rs"]
mod postgres_journal_patches;
#[path = "postgres/postgres_json_documents.rs"]
mod postgres_json_documents;
#[path = "postgres/postgres_locks.rs"]
mod postgres_locks;
#[path = "postgres/postgres_measurements.rs"]
mod postgres_measurements;
#[path = "postgres/postgres_membership_clock.rs"]
mod postgres_membership_clock;
#[path = "postgres/postgres_messages.rs"]
mod postgres_messages;
#[path = "postgres/postgres_modules.rs"]
mod postgres_modules;
#[path = "postgres/postgres_outbox_batches.rs"]
mod postgres_outbox_batches;
#[path = "postgres/postgres_processed_row_sweep.rs"]
mod postgres_processed_row_sweep;
#[path = "postgres/postgres_promises.rs"]
mod postgres_promises;
#[path = "postgres/postgres_quarantine.rs"]
mod postgres_quarantine;
#[path = "postgres/postgres_replay_events.rs"]
mod postgres_replay_events;
#[path = "postgres/postgres_schedule_control.rs"]
mod postgres_schedule_control;
#[path = "postgres/postgres_schedule_dispatch.rs"]
mod postgres_schedule_dispatch;
#[path = "postgres/postgres_scheduling.rs"]
mod postgres_scheduling;
#[path = "postgres/postgres_state_conformance.rs"]
mod postgres_state_conformance;
#[path = "postgres/postgres_terminal_statuses.rs"]
mod postgres_terminal_statuses;
#[path = "postgres/postgres_terminal_wakeups.rs"]
mod postgres_terminal_wakeups;
#[path = "postgres/postgres_visibility.rs"]
mod postgres_visibility;
#[path = "postgres/postgres_vqueue.rs"]
mod postgres_vqueue;
#[path = "postgres/postgres_workflow_versions.rs"]
mod postgres_workflow_versions;
#[path = "postgres/service_lane.rs"]
mod service_lane;
#[path = "postgres/visibility_query.rs"]
mod visibility_query;
