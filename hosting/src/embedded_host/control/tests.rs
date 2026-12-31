use super::*;

#[cfg(test)]
mod timeline_cursor_tests {
    use super::{ControlScope, CoreExecutionRef, decode_timeline_cursor, encode_timeline_cursor};

    #[test]
    fn timeline_cursor_round_trips_and_is_bound_to_scope_execution_and_filters() {
        let scope = ControlScope {
            organization: "test-org".into(),
            namespace: "orders".into(),
            environment: "production".into(),
        };
        let execution = CoreExecutionRef::new("execution-1", "run-0").expect("execution");
        let node_ids = vec!["charge".to_owned()];
        let event_kinds = vec!["node_completed".to_owned()];
        let token = encode_timeline_cursor(41, &scope, &execution, &node_ids, &event_kinds)
            .expect("cursor");

        assert_eq!(
            decode_timeline_cursor(&token, &scope, &execution, &node_ids, &event_kinds)
                .expect("decode cursor"),
            Some(41)
        );
        assert!(decode_timeline_cursor(&token, &scope, &execution, &[], &event_kinds).is_err());
    }

    #[test]
    fn timeline_cursor_rejects_malformed_tokens_without_echoing_them() {
        let scope = ControlScope {
            organization: "test-org".into(),
            namespace: "orders".into(),
            environment: "production".into(),
        };
        let execution = CoreExecutionRef::new("execution-1", "run-0").expect("execution");

        let error = decode_timeline_cursor("not-hex", &scope, &execution, &[], &[])
            .expect_err("malformed cursor");

        assert_eq!(error.message, "timeline cursor is invalid for this request");
    }
}

#[cfg(test)]
mod timeline_service_tests {
    use crate::contracts::ports::ExecutionEvent;
    use crate::core_runtime::local::volatile::VolatileExecutionStore;
    use crate::domain::context::ExecutionRef;
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, TimelineEntry,
    };
    use crate::domain::workflow::EventKind;
    use crate::engine_core::host::{FlektorRuntime, HostBuilder, PersistenceBundle};
    use crate::protocol_impl::control::{ControlHost, ControlRequestContext};
    use crate::protocol_impl::embedded_host::EmbeddedControlHost;
    use crate::protocol_impl::flektor_control_v1 as pb;
    use chrono::Utc;
    use std::sync::Arc;

    fn view(execution: &ExecutionRef) -> ExecutionView {
        let snapshot = serde_json::to_value(FeatureDecisionSnapshot::empty())
            .expect("feature decision snapshot");
        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "execution": {
                "executionId": execution.execution_id,
                "runId": execution.run_id
            },
            "definition": {
                "api_version": "1.0.0",
                "workflow": {
                    "id": "timeline-test",
                    "entry": ["selected"],
                    "event_schema": {"type": "object"}
                },
                "nodes": []
            },
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": snapshot,
            "metadata": {
                "namespace": "orders",
                "environment": "production",
                "scope": {
                    "organizationId": "test-org",
                    "projectId": "orders",
                    "environment": "production"
                },
                "now": "2026-11-13T00:00:00Z",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": snapshot
            },
            "state": {},
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {}
        }))
        .expect("execution view")
    }

    fn event(execution: &ExecutionRef, sequence: u64, base: &ExecutionView) -> ExecutionEvent {
        let mut after = base.clone();
        after.timeline = Arc::new(
            vec![TimelineEntry {
                kind: EventKind::NodeStarted,
                node_id: if sequence.is_multiple_of(2) {
                    "selected".into()
                } else {
                    "ignored".into()
                },
                ..TimelineEntry::default()
            }]
            .into(),
        );
        ExecutionEvent {
            event_schema_version: 1,
            sequence,
            transition_id: format!("timeline-{sequence}"),
            execution: execution.clone(),
            generation: 0,
            revision: i64::try_from(sequence + 1).expect("revision fits"),
            kind: "node_started".into(),
            at: Utc::now(),
            before: None,
            after: Arc::new(after),
            cause: None,
            error: None,
            migration: None,
        }
    }

    #[tokio::test]
    async fn timeline_pages_apply_filters_and_advance_without_duplicates() {
        let execution = ExecutionRef::new("timeline-execution", "run-0").expect("execution");
        let store = VolatileExecutionStore::new(None);
        let view = view(&execution);
        store.restore_view(view.clone()).expect("restore view");
        store
            .restore_events_for_testing(
                execution.clone(),
                (0..10)
                    .map(|sequence| event(&execution, sequence, &view))
                    .collect(),
            )
            .expect("restore events");
        let runtime = FlektorRuntime::from_host(
            HostBuilder::in_memory()
                .persistence(PersistenceBundle::new(store))
                .build()
                .expect("Host"),
        )
        .expect("runtime");
        let token = "t".repeat(64);
        let host = EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host");
        host.grant_test_organization(&token, "test-org");
        let request = pb::ListTimelineRequest {
            scope: Some(pb::Scope {
                organization: "test-org".into(),
                project: "orders".into(),
                environment: "production".into(),
            }),
            execution: Some(pb::ExecutionRef {
                execution_id: execution.execution_id.to_string(),
                run_id: execution.run_id.to_string(),
            }),
            page_size: 2,
            page_token: String::new(),
            node_ids: vec!["selected".into()],
            event_kinds: vec!["node_started".into()],
        };
        let context = || ControlRequestContext {
            authorization: Some(format!("Bearer {token}")),
        };

        let first = host
            .list_timeline(context(), request.clone())
            .await
            .expect("first timeline page");
        let second = host
            .list_timeline(
                context(),
                pb::ListTimelineRequest {
                    page_token: first.next_page_token.clone(),
                    ..request.clone()
                },
            )
            .await
            .expect("second timeline page");
        let third = host
            .list_timeline(
                context(),
                pb::ListTimelineRequest {
                    page_token: second.next_page_token.clone(),
                    ..request
                },
            )
            .await
            .expect("third timeline page");

        assert_eq!(
            first
                .entries
                .iter()
                .map(|entry| entry.sequence)
                .collect::<Vec<_>>(),
            [0, 2]
        );
        assert_eq!(
            second
                .entries
                .iter()
                .map(|entry| entry.sequence)
                .collect::<Vec<_>>(),
            [4, 6]
        );
        assert_eq!(
            third
                .entries
                .iter()
                .map(|entry| entry.sequence)
                .collect::<Vec<_>>(),
            [8]
        );
        assert!(!first.next_page_token.is_empty());
        assert!(!second.next_page_token.is_empty());
        assert!(third.next_page_token.is_empty());
        assert_eq!(first.available_from, 0);
        assert_eq!(second.available_from, 0);
        assert_eq!(third.available_from, 0);
    }
}

#[cfg(test)]
mod control_receipt_atomicity_tests {
    use super::control_action_has_atomic_transition;
    use crate::engine_core::internal::RemoteControlAction;

    #[test]
    fn lifecycle_and_debug_resume_actions_commit_receipts_with_transitions() {
        // Arrange
        let actions = [
            RemoteControlAction::ResumeFromBreakpoint {
                node: "node".into(),
                mode: Default::default(),
            },
            RemoteControlAction::ResumeSaga,
            RemoteControlAction::RepinExecution {
                expected_revision: 7,
            },
        ];

        // Act
        let atomic = actions.map(|action| control_action_has_atomic_transition(&action));

        // Assert
        assert_eq!(atomic, [true, true, true]);
    }

    #[test]
    fn cancel_terminate_and_rerun_commit_receipts_with_transitions() {
        // Arrange
        let actions = [
            RemoteControlAction::Cancel,
            RemoteControlAction::Terminate,
            RemoteControlAction::RerunFrom {
                node: "node".into(),
            },
        ];

        // Act
        let atomic = actions.map(|action| control_action_has_atomic_transition(&action));

        // Assert
        assert_eq!(atomic, [true, true, true]);
    }

    #[test]
    fn human_task_control_actions_commit_receipts_with_transitions() {
        // Arrange
        let actions = [
            RemoteControlAction::CompleteHumanTask {
                task_id: "task".into(),
                input: Default::default(),
                principal: None,
                form_fingerprint: None,
            },
            RemoteControlAction::RejectHumanTask {
                task_id: "task".into(),
                input: Default::default(),
                reason: None,
                principal: None,
            },
            RemoteControlAction::CancelHumanTask {
                task_id: "task".into(),
                reason: "cancelled".into(),
            },
        ];

        // Act
        let atomic = actions.map(|action| control_action_has_atomic_transition(&action));

        // Assert
        assert_eq!(atomic, [true, true, true]);
    }
}

#[cfg(test)]
mod migration_control_tests {
    use super::{
        ControlErrorCode, EmbeddedControlHost, MigrationPlanningError, MigrationReceipt,
        MigrationReceiptRecord, MigrationVersionDigest,
    };
    use crate::domain::context::{ExecutionRef, ProductScope};
    use crate::domain::error::{ErrorCode, ErrorPhase};
    use chrono::Utc;

    fn receipt() -> MigrationReceipt {
        MigrationReceipt {
            migration_id: format!("mig_{}", "a".repeat(64)),
            scope: ProductScope::new("tenant", "workflow", "production").expect("migration scope"),
            execution: ExecutionRef::new("execution", "run-0").expect("execution reference"),
            command_id: "migration-command".into(),
            expected_revision: Some(1),
            principal: Some("operator@example.test".into()),
            source_ref: MigrationVersionDigest {
                workflow_id: "workflow".into(),
                version: "1.0.0".into(),
                digest: format!("sha256:{}", "b".repeat(64)),
            },
            target_ref: MigrationVersionDigest {
                workflow_id: "workflow".into(),
                version: "2.0.0".into(),
                digest: format!("sha256:{}", "c".repeat(64)),
            },
            plan_digest: format!("sha256:{}", "d".repeat(64)),
            pin_digest_before: format!("sha256:{}", "e".repeat(64)),
            pin_digest_after: format!("sha256:{}", "f".repeat(64)),
            transform_id: "identity".into(),
            transform_version: 1,
            applied_revision: 2,
            applied_at: Utc::now(),
        }
    }

    #[test]
    fn migration_planning_errors_keep_their_typed_boundary_classification() {
        // Arrange
        let not_available = [
            MigrationPlanningError::NotAvailable,
            MigrationPlanningError::TargetNotAvailable,
        ];
        let stale = [
            MigrationPlanningError::StaleTransform,
            MigrationPlanningError::StalePlan,
        ];

        // Act
        let not_available = not_available.map(EmbeddedControlHost::migration_planning_error);
        let stale = stale.map(EmbeddedControlHost::migration_planning_error);
        let too_large =
            EmbeddedControlHost::migration_planning_error(MigrationPlanningError::TooLarge);
        let invalid_map =
            EmbeddedControlHost::migration_planning_error(MigrationPlanningError::InvalidMap);

        // Assert
        assert!(not_available.iter().all(|error| {
            error.code == ControlErrorCode::Unavailable
                && error.envelope.code == ErrorCode::MigrationNotAvailable
        }));
        assert!(stale.iter().all(|error| {
            error.code == ControlErrorCode::Conflict
                && error.envelope.code == ErrorCode::MigrationPlanStale
        }));
        assert_eq!(too_large.envelope.code, ErrorCode::PayloadTooLarge);
        assert_eq!(too_large.envelope.phase, ErrorPhase::Planning);
        assert_eq!(invalid_map.envelope.code, ErrorCode::MigrationBlocked);
    }

    #[test]
    fn migration_receipt_record_rejects_invalid_and_conflicting_content() {
        // Arrange
        let expected_fingerprint = "migration-fingerprint";
        let valid_record = MigrationReceiptRecord {
            fingerprint: expected_fingerprint.into(),
            receipt: receipt(),
        };
        let mut invalid_record = valid_record.clone();
        invalid_record.receipt.migration_id.clear();

        // Act
        let invalid = EmbeddedControlHost::migration_receipt_from_record(
            invalid_record,
            expected_fingerprint,
            true,
        );
        let conflict = EmbeddedControlHost::migration_receipt_from_record(
            valid_record.clone(),
            "different-fingerprint",
            true,
        );
        let duplicate = EmbeddedControlHost::migration_receipt_from_record(
            valid_record.clone(),
            expected_fingerprint,
            true,
        );

        // Assert
        assert_eq!(
            invalid.expect_err("reject invalid receipt").code,
            ControlErrorCode::Internal
        );
        assert_eq!(
            conflict
                .expect_err("reject reused command with different content")
                .envelope
                .code,
            ErrorCode::MigrationCommandConflict
        );
        let (duplicate_receipt, is_duplicate) = duplicate.expect("load valid duplicate receipt");
        assert_eq!(duplicate_receipt, valid_record.receipt);
        assert!(is_duplicate);
    }

    #[test]
    fn migration_receipt_response_preserves_scope_principal_and_expected_revision() {
        // Arrange
        let receipt = receipt();
        let pin_digest_before = receipt.pin_digest_before.clone();
        let pin_digest_after = receipt.pin_digest_after.clone();

        // Act
        let response = EmbeddedControlHost::migration_receipt_response(receipt, false);

        // Assert
        let scope = response.scope.expect("receipt scope");
        assert_eq!(scope.organization, "tenant");
        assert_eq!(scope.project, "workflow");
        assert_eq!(scope.environment, "production");
        assert_eq!(response.expected_revision, Some(1));
        assert_eq!(response.principal.as_deref(), Some("operator@example.test"));
        assert_eq!(response.pin_digest_before, pin_digest_before);
        assert_eq!(response.pin_digest_after, pin_digest_after);
    }
}

#[cfg(test)]
mod control_authentication_inventory_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::ports::{
        DurableScheduleDispatchPort, IdentityError, RequestIdentityVerifier, ScheduleDispatchLease,
        ScheduleOccurrenceCommandReceipt, ScheduleOccurrenceCommandRequest,
        ScheduleOccurrenceDisposition, SchedulePage, SchedulePageRequest, ScheduleRecord,
        ScheduleStorePort, ScheduleWriteReceipt, ScheduleWriteRequest, SuccessfulScheduleExecution,
        VerifiedIdentity,
    };

    use super::super::{
        ControlHost, ControlScope, CoreExecutionRef, EmbeddedControlHost, ExecutionControlRequest,
        RemoteControlAction, pb,
    };
    use crate::engine_core::host::HostBuilder;
    use crate::engine_core::internal::{EngineRuntimeConfig, FlektorRuntime};
    use crate::protocol_impl::control::{ControlErrorCode, ControlRequestContext};

    const CONTROL_AUTHENTICATION_OPERATIONS: &[&str] = &[
        "info",
        "effective_config",
        "host_status",
        "list_executions",
        "query_executions",
        "count_executions",
        "preview_batch",
        "apply_batch",
        "get_batch",
        "pause_batch",
        "resume_batch",
        "cancel_batch",
        "query_archive",
        "get_archived_execution",
        "restore_archive",
        "invoke_archive",
        "get_execution",
        "get_pending_execution_status",
        "hold_pending_gate",
        "release_pending_gate",
        "list_timeline",
        "get_execution_trace",
        "set_capture",
        "explain_readiness",
        "watch_execution",
        "start_execution",
        "take_execution_result",
        "register_graph_workflow",
        "unregister_workflow",
        "plan_migration",
        "apply_migration",
        "repin_execution",
        "get_migration_receipt",
        "validate_graph_workflow",
        "start_node_test",
        "publish_event",
        "register_source_binding",
        "send_signal",
        "settle_promise",
        "get_promise",
        "invoke_artifact",
        "list_human_tasks",
        "create_schedule",
        "get_schedule",
        "get_schedule_receipt",
        "list_schedules",
        "update_schedule",
        "pause_schedule",
        "resume_schedule",
        "delete_schedule",
        "trigger_schedule",
        "backfill_schedule",
        "query_execution",
        "submit_update",
        "get_update_result",
        "submit_control",
        "preview_restart",
        "restart_as_new",
        "get_control_receipt",
        "export_replay",
    ];

    struct InvalidScheduleIdentity;

    #[async_trait]
    impl RequestIdentityVerifier for InvalidScheduleIdentity {
        async fn verify(
            &self,
            _token: &str,
            _expected_audience: &str,
            _now: DateTime<Utc>,
        ) -> Result<VerifiedIdentity, IdentityError> {
            Err(IdentityError::BadSignature)
        }
    }

    struct UnusedScheduleStore;

    #[async_trait]
    impl DurableScheduleDispatchPort for UnusedScheduleStore {
        async fn claim_schedule_occurrence(
            &self,
            _scope: &ProductScope,
            _schedule_id: &str,
            _occurrence_at: DateTime<Utc>,
            _now: DateTime<Utc>,
            _holder: &str,
            _lease_for: Duration,
        ) -> Result<Option<ScheduleDispatchLease>, CoreError> {
            Ok(None)
        }

        async fn claim_due_schedule_occurrences(
            &self,
            _now: DateTime<Utc>,
            _holder: &str,
            _lease_for: Duration,
            _limit: usize,
        ) -> Result<Vec<ScheduleDispatchLease>, CoreError> {
            Ok(Vec::new())
        }

        async fn running_schedule_executions(
            &self,
            _scope: &ProductScope,
            _schedule_id: &str,
        ) -> Result<Vec<ExecutionRef>, CoreError> {
            Ok(Vec::new())
        }

        async fn latest_succeeded_schedule_execution(
            &self,
            _scope: &ProductScope,
            _schedule_id: &str,
        ) -> Result<Option<SuccessfulScheduleExecution>, CoreError> {
            Ok(None)
        }

        async fn settle_schedule_occurrence(
            &self,
            _lease: &ScheduleDispatchLease,
            _now: DateTime<Utc>,
            _next_run_at: Option<DateTime<Utc>>,
            _disposition: ScheduleOccurrenceDisposition,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn record_schedule_occurrence_resolution(
            &self,
            _lease: &ScheduleDispatchLease,
            resolved_version: &str,
            _now: DateTime<Utc>,
        ) -> Result<String, CoreError> {
            Ok(resolved_version.into())
        }

        async fn defer_schedule_occurrence_for_admission(
            &self,
            _lease: &ScheduleDispatchLease,
            _now: DateTime<Utc>,
        ) -> Result<bool, CoreError> {
            Ok(false)
        }

        async fn release_schedule_occurrence(
            &self,
            _lease: &ScheduleDispatchLease,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    #[async_trait]
    impl ScheduleStorePort for UnusedScheduleStore {
        fn dispatch_port(&self) -> Option<Arc<dyn DurableScheduleDispatchPort>> {
            Some(Arc::new(UnusedScheduleStore))
        }

        async fn apply_schedule_write(
            &self,
            _request: ScheduleWriteRequest,
            _now: DateTime<Utc>,
        ) -> Result<ScheduleWriteReceipt, CoreError> {
            Err(CoreError::SchedulesUnavailable)
        }

        async fn apply_schedule_occurrence_command(
            &self,
            _request: ScheduleOccurrenceCommandRequest,
            _now: DateTime<Utc>,
            _max_concurrent_backfills_per_scope: u32,
        ) -> Result<ScheduleOccurrenceCommandReceipt, CoreError> {
            Err(CoreError::SchedulesUnavailable)
        }

        async fn schedule_occurrence_command_receipt(
            &self,
            _scope: &ProductScope,
            _command_id: &str,
        ) -> Result<Option<ScheduleOccurrenceCommandReceipt>, CoreError> {
            Err(CoreError::SchedulesUnavailable)
        }

        async fn get_schedule(
            &self,
            _scope: &ProductScope,
            _schedule_id: &str,
        ) -> Result<Option<ScheduleRecord>, CoreError> {
            Err(CoreError::SchedulesUnavailable)
        }

        async fn list_schedules(
            &self,
            _request: SchedulePageRequest,
        ) -> Result<SchedulePage, CoreError> {
            Err(CoreError::SchedulesUnavailable)
        }
    }

    fn scope() -> ControlScope {
        ControlScope {
            organization: "inventory-org".into(),
            namespace: "inventory-project".into(),
            environment: "test".into(),
        }
    }

    fn proto_scope() -> Option<pb::Scope> {
        Some(pb::Scope {
            organization: "inventory-org".into(),
            project: "inventory-project".into(),
            environment: "test".into(),
        })
    }

    fn execution() -> CoreExecutionRef {
        CoreExecutionRef::new("inventory-execution", "run-0").expect("execution reference")
    }

    fn host() -> Arc<EmbeddedControlHost> {
        let mut runtime_config = EngineRuntimeConfig::default();
        runtime_config.visibility.enabled = true;
        let runtime = FlektorRuntime::from_host_with_runtime_config(
            HostBuilder::in_memory().build().expect("in-memory Host"),
            runtime_config,
        )
        .expect("configured runtime");
        EmbeddedControlHost::from_runtime_with_schedule_control(
            "a".repeat(64),
            runtime,
            Arc::new(UnusedScheduleStore),
            Arc::new(InvalidScheduleIdentity),
            None,
        )
        .expect("embedded Control Host")
    }

    macro_rules! assert_authentication_rejection {
        ($host:expr, $tested:ident, $name:literal, $context:ident, $call:expr) => {{
            $tested.push($name);
            for (credential_present, authorization) in [
                (false, None),
                (true, Some("Bearer invalid-sec-04-token".to_owned())),
            ] {
                let $context = ControlRequestContext { authorization };
                let result = $call.await;
                assert!(
                    result.is_err(),
                    "{} accepted a missing/invalid credential",
                    $name
                );
                let error = result
                    .err()
                    .expect("authentication failure has an error value");
                assert_eq!(
                    error.code,
                    ControlErrorCode::Unauthenticated,
                    "{} accepted or misclassified a missing/invalid credential; credential_present={}",
                    $name,
                    credential_present
                );
            }
        }};
    }

    #[tokio::test]
    async fn every_control_operation_rejects_a_missing_and_an_invalid_credential() {
        let host = host();
        let mut tested = Vec::new();

        assert_authentication_rejection!(
            host,
            tested,
            "info",
            context,
            host.info(context, scope())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "effective_config",
            context,
            host.effective_config(context, scope())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "host_status",
            context,
            host.host_status(context, scope())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "list_executions",
            context,
            host.list_executions(
                context,
                pb::ListExecutionsRequest {
                    scope: proto_scope(),
                    ..pb::ListExecutionsRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "query_executions",
            context,
            host.query_executions(
                context,
                pb::QueryExecutionsRequest {
                    scope: proto_scope(),
                    ..pb::QueryExecutionsRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "count_executions",
            context,
            host.count_executions(
                context,
                pb::CountExecutionsRequest {
                    scope: proto_scope(),
                    ..pb::CountExecutionsRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "preview_batch",
            context,
            host.preview_batch(
                context,
                pb::PreviewBatchRequest {
                    scope: proto_scope(),
                    ..pb::PreviewBatchRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "apply_batch",
            context,
            host.apply_batch(
                context,
                pb::ApplyBatchRequest {
                    scope: proto_scope(),
                    ..pb::ApplyBatchRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_batch",
            context,
            host.get_batch(
                context,
                pb::GetBatchRequest {
                    scope: proto_scope(),
                    ..pb::GetBatchRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "pause_batch",
            context,
            host.pause_batch(
                context,
                pb::BatchControlRequest {
                    scope: proto_scope(),
                    ..pb::BatchControlRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "resume_batch",
            context,
            host.resume_batch(
                context,
                pb::BatchControlRequest {
                    scope: proto_scope(),
                    ..pb::BatchControlRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "cancel_batch",
            context,
            host.cancel_batch(
                context,
                pb::BatchControlRequest {
                    scope: proto_scope(),
                    ..pb::BatchControlRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "query_archive",
            context,
            host.query_archive(context, pb::QueryArchiveRequest::default())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_archived_execution",
            context,
            host.get_archived_execution(context, pb::GetArchivedExecutionRequest::default())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "restore_archive",
            context,
            host.restore_archive(context, pb::RestoreArchiveRequest::default())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "invoke_archive",
            context,
            host.invoke_archive(context, pb::ArchiveOperationRequest::default())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_execution",
            context,
            host.get_execution(context, scope(), execution())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_pending_execution_status",
            context,
            host.get_pending_execution_status(context, scope(), execution())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "hold_pending_gate",
            context,
            host.hold_pending_gate(
                context,
                pb::HoldPendingGateRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::HoldPendingGateRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "release_pending_gate",
            context,
            host.release_pending_gate(
                context,
                pb::ReleasePendingGateRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::ReleasePendingGateRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "list_timeline",
            context,
            host.list_timeline(
                context,
                pb::ListTimelineRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::ListTimelineRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_execution_trace",
            context,
            host.get_execution_trace(
                context,
                pb::GetExecutionTraceRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "set_capture",
            context,
            host.set_capture(
                context,
                pb::SetCaptureRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::SetCaptureRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "explain_readiness",
            context,
            host.explain_readiness(
                context,
                pb::ExplainReadinessRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::ExplainReadinessRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "watch_execution",
            context,
            host.watch_execution(
                context,
                pb::WatchExecutionRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::WatchExecutionRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "start_execution",
            context,
            host.start_execution(context, pb::StartExecutionRequest::default())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "take_execution_result",
            context,
            host.take_execution_result(
                context,
                pb::TakeExecutionResultRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "register_graph_workflow",
            context,
            host.register_graph_workflow(
                context,
                pb::RegisterGraphWorkflowRequest {
                    scope: proto_scope(),
                    ..pb::RegisterGraphWorkflowRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "unregister_workflow",
            context,
            host.unregister_workflow(
                context,
                pb::UnregisterWorkflowRequest {
                    scope: proto_scope(),
                    ..pb::UnregisterWorkflowRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "plan_migration",
            context,
            host.plan_migration(
                context,
                pb::PlanMigrationRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::PlanMigrationRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "apply_migration",
            context,
            host.apply_migration(
                context,
                pb::ApplyMigrationRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::ApplyMigrationRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "repin_execution",
            context,
            host.repin_execution(
                context,
                pb::RepinExecutionRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::RepinExecutionRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_migration_receipt",
            context,
            host.get_migration_receipt(
                context,
                pb::GetMigrationReceiptRequest {
                    scope: proto_scope(),
                    ..pb::GetMigrationReceiptRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "validate_graph_workflow",
            context,
            host.validate_graph_workflow(
                context,
                pb::ValidateGraphWorkflowRequest {
                    scope: proto_scope(),
                    ..pb::ValidateGraphWorkflowRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "start_node_test",
            context,
            host.start_node_test(context, pb::StartNodeTestRequest::default())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "publish_event",
            context,
            host.publish_event(
                context,
                pb::PublishEventRequest {
                    scope: proto_scope(),
                    ..pb::PublishEventRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "register_source_binding",
            context,
            host.register_source_binding(
                context,
                pb::RegisterSourceBindingRequest {
                    scope: proto_scope(),
                    ..pb::RegisterSourceBindingRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "send_signal",
            context,
            host.send_signal(
                context,
                pb::SendSignalRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::SendSignalRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "settle_promise",
            context,
            host.settle_promise(
                context,
                pb::SettlePromiseRequest {
                    scope: proto_scope(),
                    idempotency_key: "inventory-idempotency-key".into(),
                    ..pb::SettlePromiseRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_promise",
            context,
            host.get_promise(
                context,
                pb::GetPromiseRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    name: "inventory-promise".into(),
                    ..pb::GetPromiseRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "invoke_artifact",
            context,
            host.invoke_artifact(
                context,
                pb::ArtifactRequest {
                    scope: proto_scope(),
                    operation: "describe".into(),
                    ..pb::ArtifactRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "list_human_tasks",
            context,
            host.list_human_tasks(
                context,
                pb::ListHumanTasksRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "create_schedule",
            context,
            host.create_schedule(
                context,
                pb::CreateScheduleRequest {
                    scope: proto_scope(),
                    schedule_id: "inventory-schedule".into(),
                    ..pb::CreateScheduleRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_schedule",
            context,
            host.get_schedule(
                context,
                pb::GetScheduleRequest {
                    scope: proto_scope(),
                    schedule_id: "inventory-schedule".into(),
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_schedule_receipt",
            context,
            host.get_schedule_receipt(
                context,
                pb::GetScheduleReceiptRequest {
                    scope: proto_scope(),
                    schedule_id: "inventory-schedule".into(),
                    ..pb::GetScheduleReceiptRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "list_schedules",
            context,
            host.list_schedules(
                context,
                pb::ListSchedulesRequest {
                    scope: proto_scope(),
                    ..pb::ListSchedulesRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "update_schedule",
            context,
            host.update_schedule(
                context,
                pb::UpdateScheduleRequest {
                    scope: proto_scope(),
                    schedule_id: "inventory-schedule".into(),
                    ..pb::UpdateScheduleRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "pause_schedule",
            context,
            host.pause_schedule(
                context,
                pb::ChangeScheduleStateRequest {
                    scope: proto_scope(),
                    schedule_id: "inventory-schedule".into(),
                    ..pb::ChangeScheduleStateRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "resume_schedule",
            context,
            host.resume_schedule(
                context,
                pb::ChangeScheduleStateRequest {
                    scope: proto_scope(),
                    schedule_id: "inventory-schedule".into(),
                    ..pb::ChangeScheduleStateRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "delete_schedule",
            context,
            host.delete_schedule(
                context,
                pb::ChangeScheduleStateRequest {
                    scope: proto_scope(),
                    schedule_id: "inventory-schedule".into(),
                    ..pb::ChangeScheduleStateRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "trigger_schedule",
            context,
            host.trigger_schedule(
                context,
                pb::TriggerScheduleRequest {
                    scope: proto_scope(),
                    schedule_id: "inventory-schedule".into(),
                    expected_revision: Some(1),
                    ..pb::TriggerScheduleRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "backfill_schedule",
            context,
            host.backfill_schedule(
                context,
                pb::BackfillScheduleRequest {
                    scope: proto_scope(),
                    schedule_id: "inventory-schedule".into(),
                    expected_revision: 1,
                    ..pb::BackfillScheduleRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "query_execution",
            context,
            host.query_execution(
                context,
                pb::QueryExecutionRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::QueryExecutionRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "submit_update",
            context,
            host.submit_update(
                context,
                pb::SubmitUpdateRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::SubmitUpdateRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_update_result",
            context,
            host.get_update_result(
                context,
                pb::GetUpdateResultRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::GetUpdateResultRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "submit_control",
            context,
            host.submit_control(
                context,
                ExecutionControlRequest {
                    scope: scope(),
                    execution: execution(),
                    command_id: "inventory-command".into(),
                    expected_revision: 0,
                    reason: "inventory test".into(),
                    action: RemoteControlAction::Pause,
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "preview_restart",
            context,
            host.preview_restart(
                context,
                pb::PreviewRestartRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::PreviewRestartRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "restart_as_new",
            context,
            host.restart_as_new(
                context,
                pb::RestartAsNewRequest {
                    scope: proto_scope(),
                    execution: Some(pb::ExecutionRef {
                        execution_id: "inventory-execution".into(),
                        run_id: "run-0".into(),
                    }),
                    ..pb::RestartAsNewRequest::default()
                }
            )
        );
        assert_authentication_rejection!(
            host,
            tested,
            "get_control_receipt",
            context,
            host.get_control_receipt(context, scope(), execution(), "inventory-command".into())
        );
        assert_authentication_rejection!(
            host,
            tested,
            "export_replay",
            context,
            host.export_replay(context, scope(), execution())
        );

        assert_eq!(tested, CONTROL_AUTHENTICATION_OPERATIONS);
    }
}
