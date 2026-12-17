use std::collections::HashMap as CollectionsHashMap;
use std::env::temp_dir as EnvTempDir;
use std::fs::create_dir_all as FsCreateDirAll;
use std::fs::read as FsRead;
use std::fs::remove_dir_all as FsRemoveDirAll;
use std::fs::remove_file as FsRemoveFile;
use std::fs::write as FsWrite;
use std::process::id as ProcessId;
use std::time::SystemTime as TimeSystemTime;
use std::time::UNIX_EPOCH as TimeUNIXEPOCH;
use tokio::io::copy as IoCopy;
mod support;
use support::TestExpect;

use async_trait::async_trait;
use clap::Parser;
use flektor_app_cli::operations::{Cli, CliCommand, HostCommand, execute_with_color};
use flektor_host::protocol_impl::control::{
    ControlError, ControlErrorCode, ControlEventStream, ControlGrpcService, ControlHost,
    ControlRequestContext,
};
use flektor_host::protocol_impl::engine::engine_service_server::EngineServiceServer;
#[cfg(feature = "code")]
use flektor_host::protocol_impl::flektor_code_v1 as code_pb;
use flektor_host::protocol_impl::flektor_control_v1 as pb;
use flektor_host::protocol_impl::{EngineCapabilities, EngineDispatcher, EngineGrpcService};
use flektor_runtime::composition::internal::{
    BreakpointResumeMode, ControlScope, ExecutionControlRequest, ExecutionRef, RemoteControlAction,
};
use futures::stream;
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
#[cfg(feature = "code")]
use tonic::Request;
use tonic::transport::Server;

#[derive(Default)]
struct FixtureHost {
    list_requests: Mutex<Vec<pb::ListExecutionsRequest>>,
    query_requests: Mutex<Vec<pb::QueryExecutionsRequest>>,
    count_requests: Mutex<Vec<pb::CountExecutionsRequest>>,
    controls: Mutex<Vec<ExecutionControlRequest>>,
    starts: Mutex<Vec<pb::StartExecutionRequest>>,
    registrations: Mutex<Vec<pb::RegisterGraphWorkflowRequest>>,
    #[cfg(feature = "code")]
    code_registrations: Mutex<Vec<code_pb::RegisterWorkflowRequest>>,
    validations: Mutex<Vec<pb::ValidateGraphWorkflowRequest>>,
    previews: Mutex<Vec<pb::PreviewRestartRequest>>,
    resets: Mutex<Vec<pb::ResetToPointRequest>>,
    restarts: Mutex<Vec<pb::RestartAsNewRequest>>,
    published_events: Mutex<Vec<pb::PublishEventRequest>>,
    pending_status_requests: Mutex<Vec<(ControlScope, ExecutionRef)>>,
    pending_holds: Mutex<Vec<pb::HoldPendingGateRequest>>,
    pending_releases: Mutex<Vec<pb::ReleasePendingGateRequest>>,
    node_tests: Mutex<Vec<pb::StartNodeTestRequest>>,
    schedule_create_requests: Mutex<Vec<pb::CreateScheduleRequest>>,
    schedule_list_requests: Mutex<Vec<pb::ListSchedulesRequest>>,
    schedule_receipt_requests: Mutex<Vec<pb::GetScheduleReceiptRequest>>,
    recovery_preview_requests: Mutex<Vec<pb::PreviewBatchRequest>>,
    recovery_apply_requests: Mutex<Vec<pb::ApplyBatchRequest>>,
    recovery_get_requests: Mutex<Vec<pb::GetBatchRequest>>,
    recovery_control_requests: Mutex<Vec<(String, pb::BatchControlRequest)>>,
}

struct DropFirstGrpcResponseProxy {
    endpoint: String,
    task: JoinHandle<bool>,
}

impl DropFirstGrpcResponseProxy {
    async fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .test_expect("bind response dropping proxy");
        let endpoint = format!(
            "http://{}",
            listener.local_addr().test_expect("proxy listener address")
        );
        let task = tokio::spawn(async move {
            let Ok((client, _)) = listener.accept().await else {
                return false;
            };
            let Ok(upstream) = TcpStream::connect(upstream).await else {
                return false;
            };
            let (mut client_read, mut client_write) = client.into_split();
            let (mut upstream_read, mut upstream_write) = upstream.into_split();
            let request_forwarder = tokio::spawn(async move {
                let _ = IoCopy(&mut client_read, &mut upstream_write).await;
            });
            loop {
                let mut header = [0; 9];
                if upstream_read.read_exact(&mut header).await.is_err() {
                    request_forwarder.abort();
                    return false;
                }
                let frame_length = usize::from(header[0]) << 16
                    | usize::from(header[1]) << 8
                    | usize::from(header[2]);
                let frame_type = header[3];
                let stream_id =
                    u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
                if frame_type == 1 && stream_id != 0 {
                    request_forwarder.abort();
                    return true;
                }
                if client_write.write_all(&header).await.is_err() {
                    request_forwarder.abort();
                    return false;
                }
                let mut frame = vec![0; frame_length];
                if upstream_read.read_exact(&mut frame).await.is_err()
                    || client_write.write_all(&frame).await.is_err()
                {
                    request_forwarder.abort();
                    return false;
                }
            }
        });
        Self { endpoint, task }
    }

    async fn wait(self) -> bool {
        self.task.await.test_expect("proxy task")
    }
}

fn reference() -> pb::ExecutionRef {
    pb::ExecutionRef {
        execution_id: "execution-1".into(),
        run_id: "run-0".into(),
    }
}

fn batch_recovery_receipt(command_id: &str, state: &str, revision: u64) -> pb::BatchReceipt {
    pb::BatchReceipt {
        scope: Some(pb::Scope {
            organization: "acme".into(),
            project: "tenant".into(),
            environment: "test".into(),
        }),
        batch_id: "batch-1".into(),
        command_id: command_id.into(),
        principal: "operator".into(),
        selector: Some(pb::BatchSelector {
            workflow_id: "orders".into(),
            pinned_workflow_version: "1.2.0".into(),
            failed_node: "charge".into(),
            ..Default::default()
        }),
        preview_id: "preview-1".into(),
        preview_digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            .into(),
        action: Some(pb::BatchAction {
            r#type: "rerun_from_failed_node".into(),
            target_version: String::new(),
            reason: String::new(),
        }),
        state: state.into(),
        total: 1,
        eligible: 1,
        restarted: 0,
        skipped: 0,
        conflicts: 0,
        ineligible: 0,
        failed: 0,
        consecutive_failures: 0,
        revision,
        created_at: "2030-01-01T00:00:00Z".into(),
        updated_at: "2030-01-01T00:00:00Z".into(),
        deadline_at: String::new(),
    }
}

fn batch_recovery_command_receipt(
    request: pb::BatchControlRequest,
    state: &str,
    revision: u64,
) -> pb::BatchCommandReceipt {
    pb::BatchCommandReceipt {
        command_id: request.command_id,
        batch: Some(batch_recovery_receipt("apply-command-1", state, revision)),
        duplicate: false,
    }
}

fn versioned_data(output: &str) -> serde_json::Value {
    let envelope: serde_json::Value = serde_json::from_str(output).test_expect("versioned JSON");
    envelope.get("data").cloned().unwrap_or(envelope)
}

fn recovery_cli(endpoint: &str, command: &[&str]) -> Cli {
    let mut args = vec![
        "flektorctl".to_owned(),
        "--endpoint".into(),
        endpoint.into(),
        "--token".into(),
        "test-token".into(),
        "--organization".into(),
        "test-org".into(),
        "--project".into(),
        "tenant".into(),
        "--environment".into(),
        "test".into(),
        "--output".into(),
        "json".into(),
    ];
    args.extend(command.iter().map(|argument| (*argument).to_owned()));
    Cli::try_parse_from(args).test_expect("parse batch recovery command")
}

async fn execute_recovery(endpoint: &str, command: &[&str]) -> serde_json::Value {
    let output = execute_with_color(recovery_cli(endpoint, command), false)
        .await
        .test_expect("execute batch recovery command");
    versioned_data(&output)
}

#[test]
fn operational_command_owner_uses_public_protocol_clients_without_storage_adapters() {
    // Arrange
    let execution_source = include_str!("../src/commands/execution.rs");
    let client_source = include_str!("../src/client.rs");
    let forbidden = [
        "SqliteStorage",
        "storage_sqlite",
        "PostgresStorage",
        "PgPool",
        "postgres::",
        "redis::",
    ];

    // Act
    let execution_uses_protocol = execution_source.contains("ControlClient");
    let client_uses_protocol = client_source.contains("protocol_impl::flektor_control_v1");

    // Assert
    assert!(execution_uses_protocol);
    assert!(client_uses_protocol);
    for forbidden_symbol in forbidden {
        assert!(!execution_source.contains(forbidden_symbol));
        assert!(!client_source.contains(forbidden_symbol));
    }
}

fn summary() -> pb::ExecutionSummary {
    pb::ExecutionSummary {
        execution: Some(reference()),
        workflow_id: "workflow-1".into(),
        workflow_version: "1.0.0".into(),
        status: "RUNNING".into(),
        revision: 7,
        generation: 0,
        started_at: "2026-09-09T00:00:00Z".into(),
        finished_at: String::new(),
        updated_at: "2026-09-09T00:00:00Z".into(),
        history_limit_warning: false,
    }
}

#[async_trait]
impl ControlHost for FixtureHost {
    async fn info(
        &self,
        _context: ControlRequestContext,
        _scope: ControlScope,
    ) -> Result<pb::ControlInfoResponse, ControlError> {
        Ok(pb::ControlInfoResponse {
            protocol: "flektor.control.v1".into(),
            version: "v1".into(),
            status: "healthy".into(),
            capabilities: vec!["executions".into()],
            required_actions: Vec::new(),
            max_page_size: 256,
            max_wake_payload_bytes: 1024,
            event_retention_seconds: 60,
            plugin_packages: Vec::new(),
            descriptor: None,
            panic_strategy: "unwind".into(),
        })
    }

    async fn preview_batch(
        &self,
        _context: ControlRequestContext,
        request: pb::PreviewBatchRequest,
    ) -> Result<pb::PreviewBatchResponse, ControlError> {
        self.recovery_preview_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        Ok(pb::PreviewBatchResponse {
            preview_id: "preview-1".into(),
            preview_digest:
                "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            expires_at: "2030-01-01T00:00:00Z".into(),
            total: 1,
            eligible: 1,
            ineligible: 0,
            items: Vec::new(),
            next_cursor: String::new(),
            consistency: None,
            visibility_lag_exceeded: false,
            by_plan_class: CollectionsHashMap::new(),
        })
    }

    async fn apply_batch(
        &self,
        _context: ControlRequestContext,
        request: pb::ApplyBatchRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        self.recovery_apply_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(pb::BatchCommandReceipt {
            command_id: request.command_id,
            batch: Some(batch_recovery_receipt("apply-command-1", "running", 1)),
            duplicate: false,
        })
    }

    async fn get_batch(
        &self,
        _context: ControlRequestContext,
        request: pb::GetBatchRequest,
    ) -> Result<pb::GetBatchResponse, ControlError> {
        let command_receipt =
            (request.command_id == "pause-command-1").then(|| pb::BatchCommandReceipt {
                command_id: request.command_id.clone(),
                batch: Some(batch_recovery_receipt("apply-command-1", "paused", 2)),
                duplicate: false,
            });
        self.recovery_get_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        Ok(pb::GetBatchResponse {
            batch: Some(batch_recovery_receipt("apply-command-1", "running", 1)),
            items: Vec::new(),
            next_cursor: String::new(),
            command_receipt,
        })
    }

    async fn pause_batch(
        &self,
        _context: ControlRequestContext,
        request: pb::BatchControlRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        self.recovery_control_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(("pause".into(), request.clone()));
        Ok(batch_recovery_command_receipt(request, "paused", 2))
    }

    async fn resume_batch(
        &self,
        _context: ControlRequestContext,
        request: pb::BatchControlRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        self.recovery_control_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(("resume".into(), request.clone()));
        Ok(batch_recovery_command_receipt(request, "running", 3))
    }

    async fn cancel_batch(
        &self,
        _context: ControlRequestContext,
        request: pb::BatchControlRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        self.recovery_control_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(("cancel".into(), request.clone()));
        Ok(batch_recovery_command_receipt(request, "cancelled", 4))
    }

    async fn create_schedule(
        &self,
        _context: ControlRequestContext,
        request: pb::CreateScheduleRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        self.schedule_create_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(pb::ScheduleWriteReceipt {
            schedule_id: request.schedule_id,
            revision: 1,
            status: pb::ScheduleStatus::Active as i32,
            duplicate: false,
            expected_revision: Some(0),
            principal: Some("operator".into()),
        })
    }

    async fn get_schedule_receipt(
        &self,
        _context: ControlRequestContext,
        request: pb::GetScheduleReceiptRequest,
    ) -> Result<pb::GetScheduleReceiptResponse, ControlError> {
        self.schedule_receipt_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(pb::GetScheduleReceiptResponse {
            receipt: Some(pb::get_schedule_receipt_response::Receipt::WriteReceipt(
                pb::ScheduleWriteReceipt {
                    schedule_id: request.schedule_id,
                    revision: 2,
                    status: pb::ScheduleStatus::Paused as i32,
                    duplicate: true,
                    expected_revision: Some(1),
                    principal: Some("operator".into()),
                },
            )),
        })
    }

    async fn list_schedules(
        &self,
        _context: ControlRequestContext,
        request: pb::ListSchedulesRequest,
    ) -> Result<pb::ListSchedulesResponse, ControlError> {
        self.schedule_list_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        Ok(pb::ListSchedulesResponse {
            schedules: Vec::new(),
            next_cursor: "next-schedule-page".into(),
        })
    }

    async fn host_status(
        &self,
        _context: ControlRequestContext,
        _scope: ControlScope,
    ) -> Result<pb::GetHostStatusResponse, ControlError> {
        Ok(pb::GetHostStatusResponse {
            lifecycle: "started".into(),
            admission: "open".into(),
            audit_mode: "required".into(),
            retained_payloads: None,
            config: Some(pb::HostConfigStatus {
                revision: "r42".into(),
                fingerprint: "sha256:config".into(),
                ..Default::default()
            }),
            registry: Some(pb::HostRegistryStatus::default()),
            worker: Some(pb::HostWorkerStatus {
                lifecycle: "running".into(),
                ..Default::default()
            }),
            membership: Some(pb::HostMembershipStatus::default()),
            plugin_packages: vec![pb::HostPluginPackageStatus {
                desired_identity: Some(pb::HostPluginPackageIdentity {
                    package_id: "flektor.connector.http".into(),
                    version: "1.2.3".into(),
                    target_triple: "aarch64-apple-darwin".into(),
                    artifact_sha256: "sha256:artifact".into(),
                }),
                applied_identity: Some(pb::HostPluginPackageIdentity {
                    package_id: "flektor.connector.http".into(),
                    version: "1.2.3".into(),
                    target_triple: "aarch64-apple-darwin".into(),
                    artifact_sha256: "sha256:artifact".into(),
                }),
                state: "active".into(),
                installed: true,
                verified: true,
                active: true,
                failed: false,
                pin_count: 2,
                pins_available: true,
            }],
            plugin_packages_truncated: false,
            readiness: Some(pb::HostReadinessStatus {
                ready: true,
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    async fn list_executions(
        &self,
        _context: ControlRequestContext,
        request: pb::ListExecutionsRequest,
    ) -> Result<pb::ListExecutionsResponse, ControlError> {
        self.list_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        Ok(pb::ListExecutionsResponse {
            executions: vec![summary()],
            next_page_token: String::new(),
            read_at: "2026-09-09T00:00:00Z".into(),
        })
    }

    async fn query_executions(
        &self,
        _context: ControlRequestContext,
        request: pb::QueryExecutionsRequest,
    ) -> Result<pb::QueryExecutionsResponse, ControlError> {
        self.query_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        Ok(pb::QueryExecutionsResponse {
            executions: vec![pb::IndexedExecutionSummary {
                execution: Some(reference()),
                workflow_id: "workflow-1".into(),
                workflow_version: "1.0.0".into(),
                pinned_workflow_version: "1.0.0".into(),
                pinned_build_id: "build-a".into(),
                workflow_digest: "sha256:workflow".into(),
                status: "RUNNING".into(),
                revision: 7,
                started_at: "2026-09-09T00:00:00Z".into(),
                finished_at: String::new(),
                updated_at: "2026-09-09T00:00:00Z".into(),
                parent: None,
                error_class: String::new(),
                error_code: String::new(),
                redacted_attributes_json: "{}".into(),
            }],
            next_cursor: "next-cursor".into(),
            consistency: Some(pb::VisibilityConsistency {
                indexed_through: 27,
                read_at: "2026-10-23T00:00:00Z".into(),
                lag_ms: 100,
            }),
        })
    }

    async fn count_executions(
        &self,
        _context: ControlRequestContext,
        request: pb::CountExecutionsRequest,
    ) -> Result<pb::CountExecutionsResponse, ControlError> {
        self.count_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        Ok(pb::CountExecutionsResponse {
            count: 1,
            at_least: false,
            consistency: Some(pb::VisibilityConsistency {
                indexed_through: 27,
                read_at: "2026-10-23T00:00:00Z".into(),
                lag_ms: 100,
            }),
        })
    }

    async fn get_execution(
        &self,
        _context: ControlRequestContext,
        _scope: ControlScope,
        _execution: ExecutionRef,
    ) -> Result<pb::ExecutionDetail, ControlError> {
        Ok(pb::ExecutionDetail {
            summary: Some(summary()),
            redacted_view_json: br#"{}"#.to_vec(),
            runtime_profile: None,
            output_json: None,
            definition: None,
        })
    }

    async fn list_timeline(
        &self,
        _context: ControlRequestContext,
        _request: pb::ListTimelineRequest,
    ) -> Result<pb::ListTimelineResponse, ControlError> {
        Ok(pb::ListTimelineResponse {
            entries: Vec::new(),
            next_page_token: String::new(),
            available_from: 0,
        })
    }

    async fn watch_execution(
        &self,
        _context: ControlRequestContext,
        _request: pb::WatchExecutionRequest,
    ) -> Result<ControlEventStream, ControlError> {
        Ok(Box::pin(stream::iter([Ok(pb::ExecutionEvent {
            cursor: 1,
            observed_at: "2026-09-09T00:00:00Z".into(),
            event: Some(pb::execution_event::Event::Terminal(pb::Terminal {
                status: "succeeded".into(),
            })),
        })])))
    }

    async fn start_execution(
        &self,
        _context: ControlRequestContext,
        request: pb::StartExecutionRequest,
    ) -> Result<pb::StartExecutionResponse, ControlError> {
        self.starts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        Ok(pb::StartExecutionResponse {
            execution: Some(reference()),
            status: "submitted".into(),
            submitted_at: "2026-09-09T00:00:00Z".into(),
        })
    }

    async fn take_execution_result(
        &self,
        _context: ControlRequestContext,
        _request: pb::TakeExecutionResultRequest,
    ) -> Result<pb::TakeExecutionResultResponse, ControlError> {
        Ok(pb::TakeExecutionResultResponse {
            status: "succeeded".into(),
            result_json: Vec::new(),
            error_message: String::new(),
            trace_json: String::new(),
            error_envelope_json: Vec::new(),
            trace_id: String::new(),
        })
    }

    async fn register_graph_workflow(
        &self,
        _context: ControlRequestContext,
        request: pb::RegisterGraphWorkflowRequest,
    ) -> Result<pb::WorkflowRegistrationResponse, ControlError> {
        self.registrations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(pb::WorkflowRegistrationResponse {
            workflow_id: request.workflow_id,
            workflow_version: request.workflow_version,
            digest: request.digest,
            status: "registered".into(),
            duplicate: false,
            outcome: "applied".into(),
        })
    }

    async fn validate_graph_workflow(
        &self,
        _context: ControlRequestContext,
        request: pb::ValidateGraphWorkflowRequest,
    ) -> Result<pb::ValidationReportResponse, ControlError> {
        self.validations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        Ok(pb::ValidationReportResponse {
            valid: true,
            diagnostics: Vec::new(),
            structural_only: true,
        })
    }

    async fn preview_restart(
        &self,
        _context: ControlRequestContext,
        request: pb::PreviewRestartRequest,
    ) -> Result<pb::PreviewRestartResponse, ControlError> {
        self.previews
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        Ok(pb::PreviewRestartResponse {
            preview_json:
                br#"{"previewDigest":"sha256:preview","previewExpiresAt":"2030-01-01T00:00:00Z"}"#
                    .to_vec(),
        })
    }

    async fn publish_event(
        &self,
        _context: ControlRequestContext,
        request: pb::PublishEventRequest,
    ) -> Result<pb::PublishEventResponse, ControlError> {
        self.published_events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(pb::PublishEventResponse {
            event_id: request.event_id,
            delivered_waits: 0,
            duplicate: false,
        })
    }

    async fn reset_to_point(
        &self,
        _context: ControlRequestContext,
        request: pb::ResetToPointRequest,
    ) -> Result<pb::RestartReceipt, ControlError> {
        self.resets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(pb::RestartReceipt {
            source_execution: request.execution,
            new_execution: Some(reference()),
            outcome: "applied".into(),
            dedupe_key: request.command_id,
        })
    }

    async fn restart_as_new(
        &self,
        _context: ControlRequestContext,
        request: pb::RestartAsNewRequest,
    ) -> Result<pb::RestartReceipt, ControlError> {
        self.restarts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(pb::RestartReceipt {
            source_execution: request.execution,
            new_execution: Some(reference()),
            outcome: "applied".into(),
            dedupe_key: request.command_id,
        })
    }

    async fn get_pending_execution_status(
        &self,
        _context: ControlRequestContext,
        scope: ControlScope,
        execution: ExecutionRef,
    ) -> Result<pb::PendingExecutionStatus, ControlError> {
        self.pending_status_requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((scope, execution));
        Ok(pb::PendingExecutionStatus {
            execution: Some(reference()),
            revision: 7,
            gate: None,
            admission: "open".into(),
            blocked_reason: String::new(),
            queue: String::new(),
        })
    }

    async fn hold_pending_gate(
        &self,
        _context: ControlRequestContext,
        request: pb::HoldPendingGateRequest,
    ) -> Result<pb::PendingGateReceipt, ControlError> {
        self.pending_holds
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(pb::PendingGateReceipt {
            gate: None,
            duplicate: false,
        })
    }

    async fn release_pending_gate(
        &self,
        _context: ControlRequestContext,
        request: pb::ReleasePendingGateRequest,
    ) -> Result<pb::PendingGateReceipt, ControlError> {
        self.pending_releases
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(pb::PendingGateReceipt {
            gate: None,
            duplicate: false,
        })
    }

    async fn start_node_test(
        &self,
        _context: ControlRequestContext,
        request: pb::StartNodeTestRequest,
    ) -> Result<pb::StartNodeTestResponse, ControlError> {
        self.node_tests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        Ok(pb::StartNodeTestResponse {
            execution: Some(reference()),
            status: "submitted".into(),
            submitted_at: "2026-09-09T00:00:00Z".into(),
        })
    }

    async fn submit_control(
        &self,
        _context: ControlRequestContext,
        request: ExecutionControlRequest,
    ) -> Result<pb::CommandReceipt, ControlError> {
        self.controls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(pb::CommandReceipt {
            command_id: request.command_id,
            status: pb::CommandStatus::Applied as i32,
            execution: Some(reference()),
            applied_revision: 8,
            actor: "fixture".into(),
            reason: request.reason,
            received_at: "2026-09-09T00:00:00Z".into(),
            applied_at: "2026-09-09T00:00:00Z".into(),
            message: String::new(),
        })
    }

    async fn get_control_receipt(
        &self,
        _context: ControlRequestContext,
        _scope: ControlScope,
        _execution: ExecutionRef,
        _command_id: String,
    ) -> Result<pb::CommandReceipt, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::NotFound,
            "receipt missing",
        ))
    }

    async fn export_replay(
        &self,
        _context: ControlRequestContext,
        _scope: ControlScope,
        _execution: ExecutionRef,
    ) -> Result<pb::ExportReplayResponse, ControlError> {
        Ok(pb::ExportReplayResponse {
            replay_json: br#"{}"#.to_vec(),
            history_complete: true,
            exported_at: String::new(),
        })
    }
}

struct FixtureEngine;

#[async_trait]
impl EngineDispatcher for FixtureEngine {
    async fn invoke(&self, _operation: &str, _request: &[u8]) -> Result<Vec<u8>, String> {
        Ok(Vec::new())
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "flektor.engine.v1".into(),
            version: "1.0.0".into(),
            features: vec!["fixture".into()],
            operators: Vec::new(),
            control_nodes: Vec::new(),
            operations: Vec::new(),
            ports: Vec::new(),
            modules: vec!["fixture".into()],
        }
    }
}

#[cfg(feature = "code")]
struct CodeFixtureHost(Arc<FixtureHost>);

#[cfg(feature = "code")]
#[tonic::async_trait]
impl code_pb::code_service_server::CodeService for CodeFixtureHost {
    async fn register_workflow(
        &self,
        request: Request<code_pb::RegisterWorkflowRequest>,
    ) -> Result<tonic::Response<pb::WorkflowRegistrationResponse>, tonic::Status> {
        let request = request.into_inner();
        self.0
            .code_registrations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Ok(tonic::Response::new(pb::WorkflowRegistrationResponse {
            workflow_id: request.workflow_id,
            workflow_version: request.workflow_version,
            digest: request.digest,
            status: "registered".into(),
            duplicate: false,
            outcome: "applied".into(),
        }))
    }
}

#[expect(
    clippy::expect_used,
    reason = "The in-memory integration-test server uses a fixed loopback listener and service configuration."
)]
async fn server() -> (String, Arc<FixtureHost>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let address = listener.local_addr().expect("address");
    let host = Arc::new(FixtureHost::default());
    let service = ControlGrpcService::new(host.clone());
    let server = Server::builder()
        .add_service(pb::control_service_server::ControlServiceServer::new(
            service,
        ))
        .add_service(EngineServiceServer::new(EngineGrpcService::new(Arc::new(
            FixtureEngine,
        ))));
    #[cfg(feature = "code")]
    let server = server.add_service(code_pb::code_service_server::CodeServiceServer::new(
        CodeFixtureHost(host.clone()),
    ));
    let task = tokio::spawn(async move {
        server
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("server");
    });
    (format!("http://{address}"), host, task)
}

#[tokio::test]
async fn list_maps_cli_options_to_the_indexed_visibility_rpc() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "list",
        "executions",
        "--limit",
        "10",
        "--cursor",
        "cursor-1",
        "--workflow-id",
        "workflow-1",
        "--status",
        "RUNNING",
    ])
    .test_expect("parse");

    let rendered = execute_with_color(cli, false).await.test_expect("list");
    let request = host
        .query_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner)[0]
        .clone();
    let filter = request.filter.as_ref().test_expect("filter");

    assert!(rendered.contains("execution-1"));
    assert_eq!(request.page_size, 10);
    assert_eq!(request.cursor, "cursor-1");
    assert_eq!(filter.workflow_ids, ["workflow-1"]);
    assert_eq!(filter.statuses, ["RUNNING"]);
    server.abort();
}

#[tokio::test]
async fn execution_query_preserves_cursor_filters_and_visibility_consistency() {
    // Arrange
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "--output",
        "json",
        "execution",
        "query",
        "--limit",
        "3",
        "--cursor",
        "cursor-1",
        "--workflow-id",
        "workflow-1",
        "--status",
        "RUNNING",
    ])
    .test_expect("parse");

    // Act
    let output = execute_with_color(cli, false).await.test_expect("query");
    let json: serde_json::Value = serde_json::from_str(&output).test_expect("versioned JSON");
    let request = host
        .query_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner)[0]
        .clone();
    let filter = request.filter.as_ref().test_expect("filter");

    // Assert
    assert_eq!(json["schemaVersion"], 1);
    assert_eq!(json["command"], "execution query");
    assert_eq!(json["data"]["consistency"]["indexedThrough"], 27);
    assert_eq!(json["data"]["consistency"]["lagMs"], 100);
    assert_eq!(json["data"]["nextCursor"], "next-cursor");
    assert_eq!(request.page_size, 3);
    assert_eq!(request.cursor, "cursor-1");
    assert_eq!(filter.workflow_ids, ["workflow-1"]);
    assert_eq!(filter.statuses, ["RUNNING"]);
    server.abort();
}

#[tokio::test]
async fn execution_count_uses_the_filtered_visibility_rpc() {
    // Arrange
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "--output",
        "json",
        "execution",
        "count",
        "--workflow-id",
        "workflow-1",
        "--status",
        "RUNNING",
    ])
    .test_expect("parse");

    // Act
    let output = execute_with_color(cli, false).await.test_expect("count");
    let json: serde_json::Value = serde_json::from_str(&output).test_expect("versioned JSON");
    let request = host
        .count_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner)[0]
        .clone();
    let filter = request.filter.as_ref().test_expect("filter");

    // Assert
    assert_eq!(json["command"], "execution count");
    assert_eq!(json["data"]["count"], 1);
    assert_eq!(json["data"]["consistency"]["indexedThrough"], 27);
    assert_eq!(filter.workflow_ids, ["workflow-1"]);
    assert_eq!(filter.statuses, ["RUNNING"]);
    server.abort();
}

#[tokio::test]
async fn schedule_list_forwards_the_cursor_filter_and_page_limit() {
    // Arrange
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "--output",
        "json",
        "--organization",
        "test-org",
        "schedule",
        "list",
        "--limit",
        "20",
        "--cursor",
        "schedule-cursor-1",
        "--status",
        "paused",
    ])
    .test_expect("parse schedule list");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("list schedules");
    let envelope: serde_json::Value = serde_json::from_str(&output).test_expect("versioned JSON");
    let requests = host
        .schedule_list_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);

    // Assert
    assert_eq!(envelope["command"], "schedule list");
    assert_eq!(envelope["data"]["nextCursor"], "next-schedule-page");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].page_size, 20);
    assert_eq!(requests[0].cursor, "schedule-cursor-1");
    assert_eq!(requests[0].status, pb::ScheduleStatus::Paused as i32);
    server.abort();
}

#[tokio::test]
async fn schedule_create_forwards_spec_and_displays_mutation_context() {
    // Arrange
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "--output",
        "json",
        "--organization",
        "test-org",
        "schedule",
        "create",
        "--schedule-id",
        "nightly-reconciliation",
        "--workflow-id",
        "reconciliation",
        "--workflow-version",
        "1.2.0",
        "--spec-file",
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/local-workflow.json"
        ),
        "--command-id",
        "schedule-create-1",
    ])
    .test_expect("parse schedule create");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("create schedule");
    let envelope: serde_json::Value = serde_json::from_str(&output).test_expect("versioned JSON");
    let receipt = &envelope["data"];
    let requests = host
        .schedule_create_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);

    // Assert
    assert_eq!(envelope["command"], "schedule create");
    assert_eq!(receipt["scope"]["organization"], "test-org");
    assert_eq!(receipt["scope"]["project"], "default");
    assert_eq!(receipt["principal"], "operator");
    assert_eq!(receipt["principalAvailable"], true);
    assert_eq!(receipt["expectedRevision"], 0);
    assert_eq!(receipt["observedRevision"], 1);
    assert_eq!(receipt["commandId"], "schedule-create-1");
    assert_eq!(receipt["receipt"]["scheduleId"], "nightly-reconciliation");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].schedule_id, "nightly-reconciliation");
    assert_eq!(requests[0].workflow_id, "reconciliation");
    assert!(matches!(
        requests[0]
            .target
            .as_ref()
            .and_then(|target| target.selector.as_ref()),
        Some(pb::schedule_target::Selector::Version(version)) if version == "1.2.0"
    ));
    assert!(!requests[0].spec_json.is_empty());
    server.abort();
}

#[tokio::test]
async fn schedule_receipt_queries_the_exact_command_and_receipt_kind() {
    // Arrange
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "--output",
        "json",
        "schedule",
        "receipt",
        "nightly",
        "--command-id",
        "schedule-update-2",
        "--kind",
        "write",
    ])
    .test_expect("parse schedule receipt lookup");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("query schedule receipt");
    let envelope: serde_json::Value = serde_json::from_str(&output).test_expect("versioned JSON");
    let requests = host
        .schedule_receipt_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);

    // Assert
    assert_eq!(envelope["command"], "schedule receipt");
    assert!(!envelope["data"]["receipt"].is_null());
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].schedule_id, "nightly");
    assert_eq!(requests[0].command_id, "schedule-update-2");
    assert_eq!(
        requests[0].receipt_kind,
        pb::ScheduleReceiptKind::Write as i32
    );
    server.abort();
}

#[tokio::test]
async fn batch_recovery_cli_dispatches_preview_apply_status_pause_resume_and_cancel() {
    // Arrange
    let (endpoint, host, server) = server().await;

    // Act
    let preview = execute_recovery(
        &endpoint,
        &[
            "execution",
            "batch",
            "preview",
            "--action",
            "rerun-from-failed-node",
            "--workflow-id",
            "orders",
            "--failed-node",
            "charge",
            "--command-id",
            "preview-command-1",
        ],
    )
    .await;
    let migration_preview = execute_recovery(
        &endpoint,
        &[
            "execution",
            "batch",
            "preview",
            "--action",
            "migrate",
            "--target-version",
            "2.0.0",
            "--workflow-id",
            "orders",
            "--pinned-version",
            "1.4.0",
            "--status",
            "RUNNING",
            "--status",
            "WAITING",
            "--command-id",
            "migration-preview-command-1",
        ],
    )
    .await;
    let cancel_preview = execute_recovery(
        &endpoint,
        &[
            "execution",
            "batch",
            "preview",
            "--action",
            "cancel",
            "--reason",
            "version retired",
            "--command-id",
            "cancel-preview-command-1",
        ],
    )
    .await;
    let terminate_preview = execute_recovery(
        &endpoint,
        &[
            "execution",
            "batch",
            "preview",
            "--action",
            "terminate",
            "--reason",
            "operator escalation",
            "--command-id",
            "terminate-preview-command-1",
        ],
    )
    .await;
    let apply = execute_recovery(
        &endpoint,
        &[
            "execution",
            "batch",
            "apply",
            "--preview-id",
            "preview-1",
            "--preview-digest",
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "--command-id",
            "apply-command-1",
        ],
    )
    .await;
    let status = execute_recovery(
        &endpoint,
        &[
            "execution",
            "batch",
            "status",
            "--command-id",
            "apply-command-1",
            "--limit",
            "10",
        ],
    )
    .await;
    let pause = execute_recovery(
        &endpoint,
        &[
            "execution",
            "batch",
            "pause",
            "batch-1",
            "--expected-revision",
            "1",
            "--command-id",
            "pause-command-1",
        ],
    )
    .await;
    let pause_status = execute_recovery(
        &endpoint,
        &[
            "execution",
            "batch",
            "status",
            "--command-id",
            "pause-command-1",
        ],
    )
    .await;
    let resume = execute_recovery(
        &endpoint,
        &[
            "execution",
            "batch",
            "resume",
            "batch-1",
            "--expected-revision",
            "2",
            "--command-id",
            "resume-command-1",
        ],
    )
    .await;
    let cancel = execute_recovery(
        &endpoint,
        &[
            "execution",
            "batch",
            "cancel",
            "batch-1",
            "--expected-revision",
            "3",
            "--command-id",
            "cancel-command-1",
        ],
    )
    .await;

    // Assert
    assert_eq!(preview["previewId"], "preview-1");
    assert_eq!(migration_preview["previewId"], "preview-1");
    assert_eq!(cancel_preview["previewId"], "preview-1");
    assert_eq!(terminate_preview["previewId"], "preview-1");
    assert_eq!(apply["commandId"], "apply-command-1");
    assert_eq!(status["batch"]["batchId"], "batch-1");
    assert_eq!(pause["commandId"], "pause-command-1");
    assert_eq!(
        pause_status["commandReceipt"]["commandId"],
        "pause-command-1"
    );
    assert_eq!(resume["commandId"], "resume-command-1");
    assert_eq!(cancel["commandId"], "cancel-command-1");

    let preview_requests = host
        .recovery_preview_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(preview_requests.len(), 4);
    assert_eq!(
        preview_requests[0]
            .scope
            .as_ref()
            .map(|scope| scope.project.as_str()),
        Some("tenant")
    );
    assert_eq!(
        preview_requests[0]
            .selector
            .as_ref()
            .map(|selector| selector.workflow_id.as_str()),
        Some("orders")
    );
    assert_eq!(
        preview_requests[0].command_id.as_deref(),
        Some("preview-command-1")
    );
    assert_eq!(
        preview_requests[0]
            .action
            .as_ref()
            .map(|action| action.r#type.as_str()),
        Some("rerun_from_failed_node")
    );
    assert_eq!(
        preview_requests[1]
            .action
            .as_ref()
            .map(|action| (action.r#type.as_str(), action.target_version.as_str())),
        Some(("migrate", "2.0.0"))
    );
    let migration_selector = preview_requests[1]
        .selector
        .as_ref()
        .test_expect("migration selector");
    assert_eq!(migration_selector.pinned_workflow_version, "1.4.0");
    assert_eq!(
        migration_selector
            .statuses
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["RUNNING", "WAITING"]
    );
    assert_eq!(
        preview_requests[2]
            .action
            .as_ref()
            .map(|action| (action.r#type.as_str(), action.reason.as_str())),
        Some(("cancel", "version retired"))
    );
    assert_eq!(
        preview_requests[3]
            .action
            .as_ref()
            .map(|action| (action.r#type.as_str(), action.reason.as_str())),
        Some(("terminate", "operator escalation"))
    );

    let apply_requests = host
        .recovery_apply_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(apply_requests.len(), 1);
    assert_eq!(apply_requests[0].preview_id, "preview-1");
    assert_eq!(
        apply_requests[0].preview_digest,
        "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    );
    assert_eq!(apply_requests[0].command_id, "apply-command-1");

    let get_requests = host
        .recovery_get_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(get_requests.len(), 2);
    assert_eq!(get_requests[0].batch_id, "");
    assert_eq!(get_requests[0].command_id, "apply-command-1");
    assert_eq!(get_requests[0].page_size, 10);
    assert_eq!(get_requests[1].batch_id, "");
    assert_eq!(get_requests[1].command_id, "pause-command-1");

    let control_requests = host
        .recovery_control_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(
        control_requests
            .iter()
            .map(|(action, request)| (action.as_str(), request.command_id.as_str()))
            .collect::<Vec<_>>(),
        [
            ("pause", "pause-command-1"),
            ("resume", "resume-command-1"),
            ("cancel", "cancel-command-1"),
        ]
    );
    assert!(control_requests.iter().all(|(_, request)| {
        request.batch_id == "batch-1"
            && request
                .scope
                .as_ref()
                .is_some_and(|scope| scope.project == "tenant" && scope.environment == "test")
    }));
    server.abort();
}

#[tokio::test]
async fn batch_recovery_uncertain_apply_and_control_suggest_quoted_command_receipts() {
    // Arrange
    let (endpoint, host, server) = server().await;
    let upstream = endpoint
        .strip_prefix("http://")
        .test_expect("http endpoint")
        .parse()
        .test_expect("upstream address");
    let apply_command_id = "apply 'uncertain";
    let apply_proxy = DropFirstGrpcResponseProxy::start(upstream).await;
    let apply_cli = recovery_cli(
        &apply_proxy.endpoint,
        &[
            "execution",
            "batch",
            "apply",
            "--preview-id",
            "preview-1",
            "--preview-digest",
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "--command-id",
            apply_command_id,
        ],
    );

    // Act
    let apply_error = execute_with_color(apply_cli, false)
        .await
        .expect_err("proxy drops the Apply response");
    assert!(apply_proxy.wait().await);

    let control_command_id = "pause 'uncertain";
    let control_proxy = DropFirstGrpcResponseProxy::start(upstream).await;
    let control_cli = recovery_cli(
        &control_proxy.endpoint,
        &[
            "execution",
            "batch",
            "pause",
            "batch-1",
            "--expected-revision",
            "1",
            "--command-id",
            control_command_id,
        ],
    );
    let control_error = execute_with_color(control_cli, false)
        .await
        .expect_err("proxy drops the Pause response");
    assert!(control_proxy.wait().await);

    // Assert
    assert_eq!(apply_error.exit_code().as_u8(), 5);
    assert!(
        apply_error
            .to_string()
            .contains("flektorctl execution batch status --command-id 'apply '\\''uncertain'")
    );
    assert_eq!(control_error.exit_code().as_u8(), 5);
    assert!(
        control_error
            .to_string()
            .contains("flektorctl execution batch status --command-id 'pause '\\''uncertain'")
    );
    let apply_requests = host
        .recovery_apply_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(apply_requests.len(), 1);
    assert_eq!(apply_requests[0].command_id, apply_command_id);
    let control_requests = host
        .recovery_control_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(control_requests.len(), 1);
    assert_eq!(control_requests[0].1.command_id, control_command_id);
    server.abort();
}

#[tokio::test]
async fn host_status_command_projects_the_read_only_host_snapshot() {
    // Arrange
    let (endpoint, _host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "--organization",
        "acme",
        "--output",
        "json",
        "host",
        "status",
    ])
    .test_expect("parse");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("host status");
    let status = versioned_data(&output);

    // Assert
    assert_eq!(status["lifecycle"], "started");
    assert_eq!(status["auditMode"], "required");
    assert_eq!(status["config"]["revision"], "r42");
    assert_eq!(status["readiness"]["ready"], true);
    assert_eq!(status["pluginPackages"][0]["state"], "active");
    assert_eq!(
        status["pluginPackages"][0]["appliedIdentity"]["packageId"],
        "flektor.connector.http"
    );
    assert_eq!(status["pluginPackages"][0]["pinCount"], 2);
    server.abort();
}

#[test]
fn host_admin_commands_use_dedicated_credentials_and_command_metadata() {
    // Arrange
    let pause = Cli::try_parse_from([
        "flektorctl",
        "host",
        "pause",
        "--admin-endpoint",
        "http://127.0.0.1:50052",
        "--admin-token",
        "admin-secret",
        "--reason",
        "deployment",
        "--expected-revision",
        "7",
        "--command-id",
        "pause-1",
    ])
    .test_expect("parse pause");
    let drain = Cli::try_parse_from([
        "flektorctl",
        "host",
        "drain",
        "--admin-endpoint",
        "http://127.0.0.1:50052",
        "--admin-token",
        "admin-secret",
        "--reason",
        "maintenance",
        "--expected-revision",
        "8",
        "--deadline-ms",
        "5000",
    ])
    .test_expect("parse drain");

    // Act
    let CliCommand::Host {
        command: HostCommand::Pause(pause),
    } = pause.command
    else {
        panic!("pause command must be parsed as a host admin mutation");
    };
    let CliCommand::Host {
        command: HostCommand::Drain(drain),
    } = drain.command
    else {
        panic!("drain command must be parsed as a host admin mutation");
    };

    // Assert
    assert_eq!(
        pause.connection.admin_endpoint.as_deref(),
        Some("http://127.0.0.1:50052")
    );
    assert_eq!(
        pause.connection.admin_token.as_deref(),
        Some("admin-secret")
    );
    assert_eq!(pause.expected_revision, Some(7));
    assert_eq!(pause.command_id.as_deref(), Some("pause-1"));
    assert_eq!(drain.command.reason, "maintenance");
    assert_eq!(drain.deadline_ms, 5_000);
}

#[tokio::test]
async fn info_includes_the_host_status_projection() {
    // Arrange
    let (endpoint, _host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "--output",
        "json",
        "info",
    ])
    .test_expect("parse");

    // Act
    let output = execute_with_color(cli, false).await.test_expect("info");
    let info = versioned_data(&output);

    // Assert
    assert_eq!(info["hostStatus"]["lifecycle"], "started");
    assert_eq!(info["hostStatus"]["config"]["revision"], "r42");
    assert!(info["engine"].get("capabilities").is_some());
    server.abort();
}

#[tokio::test]
async fn control_maps_action_reason_and_revision_to_submit_control() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "--output",
        "json",
        "control",
        "execution-1",
        "pause",
        "--reason",
        "manual pause",
        "--expected-revision",
        "7",
        "--command-id",
        "command-1",
    ])
    .test_expect("parse");

    let rendered = execute_with_color(cli, false).await.test_expect("control");
    let receipt = versioned_data(&rendered);
    let controls = host.controls.lock().unwrap_or_else(PoisonError::into_inner);

    assert_eq!(receipt["scope"]["organization"], "test-org");
    assert_eq!(receipt["scope"]["project"], "default");
    assert_eq!(receipt["principal"], "fixture");
    assert_eq!(receipt["principalAvailable"], true);
    assert_eq!(receipt["expectedRevision"], 7);
    assert_eq!(receipt["commandId"], "command-1");
    assert_eq!(receipt["receipt"]["actor"], "fixture");
    assert!(rendered.contains("command-1"));
    assert_eq!(controls.len(), 1);
    assert_eq!(controls[0].expected_revision, 7);
    assert_eq!(controls[0].reason, "manual pause");
    assert!(matches!(controls[0].action, RemoteControlAction::Pause));
    server.abort();
}

#[tokio::test]
async fn flat_and_domain_control_commands_use_the_same_control_mapping() {
    let (endpoint, host, server) = server().await;
    for args in [
        vec![
            "flektorctl",
            "--organization",
            "test-org",
            "--endpoint",
            &endpoint,
            "--token",
            "test-token",
            "control",
            "execution-1",
            "pause",
            "--reason",
            "same reason",
            "--expected-revision",
            "7",
        ],
        vec![
            "flektorctl",
            "--organization",
            "test-org",
            "--endpoint",
            &endpoint,
            "--token",
            "test-token",
            "execution",
            "pause",
            "execution-1",
            "--reason",
            "same reason",
            "--expected-revision",
            "7",
        ],
    ] {
        let cli = Cli::try_parse_from(args).test_expect("parse");
        execute_with_color(cli, false).await.test_expect("execute");
    }
    let controls = host.controls.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(controls.len(), 2);
    assert_eq!(controls[0].reason, controls[1].reason);
    assert_eq!(controls[0].expected_revision, controls[1].expected_revision);
    assert!(matches!(controls[0].action, RemoteControlAction::Pause));
    assert!(matches!(controls[1].action, RemoteControlAction::Pause));
    server.abort();
}

#[tokio::test]
async fn run_and_execution_start_share_the_same_start_mapping() {
    let (endpoint, host, server) = server().await;
    for command in ["run", "execution"] {
        let mut args = vec![
            "flektorctl",
            "--organization",
            "test-org",
            "--endpoint",
            &endpoint,
            "--token",
            "test-token",
            command,
        ];
        if command == "execution" {
            args.push("start");
        }
        args.extend([
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/local-workflow.json"
            ),
            "--id",
            "execution-fixed",
            "--input",
            "{\"value\":7}",
        ]);
        let cli = Cli::try_parse_from(args).test_expect("parse");
        execute_with_color(cli, false).await.test_expect("execute");
    }
    let starts = host.starts.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(starts.len(), 2);
    assert_eq!(starts[0].workflow_json, starts[1].workflow_json);
    assert_eq!(starts[0].input_json, starts[1].input_json);
    assert_eq!(starts[0].execution_id, "execution-fixed");
    assert_eq!(starts[1].execution_id, "execution-fixed");
    server.abort();
}

#[tokio::test]
async fn remote_workflow_validation_maps_the_document_to_its_rpc() {
    let (endpoint, host, server) = server().await;
    let definition = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/local-workflow.json"
    );
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "workflow",
        "validate",
        definition,
        "--remote",
        "--output",
        "json",
    ])
    .test_expect("parse");
    let output = execute_with_color(cli, false).await.test_expect("validate");
    let requests = host
        .validations
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert!(output.contains("\"valid\": true"));
    assert_eq!(requests.len(), 1);
    assert!(!requests[0].request_id.is_empty());
    assert_eq!(requests[0].scope.as_ref().unwrap().project, "default");
    assert!(!requests[0].document_json.is_empty());
    server.abort();
}

#[tokio::test]
async fn offline_workflow_validation_uses_the_sdk_document_parser() {
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--config",
        "/tmp/flektor-cli-test-no-config.yaml",
        "workflow",
        "validate",
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/local-workflow.json"
        ),
        "--output",
        "json",
    ])
    .test_expect("parse");
    let output = execute_with_color(cli, false).await.test_expect("validate");
    let report = versioned_data(&output);
    assert_eq!(report["valid"], true);
    assert_eq!(report["structuralOnly"], true);
    assert!(report["digest"].as_str().unwrap().starts_with("sha256:"));
}

#[tokio::test]
async fn offline_workflow_digest_matches_the_golden_json() {
    // Arrange
    let definition = format!(
        "{}/tests/fixtures/local-workflow.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--config",
        "/tmp/flektor-cli-test-no-config.yaml",
        "--output",
        "json",
        "workflow",
        "digest",
        definition.as_str(),
    ])
    .test_expect("parse");

    // Act
    let output = execute_with_color(cli, false).await.test_expect("digest");

    // Assert
    let actual = versioned_data(&output);
    let expected: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/workflow-digest.json"))
            .test_expect("digest golden");
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn offline_workflow_explain_json_matches_the_golden() {
    // Arrange
    let definition = format!(
        "{}/tests/fixtures/local-workflow.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--config",
        "/tmp/flektor-cli-test-no-config.yaml",
        "--output",
        "json",
        "workflow",
        "explain",
        definition.as_str(),
        "--format",
        "json",
    ])
    .test_expect("parse");

    // Act
    let output = execute_with_color(cli, false).await.test_expect("explain");

    // Assert
    let actual = versioned_data(&output);
    let expected: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/workflow-explain.json"))
            .test_expect("explain golden");
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn offline_workflow_explain_name_and_mermaid_are_readable_and_stable() {
    // Arrange
    let definition = format!(
        "{}/tests/fixtures/diff-target.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let name_cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--config",
        "/tmp/flektor-cli-test-no-config.yaml",
        "workflow",
        "explain",
        definition.as_str(),
    ])
    .test_expect("parse name");
    let mermaid_cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--config",
        "/tmp/flektor-cli-test-no-config.yaml",
        "workflow",
        "explain",
        definition.as_str(),
        "--format",
        "mermaid",
    ])
    .test_expect("parse mermaid");

    // Act
    let name = execute_with_color(name_cli, false)
        .await
        .test_expect("name output");
    let mermaid = execute_with_color(mermaid_cli, false)
        .await
        .test_expect("mermaid output");

    // Assert
    assert!(name.contains("Workflow: flektorctl-local"));
    assert!(name.contains("  finish-node (core.mapping)"));
    assert!(name.contains("    depends on: start"));
    assert_eq!(
        mermaid,
        "graph TD\n  start\n  finish_node\n  start --> finish_node"
    );
}

#[tokio::test]
async fn offline_workflow_diff_preserves_domain_change_categories() {
    // Arrange
    let base = format!(
        "{}/tests/fixtures/local-workflow.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let target = format!(
        "{}/tests/fixtures/diff-target.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--config",
        "/tmp/flektor-cli-test-no-config.yaml",
        "--output",
        "json",
        "workflow",
        "diff",
        base.as_str(),
        target.as_str(),
    ])
    .test_expect("parse");

    // Act
    let output = execute_with_color(cli, false).await.test_expect("diff");

    // Assert
    let difference = versioned_data(&output);
    assert_eq!(difference["schemaVersion"], "1");
    assert_eq!(difference["truncated"], false);
    assert_eq!(difference["diff"]["changed"], true);
    assert!(
        difference["diff"]["changes"]
            .as_array()
            .is_some_and(|changes| {
                !changes.is_empty()
                    && changes.iter().all(|change| {
                        change.get("type").is_some() && change.get("compatibility").is_some()
                    })
            })
    );
    assert!(difference["diff"].get("risk").is_none());
}

#[tokio::test]
async fn offline_workflow_diff_matches_supported_shared_comparison_fixtures() {
    let corpus: serde_json::Value = serde_json::from_str(include_str!(
        "../../../contracts/1.0.0/fixtures/authoring-definition-diff.json"
    ))
    .expect("definition comparison corpus");
    let temporary_root = EnvTempDir().join(format!(
        "flektor-cli-authoring-diff-{}",
        uuid::Uuid::new_v4()
    ));
    FsCreateDirAll(&temporary_root).expect("create temporary fixture directory");
    let mut checked = 0usize;

    for (index, fixture) in corpus["cases"]
        .as_array()
        .expect("fixture cases")
        .iter()
        .enumerate()
    {
        let options = &fixture["options"];
        if options.get("sensitivePaths").is_some()
            || options.get("maxChanges").is_some()
            || options["detectRenames"] == false
        {
            continue;
        }
        let base = serde_json::to_vec(&fixture["base"]).expect("serialize base document");
        let target = serde_json::to_vec(&fixture["target"]).expect("serialize target document");
        let base_path = temporary_root.join(format!("base-{index}.json"));
        let target_path = temporary_root.join(format!("target-{index}.json"));
        FsWrite(&base_path, base).expect("write base fixture");
        FsWrite(&target_path, target).expect("write target fixture");

        let mut arguments = vec![
            "flektorctl".to_owned(),
            "--organization".to_owned(),
            "test-org".to_owned(),
            "--config".to_owned(),
            "/tmp/flektor-cli-test-no-config.yaml".to_owned(),
            "--output".to_owned(),
            "json".to_owned(),
            "workflow".to_owned(),
            "diff".to_owned(),
        ];
        if options["includeValues"] == true {
            arguments.push("--include-values".to_owned());
        }
        arguments.push(base_path.to_str().expect("temporary base path").to_owned());
        arguments.push(
            target_path
                .to_str()
                .expect("temporary target path")
                .to_owned(),
        );
        let cli = Cli::try_parse_from(arguments).test_expect("parse comparison fixture");
        let output = execute_with_color(cli, false)
            .await
            .test_expect("compare shared fixture");
        let actual = versioned_data(&output);
        assert_eq!(actual, fixture["expected"], "fixture {}", fixture["id"]);
        checked += 1;
    }

    FsRemoveDirAll(&temporary_root).expect("remove temporary fixture directory");
    assert_eq!(checked, 10);
}

#[tokio::test]
async fn snapshot_verify_accepts_a_valid_materialized_snapshot_reference() {
    // Arrange
    let path = fixture_path("replay-export.json");

    // Act
    let output = execute_with_color(
        Cli::try_parse_from([
            "flektorctl",
            "--output",
            "json",
            "snapshot",
            "verify",
            path.to_str().test_expect("snapshot path"),
        ])
        .test_expect("verify args"),
        false,
    )
    .await
    .test_expect("verification");

    // Assert
    let output = versioned_data(&output);
    assert_eq!(output["kind"], "replay");
    assert_eq!(output["valid"], true);
}

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

#[tokio::test]
async fn reset_preview_maps_sequence_and_exposes_commit_metadata() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "execution",
        "reset",
        "execution-1",
        "--up-to-sequence",
        "12",
        "--dry-run",
        "--output",
        "json",
    ])
    .test_expect("parse");
    let output = execute_with_color(cli, false).await.test_expect("preview");
    let output = versioned_data(&output);
    let previews = host.previews.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(previews.len(), 1);
    assert_eq!(previews[0].up_to_sequence, 12);
    assert_eq!(
        previews[0].execution.as_ref().unwrap().execution_id,
        "execution-1"
    );
    assert_eq!(output["previewDigest"], "sha256:preview");
    assert_eq!(output["previewExpiresAt"], "2030-01-01T00:00:00Z");
    server.abort();
}

#[tokio::test]
async fn reset_commit_forwards_preview_token_and_command_metadata() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "execution",
        "reset",
        "execution-1",
        "--up-to-sequence",
        "12",
        "--preview-digest",
        "sha256:preview",
        "--preview-expires-at",
        "2030-01-01T00:00:00Z",
        "--expected-revision",
        "17",
        "--reason",
        "operator reset",
        "--command-id",
        "reset-command",
        "--output",
        "json",
    ])
    .test_expect("parse");

    execute_with_color(cli, false)
        .await
        .test_expect("reset commit");
    let requests = host.resets.lock().unwrap_or_else(PoisonError::into_inner);

    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].execution.as_ref().unwrap().execution_id,
        "execution-1"
    );
    assert_eq!(requests[0].up_to_sequence, 12);
    assert_eq!(requests[0].preview_digest, "sha256:preview");
    assert_eq!(requests[0].preview_expires_at, "2030-01-01T00:00:00Z");
    assert_eq!(requests[0].command_id, "reset-command");
    assert_eq!(requests[0].expected_revision, 17);
    assert_eq!(requests[0].reason, "operator reset");
    server.abort();
}

#[tokio::test]
async fn restart_preview_and_commit_map_definition_and_derive_fields() {
    let (endpoint, host, server) = server().await;
    let preview_cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "execution",
        "restart-as-new",
        "execution-1",
        "--dry-run",
        "--up-to-sequence",
        "14",
        "--target-definition",
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/local-workflow.json"
        ),
        "--target-version",
        "2.0.0",
        "--output",
        "json",
    ])
    .test_expect("parse preview");
    execute_with_color(preview_cli, false)
        .await
        .test_expect("restart preview");

    let commit_cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "execution",
        "restart-as-new",
        "execution-1",
        "--state-key",
        "order",
        "--invocation-output",
        "charge",
        "--promise-view",
        "payment",
        "--expected-revision",
        "18",
        "--reason",
        "new definition rollout",
        "--command-id",
        "restart-command",
        "--output",
        "json",
    ])
    .test_expect("parse commit");
    execute_with_color(commit_cli, false)
        .await
        .test_expect("restart commit");

    let previews = host.previews.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(previews.len(), 1);
    assert_eq!(previews[0].up_to_sequence, 14);
    assert_eq!(previews[0].target_version, "2.0.0");
    assert!(!previews[0].target_definition_json.is_empty());
    let restarts = host.restarts.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(restarts.len(), 1);
    assert_eq!(restarts[0].command_id, "restart-command");
    assert_eq!(restarts[0].expected_revision, 18);
    assert_eq!(restarts[0].reason, "new definition rollout");
    assert_eq!(restarts[0].derive.as_ref().unwrap().state_keys, ["order"]);
    assert_eq!(
        restarts[0].derive.as_ref().unwrap().invocation_outputs,
        ["charge"]
    );
    assert_eq!(
        restarts[0].derive.as_ref().unwrap().promise_views,
        ["payment"]
    );
    server.abort();
}

#[tokio::test]
async fn signal_maps_wait_node_and_json_payload() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "execution",
        "signal",
        "execution-1",
        "--node",
        "wait-payment",
        "--payload",
        r#"{"paid":true}"#,
        "--expected-revision",
        "5",
        "--reason",
        "payment received",
        "--command-id",
        "signal-command",
    ])
    .test_expect("parse");

    execute_with_color(cli, false)
        .await
        .test_expect("signal wait");
    let controls = host.controls.lock().unwrap_or_else(PoisonError::into_inner);

    assert_eq!(controls.len(), 1);
    assert_eq!(controls[0].command_id, "signal-command");
    assert_eq!(controls[0].expected_revision, 5);
    assert_eq!(controls[0].reason, "payment received");
    assert!(matches!(
        &controls[0].action,
        RemoteControlAction::WakeWait { node, payload }
            if node == "wait-payment" && payload.get("paid") == Some(&serde_json::Value::Bool(true))
    ));
    server.abort();
}

#[tokio::test]
async fn export_replay_decodes_the_response_and_honors_output_path() {
    let (endpoint, _host, server) = server().await;
    let output_path = env::temp_dir().join(format!("flektor-replay-{}.json", uuid::Uuid::new_v4()));
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "execution",
        "export-replay",
        "execution-1",
        "--out",
        output_path.to_str().test_expect("path is UTF-8"),
        "--output",
        "json",
    ])
    .test_expect("parse");

    let rendered = execute_with_color(cli, false)
        .await
        .test_expect("export replay");
    let written: serde_json::Value =
        serde_json::from_slice(&FsRead(&output_path).test_expect("replay output"))
            .test_expect("replay JSON");

    assert_eq!(written["replay"], serde_json::json!({}));
    assert_eq!(written["historyComplete"], true);
    assert!(rendered.contains("historyComplete"));
    FsRemoveFile(output_path).test_expect("remove replay output");
    server.abort();
}

#[tokio::test]
async fn breakpoint_resume_maps_node_mode_and_revision() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "execution",
        "breakpoint",
        "resume",
        "execution-1",
        "--node",
        "ship",
        "--mode",
        "prefix",
        "--expected-revision",
        "9",
        "--command-id",
        "breakpoint-command",
    ])
    .test_expect("parse");

    execute_with_color(cli, false)
        .await
        .test_expect("resume breakpoint");
    let controls = host.controls.lock().unwrap_or_else(PoisonError::into_inner);

    assert_eq!(controls.len(), 1);
    assert_eq!(controls[0].command_id, "breakpoint-command");
    assert_eq!(controls[0].expected_revision, 9);
    assert!(matches!(
        &controls[0].action,
        RemoteControlAction::ResumeFromBreakpoint {
            node,
            mode: BreakpointResumeMode::Prefix
        } if node == "ship"
    ));
    server.abort();
}

#[tokio::test]
async fn publish_event_maps_identity_payload_and_time() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "execution",
        "publish-event",
        "--event-id",
        "event-fixed",
        "--event-name",
        "payment.received",
        "--correlation-key",
        "order-1",
        "--payload",
        r#"{"paid":true}"#,
        "--occurred-at",
        "2026-09-12T12:00:00Z",
    ])
    .test_expect("parse");

    execute_with_color(cli, false)
        .await
        .test_expect("publish event");
    let requests = host
        .published_events
        .lock()
        .unwrap_or_else(PoisonError::into_inner);

    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].event_id, "event-fixed");
    assert_eq!(requests[0].event_name, "payment.received");
    assert_eq!(requests[0].correlation_key, "order-1");
    assert_eq!(requests[0].payload_json, br#"{"paid":true}"#);
    assert_eq!(requests[0].occurred_at, "2026-09-12T12:00:00Z");
    server.abort();
}

#[tokio::test]
async fn pending_gate_commands_preserve_revision_and_idempotency_fields() {
    let (endpoint, host, server) = server().await;
    for args in [
        vec![
            "flektorctl",
            "--organization",
            "test-org",
            "--endpoint",
            &endpoint,
            "--token",
            "test-token",
            "execution",
            "pending",
            "status",
            "execution-1",
        ],
        vec![
            "flektorctl",
            "--organization",
            "test-org",
            "--endpoint",
            &endpoint,
            "--token",
            "test-token",
            "execution",
            "pending",
            "hold",
            "execution-1",
            "--gate-id",
            "gate-1",
            "--reason",
            "incident response",
            "--expected-revision",
            "8",
            "--idempotency-key",
            "hold-key",
        ],
        vec![
            "flektorctl",
            "--organization",
            "test-org",
            "--endpoint",
            &endpoint,
            "--token",
            "test-token",
            "execution",
            "pending",
            "release",
            "execution-1",
            "--gate-id",
            "gate-1",
            "--expected-revision",
            "9",
            "--idempotency-key",
            "release-key",
        ],
    ] {
        let cli = Cli::try_parse_from(args).test_expect("parse");
        execute_with_color(cli, false)
            .await
            .test_expect("pending operation");
    }

    let statuses = host
        .pending_status_requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(statuses.len(), 1);
    assert_eq!(statuses[0].0.namespace, "default");
    assert_eq!(statuses[0].1.execution_id, "execution-1");
    let holds = host
        .pending_holds
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].gate_id, "gate-1");
    assert_eq!(holds[0].reason, "incident response");
    assert_eq!(holds[0].expected_revision, 8);
    assert_eq!(holds[0].idempotency_key, "hold-key");
    let releases = host
        .pending_releases
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(releases.len(), 1);
    assert_eq!(releases[0].gate_id, "gate-1");
    assert_eq!(releases[0].expected_revision, 9);
    assert_eq!(releases[0].idempotency_key, "release-key");
    server.abort();
}

#[tokio::test]
async fn node_test_maps_all_input_documents_and_execution_options() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "execution",
        "node-test",
        "--draft-id",
        "draft-1",
        "--node-id",
        "charge",
        "--event",
        r#"{"orderId":"o-1"}"#,
        "--node-context",
        r#"{"tenant":"t-1"}"#,
        "--config-override",
        r#"{"retry":2}"#,
        "--variables",
        r#"{"region":"west"}"#,
        "--upstream-outputs",
        r#"{"lookup":{"ok":true}}"#,
        "--timeout-ms",
        "45000",
        "--use-node-policy",
        "--expected-revision",
        "13",
    ])
    .test_expect("parse");

    execute_with_color(cli, false)
        .await
        .test_expect("start node test");
    let requests = host
        .node_tests
        .lock()
        .unwrap_or_else(PoisonError::into_inner);

    assert_eq!(requests.len(), 1);
    assert!(!requests[0].request_id.is_empty());
    assert_eq!(requests[0].draft_id, "draft-1");
    assert_eq!(requests[0].expected_revision, 13);
    assert_eq!(requests[0].node_id, "charge");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&requests[0].event_json).unwrap(),
        serde_json::json!({"orderId": "o-1"})
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&requests[0].context_json).unwrap(),
        serde_json::json!({"tenant": "t-1"})
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&requests[0].config_override_json).unwrap(),
        serde_json::json!({"retry": 2})
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&requests[0].variables_json).unwrap(),
        serde_json::json!({"region": "west"})
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&requests[0].upstream_outputs_json).unwrap(),
        serde_json::json!({"lookup": {"ok": true}})
    );
    assert_eq!(requests[0].timeout_ms, 45_000);
    assert!(requests[0].use_node_policy);
    server.abort();
}

#[tokio::test]
async fn watch_json_output_is_ndjson() {
    let (endpoint, _host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "execution",
        "watch",
        "execution-1",
        "--output",
        "json",
    ])
    .test_expect("parse");
    let output = execute_with_color(cli, false).await.test_expect("watch");
    assert_eq!(output.lines().count(), 1);
    let event: serde_json::Value = serde_json::from_str(&output).test_expect("NDJSON event");
    assert_eq!(event["command"], "execution watch");
    assert_eq!(event["data"]["cursor"], 1);
    server.abort();
}

#[tokio::test]
async fn get_maps_the_execution_reference_to_get_execution() {
    let (endpoint, _host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "get",
        "execution",
        "execution-1",
        "--output",
        "json",
    ])
    .test_expect("parse");

    let rendered = execute_with_color(cli, false).await.test_expect("get");

    assert!(rendered.contains("executionId"));
    assert!(rendered.contains("execution-1"));
    server.abort();
}

#[tokio::test]
async fn remote_run_maps_definition_input_and_follows_the_watch_stream() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "run",
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/local-workflow.json"
        ),
        "--input",
        "{\"value\":7}",
        "--output",
        "jsonpath=$.execution.execution.executionId",
    ])
    .test_expect("parse");

    let rendered = execute_with_color(cli, false).await.test_expect("run");
    let starts = host.starts.lock().unwrap_or_else(PoisonError::into_inner);

    assert_eq!(rendered, "\"execution-1\"");
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].input_json, br#"{"value":7}"#);
    assert!(!starts[0].workflow_json.is_empty());
    server.abort();
}

#[tokio::test]
async fn register_maps_the_definition_to_register_graph_workflow() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "register",
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/local-workflow.json"
        ),
        "--output",
        "json",
    ])
    .test_expect("parse");

    let rendered = execute_with_color(cli, false).await.test_expect("register");
    let registrations = host
        .registrations
        .lock()
        .unwrap_or_else(PoisonError::into_inner);

    assert!(rendered.contains("flektorctl-local"));
    assert_eq!(registrations.len(), 1);
    assert_eq!(registrations[0].workflow_id, "flektorctl-local");
    assert_eq!(registrations[0].workflow_version, "1.0.0");
    assert!(!registrations[0].digest.is_empty());
    server.abort();
}

#[tokio::test]
#[cfg(feature = "code")]
async fn register_code_reads_root_manifest_identity() {
    let (endpoint, host, server) = server().await;
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "test-org",
        "--endpoint",
        &endpoint,
        "--token",
        "test-token",
        "register",
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/code-manifest.json"
        ),
        "--kind",
        "code",
        "--output",
        "json",
    ])
    .test_expect("parse");

    execute_with_color(cli, false).await.test_expect("register");
    let registrations = host
        .code_registrations
        .lock()
        .unwrap_or_else(PoisonError::into_inner);

    assert_eq!(registrations.len(), 1);
    assert_eq!(registrations[0].workflow_id, "code-workflow");
    assert_eq!(registrations[0].workflow_version, "2.0.0");
    assert!(!registrations[0].manifest_json.is_empty());
    server.abort();
}

#[test]
fn local_run_bootstraps_a_child_and_reaps_it_after_following_the_result() {
    let data_dir = env::temp_dir().join(format!(
        "flektor-cli-local-run-{}-{}",
        ProcessId(),
        TimeSystemTime::now()
            .duration_since(TimeUNIXEPOCH)
            .test_expect("system clock")
            .as_nanos()
    ));
    let output = Command::new(env!("CARGO_BIN_EXE_flektorctl"))
        .arg("--organization")
        .arg("test-org")
        .arg("run")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/local-workflow.json"
        ))
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--output")
        .arg("jsonpath=$.status")
        .output()
        .test_expect("run flektorctl");
    let _ = FsRemoveDirAll(&data_dir);

    assert!(output.status.success(), "stderr: {:?}", output.stderr);
    assert_eq!(output.stdout, b"\"succeeded\"\n");
}

#[test]
fn local_run_without_data_dir_is_ephemeral_and_does_not_create_local_data() {
    let working_dir = env::temp_dir().join(format!(
        "flektor-cli-ephemeral-run-{}-{}",
        ProcessId(),
        TimeSystemTime::now()
            .duration_since(TimeUNIXEPOCH)
            .test_expect("system clock")
            .as_nanos()
    ));
    FsCreateDirAll(&working_dir).test_expect("temporary working directory");
    let output = Command::new(env!("CARGO_BIN_EXE_flektorctl"))
        .arg("--organization")
        .arg("test-org")
        .arg("run")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/local-workflow.json"
        ))
        .arg("--output")
        .arg("jsonpath=$.status")
        .current_dir(&working_dir)
        .output()
        .test_expect("run flektorctl");

    assert!(output.status.success(), "stderr: {:?}", output.stderr);
    assert_eq!(output.stdout, b"\"succeeded\"\n");
    assert!(!working_dir.join(".flektor").exists());
    FsRemoveDirAll(working_dir).test_expect("remove temporary working directory");
}
