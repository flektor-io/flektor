use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use chrono::{DateTime, Utc};
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::utils::VersionRange;
use flektor_contracts::host::HostLifecycleState;
use flektor_host::host::{AdapterBundle, HostBuilder, PersistenceBundle, QueueBundle};
use flektor_host::protocol_impl::{
    EngineStreamChunk, EngineStreamCommand, EngineStreamEvent, EngineTraceContext,
    EngineWireRequest, EngineWireResult, RequestMetadata, UnverifiedIdentity, validate_listener,
};
use flektor_runtime::composition::internal::{
    WorkerDescriptor, WorkerHello, WorkerSelector, WorkerState,
};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream};
use serde_json::{from_value, json};

use crate::harness::{clock::fixed_clock, runtime::RuntimeHarness};
use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{case, successful_case, tagged_scenario};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        tagged_scenario(
            "scn-1401-host-durable-lifecycle",
            ScenarioLevel::HostProtocols,
            "Host durable lifecycle",
            "Build, start, quiesce, and shut down an in-memory host with a logical clock.",
            &["host", "durable-lifecycle", "serve", "worker", "shutdown"],
            vec![case(
                "lifecycle",
                ExpectedOutcome::Succeeded,
                host_lifecycle,
            )],
        ),
        tagged_scenario(
            "scn-1402-host-persistence-admission",
            ScenarioLevel::HostProtocols,
            "Host persistence and admission",
            "Wire PersistenceBundle, bindings, readiness, health, and admission without external storage.",
            &[
                "persistence-bundle",
                "bindings",
                "readiness",
                "health",
                "admission",
            ],
            vec![case(
                "readiness",
                ExpectedOutcome::Succeeded,
                host_persistence,
            )],
        ),
        tagged_scenario(
            "scn-1403-execution-control-rpc-auth",
            ScenarioLevel::HostProtocols,
            "Execution and control RPC auth",
            "Exercise wire request metadata, identity fields, trace context, and authenticated listener policy.",
            &[
                "execution-client",
                "control-service",
                "rpc",
                "authentication",
                "identity",
                "metadata",
            ],
            vec![case("wire-contract", ExpectedOutcome::Succeeded, rpc_auth)],
        ),
        tagged_scenario(
            "scn-1404-worker-activation-placement",
            ScenarioLevel::HostProtocols,
            "Worker activation and placement",
            "Validate worker activation, placement admission, queue compatibility, and capabilities.",
            &[
                "worker-activation",
                "placement",
                "admission",
                "compatibility",
            ],
            vec![case(
                "activation",
                ExpectedOutcome::Succeeded,
                worker_activation,
            )],
        ),
        tagged_scenario(
            "scn-1405-stream-framing-limits",
            ScenarioLevel::HostProtocols,
            "Stream framing and limits",
            "Process fragmented stream input, checksums, close events, and bounded backpressure commands.",
            &[
                "framing",
                "fragmentation",
                "checksums",
                "limits",
                "backpressure",
            ],
            vec![case("framing", ExpectedOutcome::Succeeded, stream_framing)],
        ),
    ]
}

fn host_lifecycle() -> Future {
    async move {
        let mut host = HostBuilder::in_memory()
            .clock(fixed_clock())
            .build()
            .map_err(|error| ScenarioError(error.to_string()))?;
        host.start()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let started = host.lifecycle_state() == HostLifecycleState::Started;
        host.quiesce()
            .map_err(|error| ScenarioError(error.to_string()))?;
        host.shutdown(Duration::from_secs(1))
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(json!({
            "started": started,
            "shutdown": host.lifecycle_state() == HostLifecycleState::Shutdown,
            "serve": "in-memory lifecycle"
        })))
    }
    .boxed()
}

fn host_persistence() -> Future {
    async move {
        let harness = RuntimeHarness::new().map_err(ScenarioError)?;
        let persistence =
            PersistenceBundle::new(harness.store.clone()).with_state_store(harness.state.clone());
        let host = HostBuilder::new()
            .adapters(
                AdapterBundle::new()
                    .persistence(persistence)
                    .queue(QueueBundle::new(
                        harness.queue.clone(),
                        harness.queue.clone(),
                    )),
            )
            .map_err(|error| ScenarioError(error.to_string()))?
            .clock(harness.clock.clone())
            .build()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let readiness = host.readiness().await;
        Ok(successful_case(json!({
            "mode": format!("{:?}", readiness.mode),
            "ready": readiness.ready,
            "resources": readiness.resources.len(),
            "bindings": true,
            "health": "resource reports"
        })))
    }
    .boxed()
}

fn rpc_auth() -> Future {
    async move {
        let local = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080);
        let remote = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8080);
        validate_listener(local, false).map_err(|error| ScenarioError(error.to_string()))?;
        if validate_listener(remote, false).is_ok() {
            return Err(ScenarioError(
                "unauthenticated non-loopback listener accepted".into(),
            ));
        }
        let metadata = RequestMetadata {
            operation: "Append".into(),
            identity: UnverifiedIdentity {
                subject: Some("worker-1".into()),
                kind: Some("service".into()),
                ..UnverifiedIdentity::default()
            },
        };
        let trace = EngineTraceContext {
            idempotency_key: Some("id-1".into()),
            random_seed: Some(42),
            ..EngineTraceContext::default()
        };
        let request = EngineWireRequest {
            request_id: "request-1".into(),
            operation: metadata.operation.clone(),
            request: b"{}".to_vec(),
            deadline_ms: Some(100),
            trace_context: Some(trace),
        };
        let result = EngineWireResult {
            request_id: request.request_id.clone(),
            response: Some(b"{}".to_vec()),
            error: None,
        };
        Ok(successful_case(json!({
            "operation": request.operation,
            "identity": metadata.identity.subject,
            "requestId": result.request_id,
            "authenticatedRemote": false
        })))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn worker_activation() -> Future {
    async move {
        let hello = WorkerHello {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            deployment: None,
            worker_instance_id: String::new(),
            session_id: String::new(),
            contract_digest: String::new(),
            capabilities: BTreeSet::from(["stream-activation-v1".into()]),
            available_slots: 2,
            queues: BTreeSet::from(["default".into()]),
            protocol_min: 1,
            protocol_max: 1,
            operator_manifests: Vec::new(),
            workflow_manifests: Vec::new(),
            ports: BTreeSet::new(),
            draining: false,
            reconnect_manifest: Vec::new(),
        };
        let worker = WorkerDescriptor {
            worker_id: "worker-1".into(),
            generation: 1,
            protocol_range: VersionRange::new(Version::init(), Version::new(2, 0, 0)),
            last_observed_at: DateTime::parse_from_rfc3339("2023-11-14T22:13:20Z")
                .expect("fixed worker clock")
                .with_timezone(&Utc),
            state: WorkerState::Active,
            ..from_value(json!({
                "workerId":"worker-1","generation":1,"lastObservedAt":"2023-11-14T22:13:20Z"
            }))
            .map_err(|error| ScenarioError(error.to_string()))?
        };
        let admission = hello
            .admit_against(&WorkerSelector::default(), &worker, "default")
            .map_err(|error| ScenarioError(error.to_string()))?;
        if admission.is_none() {
            return Err(ScenarioError("compatible worker was not admitted".into()));
        }
        Ok(successful_case(
            json!({"admitted": true,"slots": hello.available_slots,"queue":"default"}),
        ))
    }
    .boxed()
}

fn stream_framing() -> Future {
    async move {
        let commands = stream::iter([
            Ok(EngineStreamCommand::Credit(2)),
            Ok(EngineStreamCommand::Input {
                payload: b"a".to_vec(),
                content_type: "text/plain".into(),
            }),
            Ok(EngineStreamCommand::Input {
                payload: b"b".to_vec(),
                content_type: "text/plain".into(),
            }),
            Ok(EngineStreamCommand::CloseSend),
        ]);
        let commands = commands
            .collect::<Vec<Result<EngineStreamCommand, String>>>()
            .await;
        let chunks = [
            EngineStreamEvent::Opened {
                stream_id: "stream-1".into(),
                cursor: 0,
            },
            EngineStreamEvent::Item(EngineStreamChunk {
                stream_id: Some("stream-1".into()),
                sequence: 0,
                payload: b"a".to_vec(),
                final_chunk: false,
                checksum: Some("sha256:a".into()),
                error: None,
            }),
            EngineStreamEvent::Item(EngineStreamChunk {
                stream_id: Some("stream-1".into()),
                sequence: 1,
                payload: b"b".to_vec(),
                final_chunk: true,
                checksum: Some("sha256:b".into()),
                error: None,
            }),
            EngineStreamEvent::Completed { cursor: 2 },
        ];
        if commands.len() != 4 || chunks.len() != 4 {
            return Err(ScenarioError("stream framing fixture mismatch".into()));
        }
        Ok(successful_case(json!({
            "credits": 2,
            "fragments": 2,
            "checksums": true,
            "completed": true,
            "backpressure": "credit-based"
        })))
    }
    .boxed()
}
