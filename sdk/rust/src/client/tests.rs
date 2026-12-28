#[cfg(test)]
mod tests {
    #[cfg(feature = "protocol")]
    use crate::WorkflowRef;
    #[cfg(feature = "runtime")]
    use crate::adapters::engine_membership::InMemoryEngineMembership;
    #[cfg(feature = "protocol")]
    use crate::client;
    #[cfg(feature = "protocol")]
    use crate::client::HostOptions;
    #[cfg(feature = "runtime")]
    use crate::client::SessionTransport;
    #[cfg(feature = "protocol")]
    use crate::client::node_test::node_test_result_from_terminal;
    #[cfg(feature = "protocol")]
    use crate::client::{
        AppState, ControlReceipt, ExecutionEventOptions, ExecutionHandle, ExecutionRef,
        ExecutionResult, ExecutionStatus, ExecutionSummary, ResponseLimits, RuntimeProfileSelector,
        Scope, StartRequest, TerminalResult, TerminalResultTask, TimelinePage,
        contextual_json_error, http_status_error, parse_terminal_error_envelope,
        parse_terminal_trace, publish_event_request, require_terminal_status, snapshot_from_value,
        start_execution_payload, with_method_scope,
    };
    #[cfg(feature = "runtime")]
    use crate::client::{Flektor, StartOptions};
    use crate::client::{FlektorConnection, FlektorConnectionError};
    #[cfg(feature = "protocol")]
    use crate::client::{FlektorError, FlektorTransportError, MAX_EVENT_FRAME_BYTES};
    #[cfg(feature = "runtime")]
    use crate::host::HostComposition;
    #[cfg(feature = "protocol")]
    use crate::runtime::{RegistryEviction, WorkflowRegistryLimits};
    #[cfg(feature = "protocol")]
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    #[cfg(feature = "protocol")]
    use flektor_contracts::domain::error::{CoreError, ErrorPhase, FlektorError as DomainError};
    #[cfg(feature = "protocol")]
    use flektor_contracts::domain::state::FeatureDecisionSnapshot;
    #[cfg(feature = "runtime")]
    use flektor_contracts::ports::{
        EngineMembershipConfig, EngineMembershipPort, PersistenceCapabilities,
    };
    #[cfg(feature = "runtime")]
    use flektor_host::host::{AdapterBundle, PersistenceBundle, QueueBundle};
    #[cfg(feature = "runtime")]
    use flektor_runtime::execution::SystemClock;
    #[cfg(feature = "runtime")]
    use flektor_runtime::local::volatile::{
        VolatileExecutionStore, VolatileJobQueue, VolatileStateStore,
    };
    #[cfg(feature = "protocol")]
    use futures::{StreamExt, pin_mut};
    #[cfg(feature = "protocol")]
    use serde_json::{Value, from_value, json};
    #[cfg(feature = "protocol")]
    use std::error::Error;
    #[cfg(feature = "protocol")]
    use std::io::{Read, Write};
    #[cfg(feature = "protocol")]
    use std::net::TcpListener;
    #[cfg(feature = "runtime")]
    use tokio::time::timeout as TimeTimeout;

    #[cfg(feature = "protocol")]
    #[test]
    fn engine_service_requests_do_not_receive_a_control_scope() {
        let scope = Scope::new("test-org", "billing", "production");
        for method in [
            "/flektor.engine.v1.EngineService/Negotiate",
            "/flektor.engine.v1.EngineService/Capabilities",
            "/flektor.engine.v1.EngineService/Health",
        ] {
            let request = with_method_scope(method, json!({}), &scope);
            assert!(request.get("scope").is_none());
        }

        let request = with_method_scope(
            "/flektor.control.v1.ControlService/ListExecutions",
            json!({}),
            &scope,
        );
        assert_eq!(request["scope"]["organization"], "test-org");
        assert_eq!(request["scope"]["project"], "billing");
        assert_eq!(request["scope"]["environment"], "production");
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn publish_event_encodes_json_payload_as_proto3_bytes() {
        let scope = Scope::new("test-org", "billing", "production");
        let request = publish_event_request(
            json!({
                "eventName": "order.updated",
                "payloadJson": {"released": true}
            }),
            &scope,
        )
        .expect("publish request serializes");

        let payload = STANDARD
            .decode(request["payloadJson"].as_str().expect("base64 JSON bytes"))
            .expect("base64 payload decodes");
        let decoded =
            serde_json::from_slice::<serde_json::Value>(&payload).expect("payload contains JSON");

        assert_eq!(decoded, json!({"released": true}));
        assert_eq!(
            request["scope"],
            json!({"organization":"test-org","project":"billing","environment":"production"})
        );
    }

    #[cfg(feature = "protocol")]
    use std::sync::Arc;
    #[cfg(feature = "protocol")]
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[cfg(feature = "protocol")]
    #[test]
    fn protobuf_integer_fields_accept_json_numbers_and_strings() {
        // Arrange
        let string_receipt = json!({
            "commandId": "command-1",
            "status": "accepted",
            "appliedRevision": "8",
        });
        let numeric_timeline = json!({
            "entries": [],
            "nextPageToken": "",
            "availableFrom": 1,
        });

        // Act
        let receipt = from_value::<ControlReceipt>(string_receipt)
            .expect("protobuf int64 string should decode");
        let timeline =
            from_value::<TimelinePage>(numeric_timeline).expect("JSON integer should decode");

        // Assert
        assert_eq!(receipt.applied_revision, 8);
        assert_eq!(timeline.available_from, 1);
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn execution_snapshot_decodes_definition_and_runtime_profile_pins() {
        // Arrange
        let detail = json!({
            "summary": {
                "workflowId": "orders",
                "workflowVersion": "2.0.0",
                "status": "running",
                "revision": 7,
                "generation": 1,
                "startedAt": "2026-10-17T00:00:00Z",
                "finishedAt": "",
                "updatedAt": "2026-10-17T00:00:00Z"
            },
            "definition": {
                "scope": "commerce/staging",
                "definitionId": "orders",
                "version": "2.0.0",
                "digest": "sha256:definition",
                "versionTag": "stable"
            },
            "runtimeProfile": {
                "profileId": "payments",
                "version": 3,
                "scope": "commerce/staging",
                "fingerprint": "sha256:profile",
                "configFingerprint": "sha256:config",
                "secretTargets": ["payments/token"],
                "resolvedAt": "2026-10-17T00:00:00Z"
            }
        });

        // Act
        let snapshot = snapshot_from_value(detail, ExecutionRef::new("exec-1", "run-1"))
            .expect("valid execution detail");

        // Assert
        assert_eq!(
            snapshot.definition.expect("definition pin").version,
            "2.0.0"
        );
        assert_eq!(
            snapshot
                .runtime_profile
                .expect("profile pin")
                .secret_targets,
            ["payments/token"]
        );
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn terminal_result_decodes_protobuf_json_and_normalizes_status() {
        // Arrange
        let response = json!({
            "status": "SUCCEEDED",
            "resultJson": STANDARD.encode(br#"{"accepted":true}"#),
        });

        // Act
        let terminal = TerminalResult::from_response(&response).expect("valid terminal response");

        // Assert
        assert_eq!(terminal.status, "succeeded");
        assert_eq!(terminal.output, Some(json!({"accepted": true})));
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn terminal_result_rejects_malformed_protobuf_json() {
        // Arrange
        let response = json!({
            "status": "SUCCEEDED",
            "resultJson": "not-base64!",
        });

        // Act
        let error = TerminalResult::from_response(&response)
            .expect_err("malformed result bytes must be rejected");

        // Assert
        assert_eq!(
            error.to_envelope().code_str(),
            "EXECUTION_RESULT_DECODE_FAILED"
        );
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn terminal_result_treats_empty_protobuf_bytes_as_missing_output() {
        // Arrange
        let response = json!({
            "status": "FAILED",
            "resultJson": "",
        });

        // Act
        let terminal = TerminalResult::from_response(&response).expect("valid failed result");

        // Assert
        assert_eq!(terminal.status, "failed");
        assert_eq!(terminal.output, None);
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn missing_execution_identity_uses_the_stable_error_code() {
        // Arrange
        let error = FlektorError::execution_id_missing();

        // Act
        let envelope = error.to_envelope();

        // Assert
        assert_eq!(envelope.code_str(), "EXECUTION_ID_MISSING");
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn unavailable_required_capability_uses_the_contract_error_code() {
        // Arrange
        let error = FlektorError::contract_incompatible();

        // Act
        let envelope = error.to_envelope();

        // Assert
        assert_eq!(envelope.code_str(), "CONTRACT_INCOMPATIBLE");
    }
    #[cfg(feature = "protocol")]
    use std::thread;
    use std::time::Duration;

    #[cfg(feature = "protocol")]
    #[tokio::test]
    async fn refused_connection_is_retried_until_the_listener_accepts() {
        // Arrange
        let reserved = TcpListener::bind("127.0.0.1:0").expect("reserve a local port");
        let address = reserved.local_addr().expect("reserved address");
        drop(reserved);
        let http = client::test_http_client();
        let state = AppState::new(
            http.clone(),
            http.clone(),
            format!("http://{address}"),
            None,
            ResponseLimits::default(),
        );
        let request = http
            .post(format!("http://{address}/retried"))
            .body("payload");
        let response = state.send(request);
        pin_mut!(response);

        // Act
        let refused = TimeTimeout(Duration::from_millis(20), &mut response).await;
        let listener = TcpListener::bind(address).expect("bind the reserved port");
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().expect("accept the retried request");
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            while !request.ends_with(b"payload") {
                let read = socket.read(&mut buffer).expect("read the retried request");
                assert_ne!(read, 0, "the client closed before sending the body");
                request.extend_from_slice(&buffer[..read]);
            }
            socket
                .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                .expect("answer the retried request");
            String::from_utf8_lossy(&request).into_owned()
        });
        let response = response.await;

        // Assert
        assert!(refused.is_err(), "the refusal must not end the request");
        assert_eq!(
            response.expect("the retried request succeeds").status(),
            reqwest::StatusCode::NO_CONTENT
        );
        let request = server.join().expect("fixture thread");
        assert!(request.starts_with("POST /retried"));
    }

    #[cfg(feature = "protocol")]
    #[tokio::test]
    async fn refused_connection_reports_the_error_after_the_last_retry() {
        // Arrange
        let reserved = TcpListener::bind("127.0.0.1:0").expect("reserve a local port");
        let address = reserved.local_addr().expect("reserved address");
        drop(reserved);
        let http = client::test_http_client();
        let state = AppState::new(
            http.clone(),
            http.clone(),
            format!("http://{address}"),
            None,
            ResponseLimits::default(),
        );

        // Act
        let response = state.send(http.get(format!("http://{address}/"))).await;

        // Assert
        assert!(response.expect_err("nothing listens").is_connect());
    }

    #[cfg(feature = "protocol")]
    #[tokio::test]
    async fn events_deliver_the_initial_snapshot_and_the_host_error_code() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind local SSE fixture");
        let endpoint = format!("http://{}", listener.local_addr().expect("fixture address"));
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().expect("accept watch request");
            let mut request = [0_u8; 4096];
            let _ = socket.read(&mut request).expect("read watch headers");
            let envelope = serde_json::to_string(&DomainError::from_core(
                &CoreError::HistoryNotRetained {
                    operation: "ListTimeline".into(),
                },
                ErrorPhase::Dispatch,
            ))
            .expect("serialize envelope");
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
                 event: execution\nid: 0\ndata: {{\"cursor\":\"0\",\"snapshot\":{{}}}}\n\n\
                 event: error\ndata: {envelope}\n\n"
            )
            .expect("write SSE response");
        });
        let state = Arc::new(AppState::new(
            client::test_http_client(),
            client::test_http_client(),
            endpoint,
            None,
            ResponseLimits::default(),
        ));
        let result_task = TerminalResultTask::new(state.waits.spawn(async { Ok(json!({})) }));
        let handle = ExecutionHandle {
            state,
            execution_id: "exec-1".into(),
            run_id: "run-1".into(),
            workflow_id: "workflow-1".into(),
            workflow_version: "1.0.0".into(),
            request_id: "request-1".into(),
            idempotency_key: "key-1".into(),
            scope: Scope::new("test-org", "commerce", "production"),
            result_task,
        };

        // Act
        let events = handle.events().collect::<Vec<_>>().await;
        server.join().expect("local SSE fixture completed");

        // Assert
        assert_eq!(events.len(), 2);
        assert!(
            events[0]
                .as_ref()
                .is_ok_and(|event| event["snapshot"].is_object())
        );
        assert_eq!(
            events[1]
                .as_ref()
                .err()
                .map(|error| error.to_envelope().code_str().to_owned()),
            Some("HISTORY_NOT_RETAINED".to_owned())
        );
    }

    #[cfg(feature = "protocol")]
    #[tokio::test]
    async fn response_limit_stream_continues_when_total_bytes_exceed_frame_limit() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind local SSE fixture");
        let endpoint = format!("http://{}", listener.local_addr().expect("fixture address"));
        let server = thread::spawn(move || {
            let mut observed = Vec::new();
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().expect("accept watch request");
                let mut request = [0_u8; 4096];
                let read = socket.read(&mut request).expect("read watch headers");
                let request = String::from_utf8_lossy(&request[..read]).into_owned();
                let frames = if request.to_ascii_lowercase().contains("last-event-id: 4") {
                    let mut frames = String::with_capacity(1_500_000);
                    let heartbeat = format!(":{}\r\n\r\n", "x".repeat(64));
                    for _ in 0..20_000 {
                        frames.push_str(&heartbeat);
                    }
                    frames.push_str(
                        "event: execution\r\nid: 5\r\ndata: {\"cursor\":5,\"snapshot\":{\"summary\":{\"status\":\"RUNNING\"}}}\r\n\r\n",
                    );
                    frames
                } else {
                    concat!(
                        "event: execution\r\nid: 5\r\ndata: {\"cursor\":5,\"snapshot\":{\"summary\":{\"status\":\"RUNNING\"}}}\r\n\r\n",
                        "event: execution\r\nid: 6\r\ndata: {\"cursor\":6,\"terminal\":{\"status\":\"SUCCEEDED\"}}\r\n\r\n",
                    )
                    .to_owned()
                };
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{frames}"
                )
                .expect("write SSE response");
                socket.flush().expect("flush SSE response");
                observed.push(request);
            }
            observed
        });
        let scope = Scope::new("test-org", "commerce", "production");
        let token_reads = Arc::new(AtomicUsize::new(0));
        let provider_reads = Arc::clone(&token_reads);
        let state = Arc::new(
            AppState::new(
                client::test_http_client(),
                client::test_http_client(),
                endpoint,
                None,
                ResponseLimits::default(),
            )
            .with_token_provider(Some(Arc::new(move || {
                format!(
                    "stream-token-{}",
                    provider_reads.fetch_add(1, Ordering::SeqCst) + 1
                )
            }))),
        );
        let result_task = TerminalResultTask::new(state.waits.spawn(async { Ok(json!({})) }));
        let handle = ExecutionHandle {
            state,
            execution_id: "exec-1".into(),
            run_id: "run-1".into(),
            workflow_id: "workflow-1".into(),
            workflow_version: "1.0.0".into(),
            request_id: "request-1".into(),
            idempotency_key: "key-1".into(),
            scope,
            result_task,
        };

        // Act
        let events = handle
            .events_with_options(ExecutionEventOptions {
                after_cursor: Some(4),
                node_ids: vec!["charge".into()],
                event_kinds: vec!["timeline".into()],
            })
            .collect::<Vec<_>>()
            .await;
        let observed_requests = server.join().expect("local SSE fixture completed");

        // Assert
        assert_eq!(observed_requests.len(), 2);
        assert!(observed_requests[0].contains("GET /control/v1/watch/exec-1/run-1?"));
        assert!(observed_requests[0].contains("organization=test-org"));
        assert!(observed_requests[0].contains("project=commerce"));
        assert!(observed_requests[0].contains("environment=production"));
        assert!(observed_requests[0].contains("node_ids=charge"));
        assert!(observed_requests[0].contains("event_kinds=timeline"));
        assert!(
            observed_requests[0]
                .to_ascii_lowercase()
                .contains("last-event-id: 4")
        );
        assert!(
            observed_requests[1]
                .to_ascii_lowercase()
                .contains("last-event-id: 5")
        );
        assert!(
            observed_requests[0]
                .to_ascii_lowercase()
                .contains("authorization: bearer stream-token-1")
        );
        assert!(
            observed_requests[1]
                .to_ascii_lowercase()
                .contains("authorization: bearer stream-token-2")
        );
        assert_eq!(token_reads.load(Ordering::SeqCst), 2);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].as_ref().expect("snapshot event")["cursor"], 5);
        assert_eq!(
            events[1].as_ref().expect("terminal event")["terminal"]["status"],
            "SUCCEEDED"
        );
    }

    #[cfg(feature = "protocol")]
    #[tokio::test]
    async fn response_limit_stream_rejects_a_frame_above_one_mibibyte() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind local SSE fixture");
        let endpoint = format!("http://{}", listener.local_addr().expect("fixture address"));
        let frame = format!(":{}\r\n\r\n", "x".repeat(MAX_EVENT_FRAME_BYTES + 1));
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().expect("accept watch request");
            let mut request = [0_u8; 4096];
            let _ = socket.read(&mut request).expect("read watch request");
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                frame.len()
            );
            let _ = socket.write_all(headers.as_bytes());
            let _ = socket.write_all(frame.as_bytes());
        });
        let scope = Scope::new("test-org", "test-project", "test");
        let state = Arc::new(AppState::new(
            client::test_http_client(),
            client::test_http_client(),
            endpoint,
            None,
            ResponseLimits::default(),
        ));
        let result_task = TerminalResultTask::new(state.waits.spawn(async { Ok(json!({})) }));
        let handle = ExecutionHandle {
            state,
            execution_id: "exec-large-frame".into(),
            run_id: "run-large-frame".into(),
            workflow_id: "workflow-large-frame".into(),
            workflow_version: "1.0.0".into(),
            request_id: "request-large-frame".into(),
            idempotency_key: "key-large-frame".into(),
            scope,
            result_task,
        };

        // Act
        let events = handle.events();
        pin_mut!(events);
        let error = events
            .next()
            .await
            .expect("frame error is emitted")
            .expect_err("oversized frame must fail");

        // Assert
        assert_eq!(error.to_envelope().code_str(), "ENGINE_INVALID_RESPONSE");
        server.join().expect("fixture thread completes");
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn create_rejects_a_result_reservation_outside_its_range_as_invalid_input() {
        for millis in [999, 60_001] {
            // Arrange
            let mut options = HostOptions::default();
            options.limits.result_reservation_ms = Some(millis);

            // Act
            let error = Flektor::builder(Scope::new("test-org", "test-project", "test"))
                .options(options)
                .build()
                .await
                .err()
                .expect("out-of-range reservation window is rejected");

            // Assert
            let envelope = error.to_envelope();
            assert_eq!(envelope.code.as_str(), "INVALID_INPUT");
            assert!(!envelope.message.contains(&millis.to_string()));
        }
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn create_rejects_a_close_timeout_outside_its_range_as_invalid_input() {
        for millis in [0, 300_001] {
            // Arrange
            let mut options = HostOptions::default();
            options.limits.close_timeout_ms = Some(millis);

            // Act
            let error = Flektor::builder(Scope::new("test-org", "test-project", "test"))
                .options(options)
                .build()
                .await
                .err()
                .expect("out-of-range close timeout is rejected");

            // Assert
            let envelope = error.to_envelope();
            assert_eq!(envelope.code.as_str(), "INVALID_INPUT");
            assert!(envelope.message.contains("closeTimeoutMs"));
        }
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn create_accepts_the_range_extremes_for_the_close_timeout() {
        for millis in [1, 300_000] {
            // Arrange
            let mut options = HostOptions::default();
            options.limits.close_timeout_ms = Some(millis);

            // Act
            let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
                .options(options)
                .build()
                .await;

            // Assert
            let host = host.expect("close timeout extreme is accepted");
            host.close().await.expect("close Host");
        }
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn create_accepts_the_maximum_result_reservation_window() {
        // Arrange
        let mut options = HostOptions::default();
        options.limits.result_reservation_ms = Some(60_000);

        // Act
        let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
            .options(options)
            .build()
            .await;

        // Assert
        let host = host.expect("maximum reservation window is accepted");
        host.close().await.expect("close Host");
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn create_with_default_options_runs_stateless_and_retains_terminal_execution() {
        // Arrange
        let host = Flektor::create(Scope::new("test-org", "test-project", "test"))
            .await
            .expect("default session");
        let worker = &host;
        let registration = worker
            .register(json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "default-stateless", "entry": ["finish"]},
                "nodes": [{
                    "id": "finish",
                    "operation": "core.end",
                    "input": {"stateless": true}
                }]
            }))
            .await
            .expect("register workflow");
        let handle = worker
            .start(registration.workflow_id.clone(), json!({}))
            .await
            .expect("start execution");
        let result = handle.result().await.expect("terminal result");
        let execution = ExecutionRef::new(&result.execution_id, &result.run_id);
        let snapshot = worker
            .executions()
            .get(execution)
            .await
            .expect("stateless terminal execution is retained for diagnostics");
        let close = host.close().await;

        // Assert
        assert_eq!(result.output, Some(json!({"stateless": true})));
        assert_eq!(snapshot.status, ExecutionStatus::Succeeded);
        close.expect("close default Host");
    }

    /// What one managed session reports for the same workflow, compared across transports.
    #[cfg(feature = "runtime")]
    #[derive(Debug, PartialEq)]
    struct TransportObservation {
        status: ExecutionStatus,
        output: Option<Value>,
        snapshot_status: ExecutionStatus,
        events: Vec<(u64, String)>,
        stream_end: Option<String>,
    }

    #[cfg(feature = "runtime")]
    impl TransportObservation {
        /// A durable volatile composition keeps the terminal execution after result delivery, so the
        /// event stream reaches the terminal event on both transports.
        fn durable_composition() -> HostComposition {
            let queue = VolatileJobQueue::new(32);
            let store = VolatileExecutionStore::new(Some(queue.clone()));
            store.set_capabilities(PersistenceCapabilities::durable());
            let membership: Arc<dyn EngineMembershipPort> = Arc::new(
                InMemoryEngineMembership::new(
                    Arc::new(SystemClock),
                    EngineMembershipConfig::default(),
                )
                .expect("membership adapter"),
            );
            HostComposition::durable(
                AdapterBundle::new()
                    .persistence(
                        PersistenceBundle::new(store).with_state_store(VolatileStateStore::new()),
                    )
                    .queue(QueueBundle::new(queue.clone(), queue))
                    .port("engine_membership", membership),
            )
        }

        const EVENT_KINDS: [&str; 4] = ["snapshot", "timeline", "command", "terminal"];

        async fn observe(transport: SessionTransport) -> Self {
            let session = Flektor::builder(Scope::new("test-org", "test-project", "test"))
                .composition(Self::durable_composition())
                .transport(transport)
                .build()
                .await
                .expect("managed session");
            let registration = session
                .register(json!({
                    "apiVersion": "1.0.0",
                    "workflow": {"id": "transport-parity", "entry": ["finish"]},
                    "nodes": [{
                        "id": "finish",
                        "operation": "core.end",
                        "input": {"parity": true}
                    }]
                }))
                .await
                .expect("register workflow");
            let handle = session
                .start(registration.workflow_id.clone(), json!({}))
                .await
                .expect("start execution");
            let frames = TimeTimeout(Duration::from_secs(10), handle.events().collect::<Vec<_>>())
                .await
                .expect("event stream ends");
            let mut events = Vec::with_capacity(frames.len());
            let mut stream_end = None;
            for frame in frames {
                match frame {
                    Ok(event) => events.push((
                        event
                            .get("cursor")
                            .and_then(Value::as_str)
                            .and_then(|cursor| cursor.parse().ok())
                            .unwrap_or_default(),
                        Self::EVENT_KINDS
                            .into_iter()
                            .find(|kind| event.get(kind).is_some())
                            .unwrap_or_default()
                            .to_owned(),
                    )),
                    Err(error) => stream_end = Some(error.to_envelope().code_str().to_owned()),
                }
            }
            let result = handle.result().await.expect("terminal result");
            let snapshot = session
                .executions()
                .get(ExecutionRef::new(&result.execution_id, &result.run_id))
                .await
                .expect("terminal snapshot");
            session.close().await.expect("close session");
            Self {
                status: result.status,
                output: result.output,
                snapshot_status: snapshot.status,
                events,
                stream_end,
            }
        }
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn in_memory_and_loopback_sessions_report_the_same_execution() {
        // Arrange
        let in_memory = TransportObservation::observe(SessionTransport::InMemory).await;

        // Act
        let loopback = TransportObservation::observe(SessionTransport::Loopback).await;

        // Assert
        assert_eq!(in_memory.status, ExecutionStatus::Succeeded);
        assert_eq!(in_memory.output, Some(json!({"parity": true})));
        assert_eq!(in_memory.stream_end, None);
        assert_eq!(
            in_memory.events.last().map(|(_, kind)| kind.as_str()),
            Some("terminal")
        );
        assert_eq!(in_memory.events.first(), Some(&(0, "snapshot".to_owned())));
        assert!(in_memory.events[1..].iter().all(|(cursor, _)| *cursor > 0));
        assert_eq!(in_memory, loopback);
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn default_session_binds_no_listener_and_loopback_exposes_one() {
        // Arrange
        let scope = Scope::new("test-org", "test-project", "test");
        let in_memory = Flektor::create(scope.clone())
            .await
            .expect("default session");
        let loopback = Flektor::builder(scope)
            .transport(SessionTransport::Loopback)
            .build()
            .await
            .expect("loopback session");

        // Act
        let in_memory_access = (
            in_memory.endpoint().map(str::to_owned),
            in_memory.token().map(str::to_owned),
            in_memory.connection(),
        );
        let connection = loopback.connection().expect("loopback connection");
        let remote = Flektor::connect(connection.clone())
            .await
            .expect("remote session over the loopback listener");
        let remote_registration = remote
            .register(json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "loopback-remote", "entry": ["finish"]},
                "nodes": [{"id": "finish", "operation": "core.end", "input": {"remote": true}}]
            }))
            .await
            .expect("register through the remote session");
        let remote_result = remote
            .run(&remote_registration, json!({}))
            .await
            .expect("run through the remote session");
        remote.close().await.expect("close remote session");
        let in_memory_close = in_memory.close().await;
        let loopback_close = loopback.close().await;

        // Assert
        assert_eq!(in_memory_access, (None, None, None));
        assert!(connection.endpoint.starts_with("http://127.0.0.1:"));
        assert_eq!(remote_result.output, Some(json!({"remote": true})));
        in_memory_close.expect("close in-memory session");
        loopback_close.expect("close loopback session");
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn rust_start_options_round_trip_capture_and_keep_the_default_trace_shape() {
        // Arrange
        let host = Flektor::create(Scope::new("test-org", "test-project", "test"))
            .await
            .expect("stateless session");
        let worker = &host;
        let registration = worker
            .register(json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "trace-options", "entry": ["finish"]},
                "nodes": [{
                    "id": "finish",
                    "operation": "core.end",
                    "input": {"answer": 42}
                }]
            }))
            .await
            .expect("register workflow");

        // Act
        let legacy = worker
            .start(registration.workflow_id.clone(), json!({}))
            .await
            .expect("legacy start")
            .result()
            .await
            .expect("legacy result");
        let defaulted = worker
            .start_with_options(
                registration.workflow_id.clone(),
                json!({}),
                StartOptions::default(),
            )
            .await
            .expect("defaulted start")
            .result()
            .await
            .expect("defaulted result");
        let captured = worker
            .start_with_options(
                registration.workflow_id,
                json!({}),
                StartOptions {
                    include_node_outputs: true,
                    ..StartOptions::default()
                },
            )
            .await
            .expect("captured start")
            .result()
            .await
            .expect("captured result");
        let close = host.close().await;

        // Assert
        assert_eq!(legacy.output, defaulted.output);
        assert_eq!(legacy.output, Some(json!({"answer": 42})));
        let legacy_trace = legacy.trace.as_ref().expect("legacy trace");
        let defaulted_trace = defaulted.trace.as_ref().expect("defaulted trace");
        assert_eq!(
            legacy_trace
                .as_object()
                .map(|object| object.keys().collect::<Vec<_>>()),
            defaulted_trace
                .as_object()
                .map(|object| object.keys().collect::<Vec<_>>())
        );
        assert_eq!(
            legacy_trace["nodes"][0]["nodeId"],
            defaulted_trace["nodes"][0]["nodeId"]
        );
        for trace in [legacy.trace.as_ref(), defaulted.trace.as_ref()] {
            assert!(
                trace
                    .and_then(|value| value.get("nodeOutputsStatus"))
                    .is_none()
            );
        }
        let captured_trace = captured.trace.expect("captured trace");
        assert_eq!(captured.output, Some(json!({"answer": 42})));
        assert_eq!(captured_trace["nodeOutputsStatus"], "complete");
        assert_eq!(captured_trace["nodes"][0]["outputs"], json!({"answer": 42}));
        close.expect("close Host");
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn in_process_adapter_runtime_starts_as_a_durable_host() {
        // Arrange
        let queue = VolatileJobQueue::new(32);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        store.set_capabilities(PersistenceCapabilities::durable());
        let state = VolatileStateStore::new();
        let clock = Arc::new(SystemClock);
        let membership: Arc<dyn EngineMembershipPort> = Arc::new(
            InMemoryEngineMembership::new(clock, EngineMembershipConfig::default())
                .expect("membership adapter"),
        );
        let adapters = AdapterBundle::new()
            .persistence(PersistenceBundle::new(store).with_state_store(state))
            .queue(QueueBundle::new(queue.clone(), queue))
            .port("engine_membership", membership);

        // Act
        let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
            .options(HostOptions::default())
            .composition(HostComposition::durable(adapters))
            .build()
            .await
            .expect("durable in-process Host");
        let worker = &host;
        let registration = worker
            .register(json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "durable-sdk-host", "entry": ["finish"]},
                "nodes": [{
                    "id": "finish",
                    "operation": "core.end",
                    "input": {"durable": true}
                }]
            }))
            .await
            .expect("register workflow on durable SDK Host");
        let handle = worker
            .start(registration.workflow_id, json!({}))
            .await
            .expect("start durable SDK Host execution");
        let result = handle.result().await.expect("durable terminal result");
        let retained = worker
            .executions()
            .get(ExecutionRef::new(&result.execution_id, &result.run_id))
            .await;
        let close = host.close().await;

        // Assert
        assert_eq!(result.output, Some(json!({"durable": true})));
        assert!(
            retained.is_ok(),
            "durable result remains queryable: {retained:?}"
        );
        close.expect("close durable SDK Host");
    }

    #[cfg(feature = "runtime")]
    #[tokio::test]
    async fn rejects_incomplete_in_process_adapters_without_stateless_fallback() {
        // Arrange
        let options = HostOptions::default();

        // Act
        let error = match Flektor::builder(Scope::new("test-org", "test-project", "test"))
            .options(options)
            .composition(HostComposition::durable(AdapterBundle::new()))
            .build()
            .await
        {
            Ok(host) => {
                let _ = host.close().await;
                panic!("missing durable ports must fail startup");
            }
            Err(error) => error,
        };

        // Assert
        assert!(matches!(&error, FlektorError::Host(_)));
        assert_eq!(error.to_envelope().code_str(), "INTERNAL");
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn execution_status_preserves_unknown_wire_values_as_unknown() {
        let expected = [
            ("running", ExecutionStatus::Running),
            ("pausing", ExecutionStatus::Pausing),
            ("paused", ExecutionStatus::Paused),
            ("compensating", ExecutionStatus::Compensating),
            ("compensated", ExecutionStatus::Compensated),
            ("succeeded", ExecutionStatus::Succeeded),
            ("failed", ExecutionStatus::Failed),
            ("cancelled", ExecutionStatus::Cancelled),
            ("completed", ExecutionStatus::Completed),
            ("terminated", ExecutionStatus::Terminated),
        ];
        for (wire, status) in expected {
            assert_eq!(ExecutionStatus::from(wire), status);
            assert_eq!(status.as_str(), wire);
        }

        let future: ExecutionStatus =
            serde_json::from_str("\"future_state\"").expect("unknown statuses remain readable");
        assert_eq!(future, ExecutionStatus::Unknown);
        assert_eq!(
            serde_json::to_string(&future).expect("unknown status serializes"),
            "\"unknown\""
        );
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn error_accessors_project_description_and_action_for_every_catalog_entry() {
        let catalog: Value =
            serde_json::from_str(include_str!("../../../../contracts/1.0.0/errors.json"))
                .expect("canonical error catalog");

        for entry in catalog["errors"].as_array().expect("catalog entries") {
            let scope = entry["scope"].as_str().expect("error scope");
            let code = entry["code"].as_str().expect("error code");
            let error = FlektorError::from(DomainError::scoped(
                scope,
                code,
                ErrorPhase::Dispatch,
                "catalog projection",
            ));

            assert_eq!(error.code(), code);
            assert_eq!(
                error.category(),
                entry["category"].as_str().expect("category")
            );
            assert_eq!(
                error.retryable(),
                entry["retryable"].as_bool().expect("retryable")
            );
            assert_eq!(
                error.terminal(),
                entry["terminal"].as_bool().expect("terminal")
            );
            assert_eq!(
                error.pausable(),
                entry["pausable"].as_bool().expect("pausable")
            );
            assert!(error.details().is_empty());
            assert_eq!(error.description(), entry["description"].as_str());
            assert_eq!(
                error.recommended_action(),
                entry["recommendedAction"].as_str()
            );
        }
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn execution_result_serializes_its_durable_error_as_a_structured_envelope() {
        // Arrange
        let result = ExecutionResult {
            execution_id: "execution-1".into(),
            run_id: "run-1".into(),
            workflow_id: "orders".into(),
            workflow_version: "1.0.0".into(),
            revision: Some(7),
            request_id: "request-1".into(),
            idempotency_key: "key-1".into(),
            status: ExecutionStatus::Failed,
            output: None,
            error: Some(DomainError::scoped(
                "engine",
                "NODE_TIMEOUT",
                ErrorPhase::NodeRun,
                "provider timed out",
            )),
            trace: None,
        };

        // Act
        let projected = serde_json::to_value(&result).expect("execution result serializes");

        // Assert
        assert_eq!(projected["executionId"], "execution-1");
        assert_eq!(projected["runId"], "run-1");
        assert_eq!(projected["workflowId"], "orders");
        assert_eq!(projected["workflowVersion"], "1.0.0");
        assert_eq!(projected["revision"], 7);
        assert_eq!(projected["requestId"], "request-1");
        assert_eq!(projected["idempotencyKey"], "key-1");
        assert_eq!(projected["status"], "failed");
        assert_eq!(projected["trace"], Value::Null);
        assert!(projected.get("traceId").is_none());
        assert_eq!(projected["status"], "failed");
        assert_eq!(projected["error"]["scope"], "engine");
        assert_eq!(projected["error"]["code"], "NODE_TIMEOUT");
        assert_eq!(projected["error"]["category"], "timeout");
        assert_eq!(projected["error"]["message"], "provider timed out");
        assert_eq!(projected["output"], json!(null));
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn structured_http_errors_keep_semantics_and_transport_status_separate() {
        // Arrange
        let envelope = DomainError::scoped(
            "engine",
            "NODE_TIMEOUT",
            ErrorPhase::NodeRun,
            "provider timed out",
        );
        let body = serde_json::to_string(&envelope).expect("serialize envelope");

        // Act
        let error = http_status_error(503, &body);

        // Assert
        assert_eq!(error.transport_status(), Some(503));
        assert_eq!(
            error.envelope().map(|value| value.scope.as_str()),
            Some("engine")
        );
        assert_eq!(
            error.envelope().map(|value| value.code_str()),
            Some("NODE_TIMEOUT")
        );
        assert_eq!(
            error.envelope().map(|value| value.category.as_str()),
            Some("timeout")
        );
        let projected = serde_json::to_value(error.to_envelope()).expect("project safe envelope");
        assert!(projected.get("transportStatus").is_none());
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn worker_connection_error_exposes_typed_negotiation_reason() {
        // Arrange
        let expected = "sha256:current";
        let received = "sha256:previous";
        let body = json!({
            "scope": "sdk",
            "code": "CONTRACT_INCOMPATIBLE",
            "message": "worker contract digest does not match the engine",
            "contractVersion": "1.0.0",
            "details": {
                "reason": "CONTRACT_DIGEST_MISMATCH",
                "expected": expected,
                "received": received,
            },
        })
        .to_string();

        // Act
        let error = http_status_error(412, &body);
        let envelope = error.envelope().expect("typed connection error");

        // Assert
        assert_eq!(error.transport_status(), Some(412));
        assert_eq!(envelope.code_str(), "CONTRACT_INCOMPATIBLE");
        assert_eq!(envelope.details["reason"], "CONTRACT_DIGEST_MISMATCH");
        assert_eq!(envelope.details["expected"], expected);
        assert_eq!(envelope.details["received"], received);
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn semantic_error_classification_and_delivery_ignore_message_text() {
        // Arrange
        let envelope = json!({
            "scope": "engine",
            "code": "NODE_TIMEOUT",
            "category": "timeout",
            "retryable": true,
            "terminal": false,
            "pausable": false,
            "contractVersion": "1.0.0",
            "details": {"deliveryState": "outcome_unknown"},
        });
        let bodies = ["node timed out", "the node exceeded its budget"].map(|message| {
            let mut value = envelope.clone();
            value["message"] = json!(message);
            value.to_string()
        });

        // Act
        let projected = bodies.map(|body| http_status_error(503, &body));
        let semantic = projected.map(|error| error.to_envelope());

        // Assert
        assert_eq!(semantic[0].scope, semantic[1].scope);
        assert_eq!(semantic[0].code_str(), semantic[1].code_str());
        assert_eq!(semantic[0].category, semantic[1].category);
        assert_eq!(semantic[0].retryable, semantic[1].retryable);
        assert_eq!(semantic[0].terminal, semantic[1].terminal);
        assert_eq!(semantic[0].pausable, semantic[1].pausable);
        assert_eq!(
            semantic[0].details["deliveryState"],
            semantic[1].details["deliveryState"]
        );
        assert_ne!(semantic[0].message, semantic[1].message);
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn unstructured_http_errors_redact_body_and_retain_status() {
        // Arrange
        let body = "authorization=fixture-secret";

        // Act
        let error = http_status_error(502, body);

        // Assert
        assert_eq!(error.transport_status(), Some(502));
        let envelope = error.to_envelope();
        assert_eq!(envelope.scope, "sdk");
        assert_eq!(envelope.code_str(), "TRANSPORT_ERROR");
        assert!(
            !serde_json::to_string(&envelope)
                .expect("serialize envelope")
                .contains("fixture-secret")
        );
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn http_projection_keeps_incompatible_pairs_unknown_and_uses_catalog_flags() {
        // Arrange
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/error-envelopes.json"
        ))
        .expect("shared error corpus is valid");
        let negative_cases = fixture["negativeCases"]
            .as_array()
            .expect("negative cases are present");
        let bodies = negative_cases
            .iter()
            .map(|case| case["envelope"].to_string())
            .collect::<Vec<_>>();

        // Act
        let projected = bodies
            .iter()
            .map(|body| http_status_error(409, body))
            .collect::<Vec<_>>();

        // Assert
        let incompatible = projected[0].envelope().expect("semantic envelope");
        assert_eq!(projected[0].transport_status(), Some(409));
        assert_eq!(incompatible.scope, "engine");
        assert_eq!(incompatible.code_str(), "NODE_TIMEOUT");
        assert_eq!(incompatible.contract_version.to_string(), "2.0.0");
        assert_eq!(incompatible.category, "unknown");
        assert!(!incompatible.retryable);

        let contradictory = projected[1].envelope().expect("semantic envelope");
        assert_eq!(projected[1].transport_status(), Some(409));
        assert_eq!(contradictory.code_str(), "NODE_TIMEOUT");
        assert_eq!(contradictory.category, "timeout");
        assert!(contradictory.retryable);
        assert!(!contradictory.terminal);
        assert!(!contradictory.pausable);

        let invalid_scope = projected[2].to_envelope();
        assert_eq!(invalid_scope.scope, "sdk");
        assert_eq!(invalid_scope.code_str(), "ENGINE_INVALID_RESPONSE");
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn terminal_reader_rejects_malformed_envelopes_and_keeps_future_versions_unknown() {
        // Arrange
        let malformed = json!({"scope": "engine", "code": "NODE_TIMEOUT"});
        let incompatible = json!({
            "scope": "engine", "code": "NODE_TIMEOUT", "category": "timeout",
            "retryable": true, "terminal": false, "pausable": false,
            "message": "future timeout", "contractVersion": "2.0.0",
        });
        let malformed_trace = json!("{");

        // Act
        let envelope_error = parse_terminal_error_envelope(Some(&malformed), None)
            .expect_err("incomplete terminal envelope is rejected");
        let projected = parse_terminal_error_envelope(Some(&incompatible), None)
            .expect("future error version is preserved safely")
            .expect("semantic envelope exists");
        let encoded = serde_json::to_value(&projected).expect("projected envelope serializes");
        let trace_error =
            parse_terminal_trace(Some(&malformed_trace)).expect_err("malformed trace is rejected");

        // Assert
        assert_eq!(
            envelope_error.to_envelope().code_str(),
            "ENGINE_INVALID_RESPONSE"
        );
        assert_eq!(
            trace_error.to_envelope().code_str(),
            "ENGINE_INVALID_RESPONSE"
        );
        assert_eq!(projected.code_str(), "NODE_TIMEOUT");
        assert_eq!(projected.category, "unknown");
        assert_eq!(encoded["retryable"], false);
        assert_eq!(encoded["terminal"], false);
        assert_eq!(encoded["pausable"], false);
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn terminal_reader_reuses_the_trace_parsed_by_the_result_call() {
        let parsed_trace = json!({"traceId": "trace-1", "spans": []});
        let response = json!({
            "status": "succeeded",
            "__flektorTrace": "{",
            "__flektorParsedTrace": parsed_trace,
        });

        let terminal = TerminalResult::from_response(&response).expect("parsed trace is reused");

        assert_eq!(terminal.trace, Some(parsed_trace));
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn paused_status_is_rejected_as_a_terminal_execution_result() {
        // Arrange
        let status = Some("paused");

        // Act
        let error = require_terminal_status(status).expect_err("paused is nonterminal");

        // Assert
        let envelope = error.envelope().expect("typed response error");
        assert_eq!(envelope.scope, "sdk");
        assert_eq!(envelope.code_str(), "ENGINE_INVALID_RESPONSE");
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn response_decode_errors_keep_safe_recovery_identity_and_local_cause() {
        // Arrange
        let request = serde_json::json!({
            "request_id": "request-7",
            "idempotency_key": "receipt-9",
            "authorization": "fixture-secret",
        });
        let source = serde_json::from_slice::<serde_json::Value>(b"{")
            .expect_err("truncated JSON has a decode error");

        // Act
        let error = contextual_json_error(source, &request);
        let envelope = error.to_envelope();
        let encoded = serde_json::to_string(&envelope).expect("serialize envelope");

        // Assert
        assert_eq!(envelope.scope, "sdk");
        assert_eq!(envelope.code_str(), "RESPONSE_DECODE_FAILED");
        assert_eq!(envelope.details["requestId"], "request-7");
        assert_eq!(envelope.details["idempotencyKey"], "receipt-9");
        assert_eq!(envelope.details["deliveryState"], "outcome_unknown");
        assert!(!encoded.contains("authorization"));
        assert!(!encoded.contains("fixture-secret"));
        assert!(Error::source(&error).is_some());
    }

    #[test]
    fn creates_a_remote_connection_without_host_configuration() {
        let connection = FlektorConnection::new(
            "http://127.0.0.1:43123",
            Scope::new("test-org", "test-project", "test"),
        )
        .expect("connection")
        .with_token("secret");

        assert_eq!(connection.endpoint, "http://127.0.0.1:43123");
        assert_eq!(connection.token.as_deref(), Some("secret"));
        assert_eq!(connection.timeout, None);
    }

    #[test]
    fn flektor_connection_debug_redacts_static_tokens() {
        // Arrange
        let connection = FlektorConnection::new(
            "https://engine.example",
            Scope::new("test-org", "test-project", "test"),
        )
        .expect("connection")
        .with_token("sentinel-credential-value");

        // Act
        let debug = format!("{connection:?}");

        // Assert
        assert!(!debug.contains("sentinel-credential-value"));
        assert!(debug.contains("<redacted>"));
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn host_options_debug_redacts_host_and_bridge_tokens() {
        let mut options = HostOptions::default();
        options.security.token = Some("host-secret-value".into());
        options.listener.port_bridge_token = Some("bridge-secret-value".into());

        let debug = format!("{options:?}");

        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("host-secret-value"));
        assert!(!debug.contains("bridge-secret-value"));
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn node_cache_policy_mode_defaults_on_and_round_trips_off() {
        let defaults = HostOptions::default();
        assert_eq!(
            defaults.cache.node_cache_policy,
            client::NodeCachePolicyMode::On
        );

        let disabled: HostOptions =
            serde_json::from_value(json!({"nodeCachePolicy": "off"})).expect("host options");
        assert_eq!(
            disabled.cache.node_cache_policy,
            client::NodeCachePolicyMode::Off
        );
        assert_eq!(
            serde_json::to_value(disabled).expect("serialized options")["nodeCachePolicy"],
            "off"
        );
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn host_options_groups_preserve_the_flat_json_contract() {
        let serialized = serde_json::to_value(HostOptions::default()).expect("host options");
        let object = serialized.as_object().expect("flat options object");

        assert!(object.contains_key("listener"));
        assert!(object.contains_key("server"));
        assert!(object.contains_key("sessions"));
        assert!(object.contains_key("nodeCachePolicy"));
        assert!(!object.contains_key("listenerOptions"));
        assert!(!object.contains_key("limitOptions"));
        assert!(!object.contains_key("storageOptions"));

        let restored: HostOptions = serde_json::from_value(serialized.clone()).expect("decode");
        assert_eq!(
            serde_json::to_value(restored).expect("re-encode"),
            serialized
        );
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn host_options_round_trip_workflow_registry_limits() {
        let registry_limits = WorkflowRegistryLimits {
            registered_workflow_versions: 128,
            registered_definition_bytes: 8 * 1024 * 1024,
            registry_eviction: RegistryEviction::Lru,
        };
        let options = HostOptions::builder()
            .limits(client::LimitOptions::default().with_workflow_registry_limits(registry_limits))
            .build()
            .expect("valid Host options");

        let serialized = serde_json::to_value(&options).expect("serialized options");
        assert_eq!(serialized["limits"]["registeredWorkflowVersions"], 128);
        assert_eq!(
            serialized["limits"]["registeredDefinitionBytes"],
            8 * 1024 * 1024
        );
        assert_eq!(serialized["limits"]["registryEviction"], "lru");

        let restored: HostOptions =
            serde_json::from_value(serialized.clone()).expect("decoded options");
        assert_eq!(
            serde_json::to_value(restored).expect("re-encoded options"),
            serialized
        );
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn transport_error_display_and_debug_redact_reqwest_details() {
        let reqwest_error = client::test_http_client()
            .get("not-a-url?token=private-request-value")
            .build()
            .expect_err("invalid URL must fail before sending");
        let error = FlektorError::Transport(FlektorTransportError::from_reqwest(reqwest_error));

        assert_eq!(error.to_string(), "Flektor request failed");
        assert!(!format!("{error:?}").contains("private-request-value"));
        assert!(Error::source(&error).is_some());
        assert_eq!(error.to_envelope().code_str(), "TRANSPORT_UNAVAILABLE");

        let host_error =
            FlektorError::Host("the listener is busy; token=private-request-value".into());
        assert!(
            host_error
                .to_string()
                .starts_with("Flektor Host operation failed: the listener is busy")
        );
        assert!(!host_error.to_string().contains("private-request-value"));
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn sdk_token_provider_returns_the_current_token_for_each_read() {
        // Arrange
        let token_reads = Arc::new(AtomicUsize::new(0));
        let provider_reads = Arc::clone(&token_reads);
        let state = AppState::new(
            client::test_http_client(),
            client::test_http_client(),
            "http://127.0.0.1:1".into(),
            None,
            ResponseLimits::default(),
        )
        .with_token_provider(Some(Arc::new(move || {
            format!(
                "request-token-{}",
                provider_reads.fetch_add(1, Ordering::SeqCst) + 1
            )
        })));

        // Act
        let first = state.current_token();
        let second = state.current_token();

        // Assert
        assert_eq!(first.as_deref(), Some("request-token-1"));
        assert_eq!(second.as_deref(), Some("request-token-2"));
        assert_eq!(token_reads.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn rejects_invalid_connection_values() {
        let empty = FlektorConnection::new(" ", Scope::new("test-org", "test-project", "test"));
        let invalid_scope =
            FlektorConnection::new("https://engine", Scope::new("test-org", " ", "test"));
        let invalid = FlektorConnection::new(
            "file:///tmp/flektor",
            Scope::new("test-org", "test-project", "test"),
        );
        let timeout = FlektorConnection::new(
            "https://engine",
            Scope::new("test-org", "test-project", "test"),
        )
        .expect("connection")
        .with_timeout(Duration::ZERO);

        assert_eq!(empty, Err(FlektorConnectionError::EmptyEndpoint));
        assert_eq!(invalid_scope, Err(FlektorConnectionError::InvalidScope));
        assert_eq!(invalid, Err(FlektorConnectionError::InvalidEndpoint));
        assert_eq!(timeout, Err(FlektorConnectionError::InvalidTimeout));
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn shared_execution_types_round_trip_through_json() {
        // Arrange
        let scope = Scope::new("test-org", "test-project", "test");
        let summary = ExecutionSummary {
            execution: Some(ExecutionRef::new("execution-1", "run-1")),
            workflow_id: "orders".to_owned(),
            workflow_version: "1.0.0".to_owned(),
            status: ExecutionStatus::Completed,
            revision: 3,
            history_limit_warning: true,
            ..ExecutionSummary::default()
        };

        // Act
        let encoded_scope = serde_json::to_value(&scope).expect("scope serializes");
        let encoded_summary = serde_json::to_value(&summary).expect("summary serializes");

        // Assert
        assert_eq!(encoded_scope["organization"], serde_json::json!("test-org"));
        assert_eq!(encoded_scope["project"], serde_json::json!("test-project"));
        assert_eq!(encoded_scope["environment"], serde_json::json!("test"));
        assert_eq!(
            encoded_summary["execution"]["executionId"],
            serde_json::json!("execution-1")
        );
        assert_eq!(
            encoded_summary["workflowVersion"],
            serde_json::json!("1.0.0")
        );
        assert_eq!(
            encoded_summary["historyLimitWarning"],
            serde_json::json!(true)
        );
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn start_projects_a_scoped_workflow_tag_reference_into_control_request() {
        // Arrange
        let target = WorkflowRef::in_scope_by_tag("commerce", "staging", "orders", "production");
        let request = StartRequest {
            workflow: target.workflow_id.clone(),
            input: json!({"id": 7}),
            scope: Scope::new("test-org", "test-project", "test"),
            request_id: "request-1".into(),
            idempotency_key: "start-1".into(),
            execution_id: "execution-1".into(),
            run_id: "run-2".into(),
            profile: Some(RuntimeProfileSelector::pinned("payments", 4).with_namespace("commerce")),
            feature_decision_snapshot: Some(FeatureDecisionSnapshot::empty()),
            timeout_ms: Some(30_000),
        };

        // Act
        let body = start_execution_payload(
            &request,
            Some(&target),
            "orders",
            &Scope::new("test-org", "commerce", "staging"),
            "execution-1",
            "run-2",
            true,
        )
        .expect("start payload");

        // Assert
        assert_eq!(body["registeredWorkflowId"], json!("orders"));
        assert_eq!(body["registeredWorkflowVersionTag"], json!("production"));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(
                &STANDARD
                    .decode(body["inputJson"].as_str().expect("protobuf JSON bytes"))
                    .expect("base64 input JSON")
            )
            .expect("input JSON"),
            json!({"id": 7})
        );
        assert_eq!(
            body["scope"],
            json!({"organization":"test-org","project":"commerce","environment":"staging"})
        );
        assert_eq!(body["idempotencyKey"], json!("start-1"));
        assert_eq!(body["includeNodeOutputs"], json!(true));
        assert_eq!(body["timeoutMs"], json!(30_000));
        assert_eq!(
            body["profile"],
            json!({"profileId":"payments","version":4,"namespace":"commerce"})
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(
                &STANDARD
                    .decode(
                        body["featureDecisionSnapshotJson"]
                            .as_str()
                            .expect("protobuf feature snapshot bytes")
                    )
                    .expect("base64 feature snapshot"),
            )
            .expect("feature snapshot JSON"),
            serde_json::to_value(FeatureDecisionSnapshot::empty())
                .expect("empty snapshot serializes")
        );
        assert!(body.get("registeredWorkflowVersion").is_none());
        assert!(body.get("workflowId").is_none());
        assert!(body.get("input").is_none());
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn start_projects_latest_as_an_unpinned_selector() {
        // Arrange
        let target = WorkflowRef::in_scope_latest("commerce", "staging", "orders");
        let request = StartRequest {
            workflow: target.workflow_id.clone(),
            input: json!({"id": 8}),
            scope: Scope::new("test-org", "test-project", "test"),
            request_id: "request-latest".into(),
            idempotency_key: "start-latest".into(),
            execution_id: "execution-latest".into(),
            run_id: "run-0".into(),
            profile: None,
            feature_decision_snapshot: None,
            timeout_ms: None,
        };

        // Act
        let body = start_execution_payload(
            &request,
            Some(&target),
            "orders",
            &Scope::new("test-org", "commerce", "staging"),
            "execution-latest",
            "run-0",
            false,
        )
        .expect("latest start payload");

        // Assert
        assert_eq!(body["registeredWorkflowId"], json!("orders"));
        assert!(body.get("registeredWorkflowVersion").is_none());
        assert!(body.get("registeredWorkflowVersionTag").is_none());
    }

    #[cfg(feature = "protocol")]
    #[test]
    fn node_test_terminal_projects_a_typed_result_and_rejects_status_mismatch() {
        // Arrange
        let result_json = json!({
            "nodeId": "fetch-order",
            "operation": "http.request",
            "status": "succeeded",
            "resolvedInput": {"orderId": "order-7"},
            "output": {"status": 200},
            "attempts": 1,
            "durationMs": 4,
            "error": null,
            "redactedFields": [],
        });
        let encoded = STANDARD.encode(serde_json::to_vec(&result_json).expect("serialize result"));
        let terminal = json!({
            "__flektorStatus": "succeeded",
            "__flektorResultJson": encoded,
        });

        // Act
        let projected = node_test_result_from_terminal(&terminal).expect("typed node-test result");
        let mismatched = json!({
            "__flektorStatus": "failed",
            "__flektorResultJson": terminal["__flektorResultJson"],
        });
        let mismatch_error = node_test_result_from_terminal(&mismatched)
            .expect_err("terminal and projected statuses must agree");

        // Assert
        assert_eq!(projected.node_id, "fetch-order");
        assert_eq!(projected.resolved_input["orderId"], "order-7");
        assert_eq!(projected.output["status"], 200);
        assert_eq!(projected.attempts, 1);
        assert_eq!(
            mismatch_error.to_envelope().code_str(),
            "ENGINE_INVALID_RESPONSE"
        );
    }
}

#[cfg(test)]
#[cfg(all(feature = "protocol", not(target_arch = "wasm32")))]
mod wait_ownership_tests {
    use std::io;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use futures::poll;
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
    use tokio::time::timeout;

    use crate::client;
    use crate::client::{
        AppState, ExecutionHandle, Flektor, FlektorError, NodeTestHandle, NodeTestOptions,
        ResponseLimits, Scope, StartRequest, Worker,
    };

    const BOUND: Duration = Duration::from_secs(5);
    const START: &str = "/flektor.control.v1.ControlService/StartExecution";
    const START_NODE_TEST: &str = "/flektor.control.v1.ControlService/StartNodeTest";
    const TAKE_RESULT: &str = "/flektor.control.v1.ControlService/TakeExecutionResult";

    #[derive(Clone, Copy)]
    enum ResultReply {
        Hold,
        Terminal,
    }

    /// Loopback Control endpoint that answers starts, records request paths and either holds
    /// result requests open until the client disconnects or answers them with a terminal result.
    struct ControlFixture {
        worker: Worker,
        paths: Arc<Mutex<Vec<String>>>,
        held: UnboundedReceiver<()>,
        disconnected: UnboundedReceiver<()>,
    }

    impl ControlFixture {
        async fn start(reply: ResultReply) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind control fixture");
            let endpoint = format!("http://{}", listener.local_addr().expect("fixture address"));
            let paths = Arc::new(Mutex::new(Vec::new()));
            let (held_tx, held) = unbounded_channel();
            let (disconnected_tx, disconnected) = unbounded_channel();
            let recorded = Arc::clone(&paths);
            tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let connection = FixtureConnection {
                        socket,
                        reply,
                        paths: Arc::clone(&recorded),
                        held: held_tx.clone(),
                        disconnected: disconnected_tx.clone(),
                    };
                    tokio::spawn(connection.serve());
                }
            });
            let scope = Scope::new("test-org", "commerce", "production");
            let state = AppState::new(
                client::test_http_client(),
                client::test_http_client(),
                endpoint,
                None,
                ResponseLimits::default(),
            );
            Self {
                worker: Worker {
                    scope,
                    state: Arc::new(state),
                },
                paths,
                held,
                disconnected,
            }
        }

        async fn start_execution(&self) -> ExecutionHandle {
            self.worker
                .start_request(
                    StartRequest {
                        workflow: "orders".into(),
                        ..StartRequest::default()
                    },
                    None,
                    false,
                )
                .await
                .expect("start execution")
        }

        async fn start_node_test(&self) -> NodeTestHandle {
            self.worker
                .start_node_test_handle(NodeTestOptions {
                    draft_id: "draft".into(),
                    node_id: "charge".into(),
                    ..NodeTestOptions::default()
                })
                .await
                .expect("start node test")
        }

        async fn await_held(&mut self) {
            timeout(BOUND, self.held.recv())
                .await
                .expect("result request reaches the fixture")
                .expect("fixture is running");
        }

        async fn await_disconnect(&mut self) {
            timeout(BOUND, self.disconnected.recv())
                .await
                .expect("held result connection closes")
                .expect("fixture is running");
        }

        async fn drained(&self) {
            timeout(BOUND, self.worker.state.waits.drained())
                .await
                .expect("wait registry drains");
        }

        fn active_waits(&self) -> usize {
            self.worker.state.waits.active_count()
        }

        fn paths(&self) -> Vec<String> {
            self.paths.lock().expect("recorded paths").clone()
        }
    }

    struct FixtureConnection {
        socket: TcpStream,
        reply: ResultReply,
        paths: Arc<Mutex<Vec<String>>>,
        held: UnboundedSender<()>,
        disconnected: UnboundedSender<()>,
    }

    impl FixtureConnection {
        async fn serve(mut self) {
            while let Some(path) = self.read_request().await {
                self.paths
                    .lock()
                    .expect("recorded paths")
                    .push(path.clone());
                let body = match (path.as_str(), self.reply) {
                    (TAKE_RESULT, ResultReply::Hold) => {
                        let _ = self.held.send(());
                        let mut rest = [0_u8; 512];
                        while matches!(self.socket.read(&mut rest).await, Ok(read) if read > 0) {}
                        let _ = self.disconnected.send(());
                        return;
                    }
                    (TAKE_RESULT, ResultReply::Terminal) => json!({
                        "status": "succeeded",
                        "result": {"answer": 42},
                        "traceJson": "{\"nodes\":[]}",
                    }),
                    (START | START_NODE_TEST, _) => {
                        json!({"execution": {"executionId": "exec-1", "runId": "run-0"}})
                    }
                    _ => json!({}),
                };
                if self.write_json(&body).await.is_err() {
                    return;
                }
            }
        }

        async fn read_request(&mut self) -> Option<String> {
            let mut buffer = Vec::with_capacity(1024);
            let mut chunk = [0_u8; 1024];
            let header_end = loop {
                if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                    break end + 4;
                }
                let read = self.socket.read(&mut chunk).await.ok()?;
                if read == 0 {
                    return None;
                }
                buffer.extend_from_slice(&chunk[..read]);
            };
            let headers = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
            let content_length = headers
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                .unwrap_or_default();
            while buffer.len() < header_end + content_length {
                let read = self.socket.read(&mut chunk).await.ok()?;
                if read == 0 {
                    return None;
                }
                buffer.extend_from_slice(&chunk[..read]);
            }
            headers.split_whitespace().nth(1).map(str::to_owned)
        }

        async fn write_json(&mut self, body: &Value) -> io::Result<()> {
            let body = body.to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            self.socket.write_all(response.as_bytes()).await
        }
    }

    #[tokio::test]
    async fn worker_close_cancels_active_result_waits_and_empties_the_registry() {
        // Arrange
        let fixture = ControlFixture::start(ResultReply::Hold).await;
        let first = fixture.start_execution().await;
        let second = fixture.start_execution().await;
        let registered = fixture.active_waits();
        let first_result = tokio::spawn(async move { first.result().await });
        let second_result = tokio::spawn(async move { second.result().await });

        // Act
        fixture.worker.close().await.expect("close worker");

        // Assert
        assert_eq!(registered, 2);
        assert_eq!(fixture.active_waits(), 0);
        for pending in [first_result, second_result] {
            let error = pending
                .await
                .expect("result future completes")
                .expect_err("closing error");
            assert_eq!(error.to_string(), FlektorError::worker_closed().to_string());
        }
    }

    #[tokio::test]
    async fn worker_close_is_idempotent_and_blocks_new_work() {
        // Arrange
        let fixture = ControlFixture::start(ResultReply::Hold).await;
        let _handle = fixture.start_execution().await;
        fixture.worker.close().await.expect("first close");

        // Act
        let second_close = fixture.worker.close().await;
        let start = fixture
            .worker
            .start_request(
                StartRequest {
                    workflow: "orders".into(),
                    ..StartRequest::default()
                },
                None,
                false,
            )
            .await;

        // Assert
        assert!(second_close.is_ok());
        assert_eq!(
            start.err().expect("start after close fails").to_string(),
            FlektorError::worker_closed().to_string()
        );
        assert_eq!(fixture.active_waits(), 0);
    }

    #[tokio::test]
    async fn worker_close_does_not_cancel_the_remote_workflow() {
        // Arrange
        let mut fixture = ControlFixture::start(ResultReply::Hold).await;
        let _handle = fixture.start_execution().await;
        fixture.await_held().await;

        // Act
        fixture.worker.close().await.expect("close worker");

        // Assert
        fixture.await_disconnect().await;
        assert!(
            fixture
                .paths()
                .iter()
                .all(|path| path == START || path == TAKE_RESULT)
        );
    }

    #[tokio::test]
    async fn handle_close_releases_the_local_delivery_and_cancels_transport() {
        // Arrange
        let mut fixture = ControlFixture::start(ResultReply::Hold).await;
        let handle = fixture.start_execution().await;
        fixture.await_held().await;

        // Act
        handle.close().await.expect("close handle");

        // Assert
        fixture.await_disconnect().await;
        assert!(handle.result_task.is_empty());
        assert_eq!(fixture.active_waits(), 0);
        assert!(matches!(
            handle.result().await,
            Err(FlektorError::MissingResponse("unconsumed execution result"))
        ));
    }

    #[tokio::test]
    async fn handle_close_twice_is_a_no_op() {
        // Arrange
        let fixture = ControlFixture::start(ResultReply::Hold).await;
        let handle = fixture.start_execution().await;
        handle.close().await.expect("first close");

        // Act
        let second = handle.close().await;

        // Assert
        assert!(second.is_ok());
        assert_eq!(fixture.active_waits(), 0);
    }

    #[tokio::test]
    async fn cancelling_result_future_after_taking_the_task_aborts_the_task() {
        // Arrange
        let mut fixture = ControlFixture::start(ResultReply::Hold).await;
        let handle = fixture.start_execution().await;
        fixture.await_held().await;
        let mut result = Box::pin(handle.result());
        assert!(poll!(result.as_mut()).is_pending());

        // Act
        drop(result);

        // Assert
        fixture.await_disconnect().await;
        fixture.drained().await;
        assert!(handle.result_task.is_empty());
        assert_eq!(fixture.active_waits(), 0);
    }

    #[tokio::test]
    async fn cancelling_run_future_releases_wait_without_cancelling_workflow() {
        // Arrange
        let mut fixture = ControlFixture::start(ResultReply::Hold).await;
        let worker = Worker {
            state: Arc::clone(&fixture.worker.state),
            scope: fixture.worker.scope.clone(),
        };
        let session = Flektor::remote(worker);
        let mut run = Box::pin(session.run("orders", json!({})));
        assert!(poll!(run.as_mut()).is_pending());
        fixture.await_held().await;

        // Act
        assert!(poll!(run.as_mut()).is_pending());
        drop(run);

        // Assert
        fixture.await_disconnect().await;
        fixture.drained().await;
        assert!(
            fixture
                .paths()
                .iter()
                .all(|path| path == START || path == TAKE_RESULT)
        );
        assert_eq!(fixture.active_waits(), 0);
    }

    #[tokio::test]
    async fn result_consumption_leaves_no_task_or_trace_in_the_handle() {
        // Arrange
        let fixture = ControlFixture::start(ResultReply::Terminal).await;
        let handle = fixture.start_execution().await;

        // Act
        let result = handle.result().await.expect("terminal result");

        // Assert
        assert_eq!(result.output, Some(json!({"answer": 42})));
        assert_eq!(result.trace, Some(json!({"nodes": []})));
        assert!(handle.result_task.is_empty());
        assert_eq!(fixture.active_waits(), 0);
    }

    #[tokio::test]
    async fn second_result_call_returns_missing_response() {
        // Arrange
        let fixture = ControlFixture::start(ResultReply::Terminal).await;
        let handle = fixture.start_execution().await;
        handle.result().await.expect("first result");

        // Act
        let second = handle.result().await;

        // Assert
        assert!(matches!(
            second,
            Err(FlektorError::MissingResponse("unconsumed execution result"))
        ));
    }

    #[tokio::test]
    async fn cloned_handles_share_one_delivery_and_last_drop_aborts_it() {
        // Arrange
        let fixture = ControlFixture::start(ResultReply::Hold).await;
        let handle = fixture.start_execution().await;
        let clone = handle.clone();

        // Act
        drop(handle);
        let after_first_drop = fixture.active_waits();
        drop(clone);
        fixture.drained().await;

        // Assert
        assert_eq!(after_first_drop, 1);
        assert_eq!(fixture.active_waits(), 0);
    }

    #[tokio::test]
    async fn node_test_handle_close_releases_its_wait() {
        // Arrange
        let mut fixture = ControlFixture::start(ResultReply::Hold).await;
        let handle = fixture.start_node_test().await;
        fixture.await_held().await;

        // Act
        handle.close().await.expect("close node-test handle");

        // Assert
        fixture.await_disconnect().await;
        assert!(handle.result_task.is_empty());
        assert_eq!(fixture.active_waits(), 0);
    }
}
