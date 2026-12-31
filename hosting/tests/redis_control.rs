#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{
    collections::HashMap,
    net::TcpListener as StdTcpListener,
    process::{Command, Stdio, id as process_id},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinHandle as TaskJoinHandle;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::{
    context::{ExecutionContext, ExecutionId, ExecutionRef, NodeContext, ProductScope, RunId},
    error::CoreError,
    node::CircuitBreakerPolicy,
    workflow::{
        WorkflowCircuitBreakerFailurePolicy, WorkflowCircuitBreakerMode,
        WorkflowCircuitBreakerPolicy, WorkflowCircuitBreakerRecoveryPolicy,
        WorkflowCircuitBreakerState,
    },
};
use flektor_contracts::ports::{
    CacheControlPort, CacheProvider, CircuitBreakerDecisionStore, CircuitBreakerStore,
    FlowControlAdmission, FlowControlAdmissionRequest, FlowControlDirective,
    FlowControlSingletonMode, FlowControlStorePort, ReleaseFlowControl, ResourceLifecycle,
    WorkflowCircuitBreakerStore,
};
use flektor_host::coordination_redis::{
    RedisCacheControl, RedisCacheProvider, RedisCircuitBreakerStore, RedisControlPlane,
    RedisFlowControlStore, RedisOptions, RedisWorkflowCircuitBreaker,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use redis::AsyncCommands;
use serde_json::json;
use sha2::{Digest, Sha256};
use testcontainers_modules::{
    redis::Redis,
    testcontainers::{
        ContainerAsync, GenericImage,
        core::{ImageExt, IntoContainerPort, WaitFor},
        runners::AsyncRunner,
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

struct TestSecretResolver;

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Err(OperatorError::new(
            "secret.not_found",
            "test secret handle is not configured",
        ))
    }
}

#[derive(Default)]
struct TestDecisionStore {
    decisions: Mutex<HashMap<DecisionIdentity, StoredDecision>>,
}

type DecisionIdentity = (ExecutionId, RunId, String);
type StoredDecision = (String, bool);

#[async_trait]
impl CircuitBreakerDecisionStore for TestDecisionStore {
    async fn resolve_admission(
        &self,
        context: &NodeContext,
        fingerprint: &str,
        proposed: Option<bool>,
    ) -> Result<Option<bool>, CoreError> {
        let identity = (
            context.execution.execution.execution_id.clone(),
            context.execution.execution.run_id.clone(),
            context.execution.invocation_id.clone(),
        );
        let mut decisions = self.decisions.lock().map_err(|_| CoreError::Store {
            reason: "test decision store is unavailable".into(),
        })?;
        if let Some((existing_fingerprint, allowed)) = decisions.get(&identity) {
            if existing_fingerprint != fingerprint {
                return Err(CoreError::ExecutionConflict);
            }
            return Ok(Some(*allowed));
        }
        let Some(proposed) = proposed else {
            return Ok(None);
        };
        decisions.insert(identity, (fingerprint.into(), proposed));
        Ok(Some(proposed))
    }
}

async fn start_redis() -> (ContainerAsync<Redis>, String, String) {
    let container = Redis::default()
        .with_tag("7.4")
        .start()
        .await
        .expect("start Redis 7.4");
    let host = container.get_host().await.expect("Redis host");
    let port = container
        .get_host_port_ipv4(6379)
        .await
        .expect("Redis mapped port");
    let endpoint = format!("redis://{host}:{port}/0");
    let run_scope = format!(
        "redis_recovery-{}",
        Utc::now().timestamp_nanos_opt().expect("timestamp")
    );
    (container, endpoint, run_scope)
}

async fn unpause_redis(endpoint: &str) {
    let address = endpoint
        .strip_prefix("redis://")
        .and_then(|value| value.strip_suffix("/0"))
        .expect("test Redis endpoint has a database path")
        .replace("localhost:", "127.0.0.1:");
    let mut connection = TcpStream::connect(address)
        .await
        .expect("connect raw unpause Redis socket");
    connection
        .write_all(b"*2\r\n$6\r\nCLIENT\r\n$7\r\nUNPAUSE\r\n")
        .await
        .expect("write raw Redis unpause command");
    let mut response = [0_u8; 32];
    let length = TimeTimeout(Duration::from_secs(3), connection.read(&mut response))
        .await
        .expect("Redis unpause response remains bounded")
        .expect("read raw Redis unpause response");
    assert!(length > 0, "Redis returned an empty unpause response");
}

async fn connect_hosts(
    endpoint: &str,
    run_scope: &str,
) -> (Arc<RedisControlPlane>, Arc<RedisControlPlane>) {
    let options = RedisOptions::new(endpoint)
        .expect("Redis endpoint")
        .with_scope("test", run_scope)
        .with_timeouts(Duration::from_secs(1), Duration::from_millis(500))
        .expect("bounded Redis timeouts");
    let first = RedisControlPlane::connect(options.clone(), &TestSecretResolver)
        .await
        .expect("connect first Host");
    let second = RedisControlPlane::connect(options, &TestSecretResolver)
        .await
        .expect("connect second Host");
    (first, second)
}

async fn relay_dropping_first_evalsha_response(
    mut client: TcpStream,
    upstream: String,
    drop_first_evalsha: Arc<AtomicBool>,
) {
    let Ok(server) = TcpStream::connect(&upstream).await else {
        return;
    };
    let (mut client_read, mut client_write) = client.split();
    let (mut server_read, mut server_write) = server.into_split();
    let mut drop_response = false;
    let mut client_buffer = [0_u8; 8 * 1024];
    let mut server_buffer = [0_u8; 8 * 1024];

    loop {
        tokio::select! {
            read = client_read.read(&mut client_buffer) => {
                let Ok(length) = read else { return; };
                if length == 0 { return; }
                if !drop_response
                    && client_buffer[..length]
                        .windows(b"EVALSHA".len())
                        .any(|value| value.eq_ignore_ascii_case(b"EVALSHA"))
                    && drop_first_evalsha
                        .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    drop_response = true;
                }
                if server_write.write_all(&client_buffer[..length]).await.is_err() {
                    return;
                }
            }
            read = server_read.read(&mut server_buffer) => {
                let Ok(length) = read else { return; };
                if length == 0 { return; }
                if drop_response {
                    return;
                }
                if client_write.write_all(&server_buffer[..length]).await.is_err() {
                    return;
                }
            }
        }
    }
}

async fn start_response_drop_proxy(
    endpoint: &str,
) -> (String, Arc<AtomicBool>, TaskJoinHandle<()>) {
    let upstream = endpoint
        .strip_prefix("redis://")
        .and_then(|value| value.strip_suffix("/0"))
        .expect("test Redis endpoint has a database path")
        .replace("localhost:", "127.0.0.1:");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind response-drop proxy");
    let address = listener.local_addr().expect("proxy address");
    let drop_first_evalsha = Arc::new(AtomicBool::new(true));
    let proxy_drop = Arc::clone(&drop_first_evalsha);
    let proxy_upstream = upstream.clone();
    let task = tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            tokio::spawn(relay_dropping_first_evalsha_response(
                client,
                proxy_upstream.clone(),
                Arc::clone(&proxy_drop),
            ));
        }
    });
    (format!("redis://{address}/0"), drop_first_evalsha, task)
}

fn services_enabled() -> bool {
    EnvVar("FLEKTOR_TEST_SERVICES").as_deref() == Ok("1")
}

fn docker_available() -> bool {
    Command::new("docker")
        .arg("info")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

async fn start_redis_cluster() -> Option<(ContainerAsync<GenericImage>, String, String)> {
    let base_port = 30_000 + (process_id() % 1_000) as u16 * 3;
    let ports = [
        base_port,
        base_port + 1,
        base_port + 2,
        base_port + 10_000,
        base_port + 10_001,
        base_port + 10_002,
    ];
    for port in ports {
        if StdTcpListener::bind(("127.0.0.1", port)).is_err() {
            eprintln!("SKIP Redis Cluster conformance: test port {port} is already in use");
            return None;
        }
    }

    let startup = format!(
        "set -eu; base={base_port}; for offset in 0 1 2; do port=$((base + offset)); dir=/tmp/redis-$port; mkdir -p $dir; redis-server --port $port --bind 0.0.0.0 --protected-mode no --cluster-enabled yes --cluster-config-file nodes-$port.conf --cluster-node-timeout 5000 --cluster-announce-ip 127.0.0.1 --cluster-announce-port $port --cluster-announce-bus-port $((port + 10000)) --dir $dir --daemonize yes; done; for attempt in $(seq 1 50); do redis-cli -h 127.0.0.1 -p $base PING >/dev/null 2>&1 && break; sleep 0.1; done; redis-cli --cluster create 127.0.0.1:$base 127.0.0.1:$((base + 1)) 127.0.0.1:$((base + 2)) --cluster-replicas 0 --cluster-yes; for attempt in $(seq 1 100); do redis-cli -h 127.0.0.1 -p $base CLUSTER INFO | grep -q cluster_state:ok && break; sleep 0.1; done; tail -f /dev/null"
    );
    let mut image = GenericImage::new("redis", "7.4")
        .with_entrypoint("sh")
        .with_wait_for(WaitFor::seconds(3))
        .with_cmd(["-c".to_owned(), startup]);
    for port in [base_port, base_port + 1, base_port + 2] {
        image = image.with_mapped_port(port, port.tcp());
        image = image.with_mapped_port(port + 10_000, (port + 10_000).tcp());
    }
    let container = match image.start().await {
        Ok(container) => container,
        Err(error) => {
            eprintln!(
                "SKIP Redis Cluster conformance: Docker could not start the fixture: {error}"
            );
            return None;
        }
    };
    let endpoint = format!("redis://127.0.0.1:{base_port}/0");
    let run_scope = format!("redis-cluster-{}", Utc::now().timestamp_nanos_opt()?);
    Some((container, endpoint, run_scope))
}

fn context(execution_id: &str, now: DateTime<Utc>) -> (ExecutionRef, NodeContext) {
    let execution = ExecutionRef::new(execution_id, "run-0").expect("execution identity");
    let metadata = ExecutionContext {
        execution: execution.clone(),
        scope: ProductScope::new("org-test", "project-test", "production").expect("product scope"),
        namespace: "test".into(),
        environment: "production".into(),
        workflow_id: "orders".into(),
        now: Some(now),
        ..ExecutionContext::default()
    };
    let context = NodeContext::new().with_execution(&execution, "invocation-0", &metadata);
    (execution, context)
}

fn admission_request(execution: ExecutionRef, now: DateTime<Utc>) -> FlowControlAdmissionRequest {
    FlowControlAdmissionRequest {
        namespace: "test".into(),
        environment: "production".into(),
        workflow_id: "orders".into(),
        directive: FlowControlDirective::Concurrency {
            limit: 1,
            scope: "workflow".into(),
        },
        key: Some("global".into()),
        execution,
        now,
        payload: None,
        idempotency_key: None,
    }
}

fn cache_key(profile: &str, run_scope: &str, context: &NodeContext, key: &str) -> String {
    cache_family_key(profile, run_scope, context, "cache", key)
}

fn cache_family_key(
    profile: &str,
    run_scope: &str,
    context: &NodeContext,
    family: &str,
    key: &str,
) -> String {
    let scope_json = serde_json::to_vec(&context.execution.scope).expect("scope JSON");
    let scope_hash = hex::encode(Sha256::digest(scope_json));
    let key_hash = hex::encode(Sha256::digest(key.as_bytes()));
    format!("flektor:v1:{profile}:{run_scope}:{family}:{{{scope_hash}}}:{key_hash}")
}

async fn start_command_monitor(endpoint: &str) -> (Arc<Mutex<Vec<String>>>, TaskJoinHandle<()>) {
    let address = endpoint
        .strip_prefix("redis://")
        .and_then(|value| value.strip_suffix("/0"))
        .expect("test Redis endpoint has a database path")
        .replace("localhost:", "127.0.0.1:");
    let stream = TcpStream::connect(address)
        .await
        .expect("connect Redis monitor socket");
    let mut reader = BufReader::new(stream);
    reader
        .get_mut()
        .write_all(b"*1\r\n$7\r\nMONITOR\r\n")
        .await
        .expect("start Redis monitor");
    let mut ready = String::new();
    reader
        .read_line(&mut ready)
        .await
        .expect("read Redis monitor response");
    assert_eq!(ready.trim(), "+OK");

    let events = Arc::new(Mutex::new(Vec::new()));
    let monitor_events = Arc::clone(&events);
    let task = tokio::spawn(async move {
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line).await {
                Ok(0) | Err(_) => return,
                Ok(_) if line.contains("\"PING\"") && line.contains(MONITOR_BARRIER) => return,
                Ok(_)
                    if line.contains("\"SCAN\"")
                        || line.contains("\"EVALSHA\"")
                        || line.contains("\"DEL\"") =>
                {
                    monitor_events
                        .lock()
                        .expect("Redis monitor event lock")
                        .push(line.clone());
                }
                Ok(_) => {}
            }
        }
    });
    (events, task)
}

async fn stop_command_monitor(
    endpoint: &str,
    events: Arc<Mutex<Vec<String>>>,
    task: TaskJoinHandle<()>,
) -> Vec<String> {
    let client = redis::Client::open(endpoint).expect("Redis monitor barrier client");
    let mut connection = client
        .get_multiplexed_async_connection()
        .await
        .expect("Redis monitor barrier connection");
    let response: String = redis::cmd("PING")
        .arg(MONITOR_BARRIER)
        .query_async(&mut connection)
        .await
        .expect("Redis monitor barrier response");
    assert_eq!(response, MONITOR_BARRIER);
    task.await
        .expect("Redis command monitor stopped at its barrier");
    Arc::try_unwrap(events)
        .expect("monitor task released event list")
        .into_inner()
        .expect("Redis monitor event lock")
}

const MONITOR_BARRIER: &str = "flektor-test-monitor-barrier";

fn redis_hash_tag(key: &str) -> &str {
    key.split_once('{')
        .and_then(|(_, value)| value.split_once('}'))
        .map(|(tag, _)| tag)
        .expect("Redis key has a hash tag")
}

#[tokio::test]
async fn two_hosts_share_flow_control_limits_and_release_idempotently() {
    // Arrange
    if !services_enabled() {
        eprintln!(
            "SKIP Redis flow-control conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let (first_plane, second_plane) = connect_hosts(&endpoint, &run_scope).await;
    let first_flow = RedisFlowControlStore::new(Arc::clone(&first_plane));
    let second_flow = RedisFlowControlStore::new(Arc::clone(&second_plane));
    let now = Utc::now();
    let (first_execution, first_context) = context("execution-first", now);
    let (second_execution, second_context) = context("execution-second", now);

    // Act
    let uncertain_admission = first_flow
        .admit(
            &first_context,
            admission_request(first_execution.clone(), now),
        )
        .await
        .expect("first Host admission");
    // Simulate the caller losing the reply after Redis committed the lease.
    drop(uncertain_admission);
    let retry_after_lost_reply = second_flow
        .admit(
            &first_context,
            admission_request(first_execution.clone(), now),
        )
        .await
        .expect("retry the same admission after an uncertain reply");
    let competing_admission = second_flow
        .admit(
            &second_context,
            admission_request(second_execution.clone(), now),
        )
        .await
        .expect("second Host admission");
    let release = ReleaseFlowControl {
        execution: first_execution,
        transition_id: "terminal-transition".into(),
    };
    second_flow
        .release_execution_once(&second_context, &release)
        .await
        .expect("first idempotent release");
    second_flow
        .release_execution_once(&second_context, &release)
        .await
        .expect("duplicate idempotent release");
    let retry_admission = second_flow
        .admit(&second_context, admission_request(second_execution, now))
        .await
        .expect("admit after release");

    // Assert
    assert!(matches!(
        retry_after_lost_reply,
        FlowControlAdmission::Granted { .. }
    ));
    assert!(matches!(
        competing_admission,
        FlowControlAdmission::Rejected { .. }
    ));
    assert!(matches!(
        retry_admission,
        FlowControlAdmission::Granted { .. }
    ));
}

#[tokio::test]
async fn redis_release_and_cache_invalidation_batch_large_key_sets() {
    if !services_enabled() {
        eprintln!("SKIP Redis batch conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests");
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let (plane, _) = connect_hosts(&endpoint, &run_scope).await;
    let flow = RedisFlowControlStore::new(Arc::clone(&plane));
    let cache_control = RedisCacheControl::new(Arc::clone(&plane));
    let now = Utc::now();
    let (execution, execution_context) = context("large-release", now);
    let key_count = 5_000;

    for index in 0..key_count {
        let mut request = admission_request(execution.clone(), now);
        request.key = Some(format!("release-{index}"));
        let admission = flow
            .admit(&execution_context, request)
            .await
            .expect("seed flow-control lease");
        assert!(matches!(admission, FlowControlAdmission::Granted { .. }));
    }

    let (release_events, release_monitor) = start_command_monitor(&endpoint).await;
    flow.release_execution(&execution_context, execution.clone())
        .await
        .expect("release all matching leases");
    let release_events = stop_command_monitor(&endpoint, release_events, release_monitor).await;
    let scan_commands = release_events
        .iter()
        .filter(|event| event.contains("\"SCAN\""))
        .count();
    let eval_commands = release_events
        .iter()
        .filter(|event| event.contains("\"EVALSHA\""))
        .count();
    let mut in_pipeline = false;
    let mut pipeline_count = 0;
    for event in &release_events {
        if event.contains("\"SCAN\"") {
            in_pipeline = false;
            continue;
        }
        if event.contains("[0 lua]") {
            continue;
        }
        let is_eval = event.contains("\"EVALSHA\"");
        if is_eval && !in_pipeline {
            pipeline_count += 1;
        }
        in_pipeline = is_eval;
    }
    assert_eq!(eval_commands, key_count);
    assert!(pipeline_count > 0);
    assert!(pipeline_count <= key_count.div_ceil(128));
    assert_eq!(pipeline_count, scan_commands);

    let (replacement, replacement_context) = context("replacement-release", now);
    for index in 0..key_count {
        let mut request = admission_request(replacement.clone(), now);
        request.key = Some(format!("release-{index}"));
        let admission = flow
            .admit(&replacement_context, request)
            .await
            .expect("verify released lease can be reacquired");
        assert!(matches!(admission, FlowControlAdmission::Granted { .. }));
    }

    let member_count = 4_096;
    let index_name = "large-index";
    let member_keys = (0..member_count)
        .map(|index| {
            cache_family_key(
                "test",
                &run_scope,
                &execution_context,
                "cache",
                &format!("member-{index}"),
            )
        })
        .collect::<Vec<_>>();
    let index_key = cache_family_key(
        "test",
        &run_scope,
        &execution_context,
        "cache_index",
        index_name,
    );
    let scope_tag = redis_hash_tag(&index_key);
    assert!(
        member_keys
            .iter()
            .all(|key| redis_hash_tag(key) == scope_tag)
    );

    let client = redis::Client::open(endpoint.as_str()).expect("raw test Redis client");
    let mut connection = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw test Redis connection");
    let mut set_members = redis::cmd("MSET");
    for key in &member_keys {
        set_members.arg(key).arg("cached");
    }
    let _: String = set_members
        .query_async(&mut connection)
        .await
        .expect("seed cache values");
    let mut add_index = redis::cmd("SADD");
    add_index.arg(&index_key).arg(&member_keys);
    let added: usize = add_index
        .query_async(&mut connection)
        .await
        .expect("seed cache index");
    assert_eq!(added, member_count);

    let (invalidation_events, invalidation_monitor) = start_command_monitor(&endpoint).await;
    cache_control
        .invalidate_index(&execution_context, index_name)
        .await
        .expect("invalidate full cache index");
    let invalidation_events =
        stop_command_monitor(&endpoint, invalidation_events, invalidation_monitor).await;
    let delete_commands = invalidation_events
        .iter()
        .filter(|event| event.contains("\"DEL\""))
        .count();
    let remaining_members: i64 = redis::cmd("EXISTS")
        .arg(&member_keys)
        .query_async(&mut connection)
        .await
        .expect("count remaining cache values");
    let remaining_index: i64 = redis::cmd("EXISTS")
        .arg(&index_key)
        .query_async(&mut connection)
        .await
        .expect("check cache index removal");

    assert_eq!(delete_commands, member_count.div_ceil(256) + 1);
    assert_eq!(remaining_members, 0);
    assert_eq!(remaining_index, 0);
}

#[tokio::test]
async fn flow_control_timeout_fails_closed_and_retry_does_not_overgrant() {
    // Arrange
    if !services_enabled() {
        eprintln!(
            "SKIP Redis timeout conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let options = RedisOptions::new(&endpoint)
        .expect("Redis endpoint")
        .with_scope("test", &run_scope)
        .with_timeouts(Duration::from_secs(1), Duration::from_millis(100))
        .expect("bounded timeout options");
    let plane = RedisControlPlane::connect(options, &TestSecretResolver)
        .await
        .expect("connect timeout test Host");
    let flow = RedisFlowControlStore::new(Arc::clone(&plane));
    let now = Utc::now();
    let (execution, execution_context) = context("timeout-retry", now);
    let (competing_execution, competing_context) = context("timeout-competitor", now);
    let raw_client = redis::Client::open(endpoint.as_str()).expect("raw test Redis client");
    let mut raw_connection = raw_client
        .get_multiplexed_async_connection()
        .await
        .expect("raw test Redis connection");
    let _: String = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(1_000)
        .query_async(&mut raw_connection)
        .await
        .expect("pause Redis commands for timeout injection");

    // Act
    let timed_out = TimeTimeout(
        Duration::from_secs(2),
        flow.admit(
            &execution_context,
            admission_request(execution.clone(), now),
        ),
    )
    .await
    .expect("Redis command timeout remains bounded");
    unpause_redis(&endpoint).await;
    let retried = flow
        .admit(&execution_context, admission_request(execution, now))
        .await
        .expect("retry the timed-out admission");
    let competing = flow
        .admit(
            &competing_context,
            admission_request(competing_execution, now),
        )
        .await
        .expect("check global limit after retry");

    // Assert
    assert!(matches!(timed_out, Err(CoreError::Store { .. })));
    assert!(matches!(retried, FlowControlAdmission::Granted { .. }));
    assert!(matches!(competing, FlowControlAdmission::Rejected { .. }));
}

#[tokio::test]
async fn flow_control_lost_response_retry_does_not_overgrant() {
    // Arrange
    if !services_enabled() {
        eprintln!(
            "SKIP Redis lost-response conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let (proxy_endpoint, dropped_response, proxy_task) = start_response_drop_proxy(&endpoint).await;
    let options = RedisOptions::new(proxy_endpoint)
        .expect("proxied Redis endpoint")
        .with_scope("test", &run_scope)
        .with_timeouts(Duration::from_secs(1), Duration::from_millis(500))
        .expect("bounded timeout options");
    let plane = RedisControlPlane::connect(options, &TestSecretResolver)
        .await
        .expect("connect through response-drop proxy");
    let flow = RedisFlowControlStore::new(Arc::clone(&plane));
    let now = Utc::now();
    let (execution, execution_context) = context("lost-response", now);
    let (competing_execution, competing_context) = context("lost-response-competitor", now);

    // Act
    let uncertain = TimeTimeout(
        Duration::from_secs(3),
        flow.admit(
            &execution_context,
            admission_request(execution.clone(), now),
        ),
    )
    .await
    .expect("lost response does not hang the caller");
    let retried = flow
        .admit(&execution_context, admission_request(execution, now))
        .await
        .expect("retry the same lease after the lost reply");
    let competing = flow
        .admit(
            &competing_context,
            admission_request(competing_execution, now),
        )
        .await
        .expect("check quota after retry");
    proxy_task.abort();

    // Assert
    assert!(matches!(uncertain, Err(CoreError::Store { .. })));
    assert!(!dropped_response.load(Ordering::Acquire));
    assert!(matches!(retried, FlowControlAdmission::Granted { .. }));
    assert!(matches!(competing, FlowControlAdmission::Rejected { .. }));
}

#[tokio::test]
async fn flow_control_singleton_confirm_and_release_are_atomic_between_hosts() {
    // Arrange
    if !services_enabled() {
        eprintln!(
            "SKIP Redis singleton conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let (first_plane, second_plane) = connect_hosts(&endpoint, &run_scope).await;
    let first = RedisFlowControlStore::new(first_plane);
    let second = RedisFlowControlStore::new(second_plane);
    let now = Utc::now();
    let (first_execution, first_context) = context("singleton-first", now);
    let (second_execution, second_context) = context("singleton-second", now);
    let (third_execution, third_context) = context("singleton-third", now);
    let mut first_request = admission_request(first_execution.clone(), now);
    first_request.directive = FlowControlDirective::Singleton {
        mode: FlowControlSingletonMode::Cancel,
    };
    first_request.key = Some("shared-singleton".into());
    let mut second_request = admission_request(second_execution.clone(), now);
    second_request.directive = first_request.directive.clone();
    second_request.key = first_request.key.clone();
    let mut third_request = admission_request(third_execution, now);
    third_request.directive = FlowControlDirective::Singleton {
        mode: FlowControlSingletonMode::Skip,
    };
    third_request.key = first_request.key.clone();

    // Act
    let first_admission = first
        .admit(&first_context, first_request)
        .await
        .expect("first singleton admission");
    let second_admission = second
        .admit(&second_context, second_request)
        .await
        .expect("second Host replaces the singleton");
    let second_lease = second_admission
        .granted_lease()
        .expect("second singleton lease")
        .clone();
    second
        .confirm(&second_context, second_lease.clone())
        .await
        .expect("confirm singleton lease");
    second
        .release(&second_context, second_lease)
        .await
        .expect("release confirmed singleton lease");
    let third_admission = first
        .admit(&third_context, third_request)
        .await
        .expect("admit after confirmed lease release");

    // Assert
    assert!(matches!(
        first_admission,
        FlowControlAdmission::Granted { .. }
    ));
    assert!(matches!(
        second_admission,
        FlowControlAdmission::Granted {
            replaced: Some(ref previous),
            ..
        } if previous == &first_execution
    ));
    assert!(matches!(
        third_admission,
        FlowControlAdmission::Granted { .. }
    ));
}

#[tokio::test]
async fn flow_control_rate_limits_and_throttle_share_quota_between_hosts() {
    // Arrange
    if !services_enabled() {
        eprintln!("SKIP Redis quota conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests");
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let (first_plane, second_plane) = connect_hosts(&endpoint, &run_scope).await;
    let first = RedisFlowControlStore::new(first_plane);
    let second = RedisFlowControlStore::new(second_plane);
    let now = Utc::now();
    let (rate_one_execution, rate_one_context) = context("rate-limit-one", now);
    let (rate_two_execution, rate_two_context) = context("rate-limit-two", now);
    let (throttle_one_execution, throttle_one_context) = context("throttle-one", now);
    let (throttle_two_execution, throttle_two_context) = context("throttle-two", now);
    let (throttle_three_execution, throttle_three_context) = context("throttle-three", now);
    let mut rate_one = admission_request(rate_one_execution, now);
    rate_one.directive = FlowControlDirective::RateLimit {
        limit: 1,
        period_ms: 60_000,
    };
    rate_one.key = Some("shared-rate-limit".into());
    let mut rate_two = admission_request(rate_two_execution, now);
    rate_two.directive = rate_one.directive.clone();
    rate_two.key = rate_one.key.clone();
    let mut throttle_one = admission_request(throttle_one_execution, now);
    throttle_one.directive = FlowControlDirective::Throttle {
        limit: 1,
        period_ms: 60_000,
        burst: 1,
    };
    throttle_one.key = Some("shared-throttle".into());
    let mut throttle_two = admission_request(throttle_two_execution, now);
    throttle_two.directive = throttle_one.directive.clone();
    throttle_two.key = throttle_one.key.clone();
    let mut throttle_three = admission_request(throttle_three_execution, now);
    throttle_three.directive = throttle_one.directive.clone();
    throttle_three.key = throttle_one.key.clone();

    // Act
    let rate_one = first
        .admit(&rate_one_context, rate_one)
        .await
        .expect("first rate-limit admission");
    let rate_two = second
        .admit(&rate_two_context, rate_two)
        .await
        .expect("second rate-limit admission");
    let throttle_one = first
        .admit(&throttle_one_context, throttle_one)
        .await
        .expect("first throttle admission");
    let throttle_two = second
        .admit(&throttle_two_context, throttle_two)
        .await
        .expect("second throttle admission within burst");
    let throttle_three = second
        .admit(&throttle_three_context, throttle_three)
        .await
        .expect("third throttle admission exceeds burst");

    // Assert
    assert!(matches!(rate_one, FlowControlAdmission::Granted { .. }));
    assert!(matches!(rate_two, FlowControlAdmission::Rejected { .. }));
    assert!(matches!(throttle_one, FlowControlAdmission::Granted { .. }));
    assert!(matches!(throttle_two, FlowControlAdmission::Granted { .. }));
    assert!(matches!(
        throttle_three,
        FlowControlAdmission::Rejected { .. }
    ));
}

#[tokio::test]
async fn cache_rejects_incomplete_envelopes_and_invalidates_indexed_values() {
    // Arrange
    if !services_enabled() {
        eprintln!("SKIP Redis cache conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests");
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let (plane, _) = connect_hosts(&endpoint, &run_scope).await;
    let cache = RedisCacheProvider::new(Arc::clone(&plane));
    let cache_control = RedisCacheControl::new(Arc::clone(&plane));
    let now = Utc::now();
    let (_, context) = context("cache-execution", now);
    let raw_client = redis::Client::open(endpoint.as_str()).expect("raw test Redis client");
    let mut raw_connection = raw_client
        .get_multiplexed_async_connection()
        .await
        .expect("raw test Redis connection");
    let corrupt_key = cache_key("test", &run_scope, &context, "corrupt");

    // Act
    let _: () = raw_connection
        .set(&corrupt_key, "FLK")
        .await
        .expect("write incomplete cache envelope");
    let corrupt_value = cache
        .get(&context, "corrupt")
        .await
        .expect("read incomplete envelope");
    cache
        .set(
            &context,
            "indexed-cache",
            b"cache payload".to_vec(),
            ChronoDuration::seconds(30),
        )
        .await
        .expect("store bounded-TTL cache value");
    let ttl_ms: i64 = raw_connection
        .pttl(cache_key("test", &run_scope, &context, "indexed-cache"))
        .await
        .expect("read cache TTL");
    let generation_before = cache_control
        .generation(&context, "orders")
        .await
        .expect("read initial cache generation");
    cache_control
        .add_member(&context, "orders", "indexed-cache")
        .await
        .expect("index cache key");
    let generation_after = cache_control
        .invalidate_index(&context, "orders")
        .await
        .expect("invalidate cache index");
    let cached_after_invalidation = cache
        .get(&context, "indexed-cache")
        .await
        .expect("read invalidated value");
    cache
        .set(
            &context,
            "expired-cache",
            b"short-lived payload".to_vec(),
            ChronoDuration::seconds(30),
        )
        .await
        .expect("store expiring cache value");
    let expired_key = cache_key("test", &run_scope, &context, "expired-cache");
    let expired_now: bool = raw_connection
        .pexpire(&expired_key, 0)
        .await
        .expect("expire cache value in Redis");
    let expired_value = cache
        .get(&context, "expired-cache")
        .await
        .expect("read expired cache value");

    // Assert
    assert_eq!(corrupt_value, None);
    assert!((1..=30_000).contains(&ttl_ms));
    assert_eq!(generation_after, generation_before + 1);
    assert_eq!(cached_after_invalidation, None);
    assert!(expired_now);
    assert_eq!(expired_value, None);
}

#[tokio::test]
async fn flow_control_debounce_expires_and_cancelled_admission_can_retry() {
    // Arrange
    if !services_enabled() {
        eprintln!(
            "SKIP Redis flow-control expiry conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let (first_plane, second_plane) = connect_hosts(&endpoint, &run_scope).await;
    let flow = RedisFlowControlStore::new(Arc::clone(&first_plane));
    let flusher = RedisFlowControlStore::new(second_plane);
    let now = Utc::now();
    let (execution, debounce_context) = context("debounce-expiry", now);
    let request = FlowControlAdmissionRequest {
        namespace: "test".into(),
        environment: "production".into(),
        workflow_id: "orders".into(),
        directive: FlowControlDirective::Debounce {
            period_ms: 100,
            timeout_ms: 500,
        },
        key: None,
        execution: execution.clone(),
        now,
        payload: Some(json!({"order": "redacted"})),
        idempotency_key: Some("debounce-expiry".into()),
    };
    let raw_client = redis::Client::open(endpoint.as_str()).expect("raw test Redis client");
    let mut raw_connection = raw_client
        .get_multiplexed_async_connection()
        .await
        .expect("raw test Redis connection");

    // Act
    let admission = flow
        .admit(&debounce_context, request)
        .await
        .expect("defer debounce admission");
    let token = match admission {
        FlowControlAdmission::Deferred { token, .. } => token,
        other => panic!("expected deferred debounce admission, found {other:?}"),
    };
    let keys: Vec<String> = raw_connection
        .keys(format!("flektor:v1:test:{run_scope}:flow_control:*"))
        .await
        .expect("find scoped flow-control key");
    assert_eq!(keys.len(), 1);
    let expired: bool = raw_connection
        .pexpire(&keys[0], 0)
        .await
        .expect("expire debounce state in Redis");
    let flushed = flusher
        .flush_debounce(&debounce_context, &token, now + ChronoDuration::seconds(1))
        .await
        .expect("flush expired debounce state");
    let (_, cancelled_context) = context("flow-control-cancel", now);
    cancelled_context.cancellation.cancel();
    let cancelled = flow
        .admit(
            &cancelled_context,
            admission_request(
                ExecutionRef::new("flow-control-cancel", "run-0").expect("execution ref"),
                now,
            ),
        )
        .await;
    let (_, retry_context) = context("flow-control-cancel", now);
    let retried = flow
        .admit(
            &retry_context,
            admission_request(
                ExecutionRef::new("flow-control-cancel", "run-0").expect("execution ref"),
                now,
            ),
        )
        .await
        .expect("retry cancelled admission idempotently");

    // Assert
    assert!(expired);
    assert_eq!(flushed, None);
    assert!(matches!(cancelled, Err(CoreError::Store { .. })));
    assert!(matches!(retried, FlowControlAdmission::Granted { .. }));
}

#[tokio::test]
async fn circuit_breaker_shares_open_and_half_open_state_between_hosts() {
    // Arrange
    if !services_enabled() {
        eprintln!(
            "SKIP Redis circuit-breaker conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let (first_plane, second_plane) = connect_hosts(&endpoint, &run_scope).await;
    let first = RedisCircuitBreakerStore::new(Arc::clone(&first_plane));
    let second = RedisCircuitBreakerStore::new(Arc::clone(&second_plane));
    let policy = CircuitBreakerPolicy {
        group: "payments".into(),
        threshold: 1,
        open_for_ms: 1_000,
        key: None,
    };
    let now = Utc::now();
    let (_, first_context) = context("breaker-first", now);
    let (_, second_context) = context("breaker-second", now);

    // Act
    let initially_allowed = first
        .allow(&first_context, "shared", &policy)
        .await
        .expect("initial breaker admission");
    first
        .record(&first_context, "shared", false, &policy)
        .await
        .expect("record shared breaker failure");
    let rejected_while_open = second
        .allow(&second_context, "shared", &policy)
        .await
        .expect("read shared open breaker");
    let half_open_at = now + ChronoDuration::milliseconds(1_001);
    let (_, half_open_context) = context("breaker-probe", half_open_at);
    let probe_allowed = second
        .allow(&half_open_context, "shared", &policy)
        .await
        .expect("claim half-open probe");
    let concurrent_probe_allowed = first
        .allow(&first_context, "shared", &policy)
        .await
        .expect("reject concurrent half-open probe");
    second
        .record(&half_open_context, "shared", true, &policy)
        .await
        .expect("close breaker after successful probe");
    let allowed_after_recovery = first
        .allow(&first_context, "shared", &policy)
        .await
        .expect("allow after breaker recovery");

    // Assert
    assert!(initially_allowed);
    assert!(!rejected_while_open);
    assert!(probe_allowed);
    assert!(!concurrent_probe_allowed);
    assert!(allowed_after_recovery);
}

#[tokio::test]
async fn circuit_breaker_failure_window_resets_and_allows_one_concurrent_probe() {
    // Arrange
    if !services_enabled() {
        eprintln!(
            "SKIP Redis breaker window conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let (first_plane, second_plane) = connect_hosts(&endpoint, &run_scope).await;
    let first = RedisCircuitBreakerStore::new(Arc::clone(&first_plane));
    let second = RedisCircuitBreakerStore::new(Arc::clone(&second_plane));
    let policy = CircuitBreakerPolicy {
        group: "window".into(),
        threshold: 2,
        open_for_ms: 1_000,
        key: None,
    };
    let now = Utc::now();
    let (_, initial_context) = context("window-first", now);

    // Act
    let first_allowed = first
        .allow(&initial_context, "window", &policy)
        .await
        .expect("initial circuit admission");
    first
        .record(&initial_context, "window", false, &policy)
        .await
        .expect("record first failure");
    let (_, after_window_context) =
        context("window-second", now + ChronoDuration::milliseconds(1_001));
    let after_window_allowed = second
        .allow(&after_window_context, "window", &policy)
        .await
        .expect("admit after failure window expires");
    second
        .record(&after_window_context, "window", false, &policy)
        .await
        .expect("record first failure in new window");
    let (_, open_context) = context("window-third", now + ChronoDuration::milliseconds(1_002));
    first
        .allow(&open_context, "window", &policy)
        .await
        .expect("allow second call in the reset window");
    first
        .record(&open_context, "window", false, &policy)
        .await
        .expect("open breaker at the new threshold");
    let (_, probe_one_context) = context(
        "window-probe-one",
        now + ChronoDuration::milliseconds(2_003),
    );
    let (_, probe_two_context) = context(
        "window-probe-two",
        now + ChronoDuration::milliseconds(2_003),
    );
    let (probe_one, probe_two) = tokio::join!(
        first.allow(&probe_one_context, "window", &policy),
        second.allow(&probe_two_context, "window", &policy),
    );
    let probe_one = probe_one.expect("first concurrent probe decision");
    let probe_two = probe_two.expect("second concurrent probe decision");

    // Assert
    assert!(first_allowed);
    assert!(after_window_allowed);
    assert_ne!(probe_one, probe_two);
}

#[tokio::test]
async fn workflow_circuit_breaker_shares_atomic_counters_across_four_hosts() {
    if !services_enabled() || !docker_available() {
        eprintln!(
            "SKIP Redis workflow circuit-breaker conformance: Docker is unavailable or FLEKTOR_TEST_SERVICES is not set to 1"
        );
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let options = RedisOptions::new(&endpoint)
        .expect("Redis endpoint")
        .with_scope("test", run_scope)
        .with_timeouts(Duration::from_secs(1), Duration::from_millis(500))
        .expect("bounded Redis timeouts");
    let mut stores = Vec::new();
    for _ in 0..4 {
        let plane = RedisControlPlane::connect(options.clone(), &TestSecretResolver)
            .await
            .expect("connect concurrent Host control plane");
        stores.push(RedisWorkflowCircuitBreaker::new(plane));
    }
    let policy = WorkflowCircuitBreakerPolicy {
        failure: WorkflowCircuitBreakerFailurePolicy {
            threshold: 3,
            counter_window_ms: 60_000,
            open_for_ms: 60_000,
        },
        recovery: WorkflowCircuitBreakerRecoveryPolicy {
            threshold: 1,
            counter_window_ms: 60_000,
        },
        ..WorkflowCircuitBreakerPolicy::default()
    };
    let now = Utc::now();
    let (_, first_context) = context("workflow-breaker-host-1", now);
    let (_, second_context) = context("workflow-breaker-host-2", now);
    let (_, third_context) = context("workflow-breaker-host-3", now);
    let (_, fourth_context) = context("workflow-breaker-host-4", now);

    let (first, second, third, fourth) = tokio::join!(
        stores[0].record(
            &first_context,
            "shared-workflow-version",
            WorkflowCircuitBreakerMode::CountFailures,
            true,
            &policy,
        ),
        stores[1].record(
            &second_context,
            "shared-workflow-version",
            WorkflowCircuitBreakerMode::CountFailures,
            true,
            &policy,
        ),
        stores[2].record(
            &third_context,
            "shared-workflow-version",
            WorkflowCircuitBreakerMode::CountFailures,
            true,
            &policy,
        ),
        stores[3].record(
            &fourth_context,
            "shared-workflow-version",
            WorkflowCircuitBreakerMode::CountFailures,
            true,
            &policy,
        ),
    );
    assert!(first.is_ok() && second.is_ok() && third.is_ok() && fourth.is_ok());

    let snapshot = stores[0]
        .snapshot(&first_context, "shared-workflow-version")
        .await
        .expect("read shared breaker snapshot");
    assert_eq!(snapshot.state, WorkflowCircuitBreakerState::Open);
    assert_eq!(snapshot.failures, 4);

    let (first, second, third, fourth) = tokio::join!(
        stores[0].admit(&first_context, "shared-workflow-version", &policy),
        stores[1].admit(&second_context, "shared-workflow-version", &policy),
        stores[2].admit(&third_context, "shared-workflow-version", &policy),
        stores[3].admit(&fourth_context, "shared-workflow-version", &policy),
    );
    assert!(
        [
            first.expect("first Host reads open state").admitted,
            second.expect("second Host reads open state").admitted,
            third.expect("third Host reads open state").admitted,
            fourth.expect("fourth Host reads open state").admitted,
        ]
        .iter()
        .all(|admitted| !admitted)
    );
}

#[tokio::test]
async fn workflow_circuit_breaker_uses_cluster_slot_across_four_hosts() {
    if !services_enabled() || !docker_available() {
        eprintln!(
            "SKIP Redis Cluster workflow circuit-breaker conformance: Docker is unavailable or FLEKTOR_TEST_SERVICES is not set to 1"
        );
        return;
    }
    let Some((_container, endpoint, run_scope)) = start_redis_cluster().await else {
        return;
    };
    let options = RedisOptions::new(&endpoint)
        .expect("Redis Cluster discovery endpoint")
        .with_scope("test", run_scope)
        .with_timeouts(Duration::from_secs(3), Duration::from_secs(2))
        .expect("bounded cluster timeouts")
        .with_cluster_mode();
    let mut stores = Vec::new();
    for _ in 0..4 {
        let plane = RedisControlPlane::connect(options.clone(), &TestSecretResolver)
            .await
            .expect("connect Host to Redis Cluster");
        stores.push(RedisWorkflowCircuitBreaker::new(plane));
    }
    let policy = WorkflowCircuitBreakerPolicy {
        failure: WorkflowCircuitBreakerFailurePolicy {
            threshold: 3,
            counter_window_ms: 60_000,
            open_for_ms: 60_000,
        },
        ..WorkflowCircuitBreakerPolicy::default()
    };
    let now = Utc::now();
    let (_, first_context) = context("cluster-breaker-host-1", now);
    let (_, second_context) = context("cluster-breaker-host-2", now);
    let (_, third_context) = context("cluster-breaker-host-3", now);
    let (_, fourth_context) = context("cluster-breaker-host-4", now);

    let (first, second, third, fourth) = tokio::join!(
        stores[0].record(
            &first_context,
            "shared-workflow-version",
            WorkflowCircuitBreakerMode::CountFailures,
            true,
            &policy,
        ),
        stores[1].record(
            &second_context,
            "shared-workflow-version",
            WorkflowCircuitBreakerMode::CountFailures,
            true,
            &policy,
        ),
        stores[2].record(
            &third_context,
            "shared-workflow-version",
            WorkflowCircuitBreakerMode::CountFailures,
            true,
            &policy,
        ),
        stores[3].record(
            &fourth_context,
            "shared-workflow-version",
            WorkflowCircuitBreakerMode::CountFailures,
            true,
            &policy,
        ),
    );
    assert!(first.is_ok() && second.is_ok() && third.is_ok() && fourth.is_ok());
    let snapshot = stores[0]
        .snapshot(&first_context, "shared-workflow-version")
        .await
        .expect("read shared cluster breaker");
    assert_eq!(snapshot.state, WorkflowCircuitBreakerState::Open);
    assert_eq!(snapshot.failures, 4);
}

#[tokio::test]
async fn circuit_breaker_replay_uses_durable_admission_after_redis_is_lost() {
    // Arrange
    if !services_enabled() {
        eprintln!(
            "SKIP Redis breaker replay conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let (_container, endpoint, run_scope) = start_redis().await;
    let (plane, _) = connect_hosts(&endpoint, &run_scope).await;
    let decisions = Arc::new(TestDecisionStore::default());
    let store = RedisCircuitBreakerStore::new(Arc::clone(&plane)).with_decision_store(decisions);
    let now = Utc::now();
    let (_, context) = context("breaker-replay", now);
    let policy = CircuitBreakerPolicy {
        group: "replay".into(),
        threshold: 1,
        open_for_ms: 30_000,
        key: None,
    };
    let key = "orders:replay";
    let fingerprint = format!("sha256:{}", "c".repeat(64));

    // Act
    let initial = store
        .allow_for_invocation(&context, key, &policy, &fingerprint)
        .await
        .expect("persist initial breaker admission");
    store
        .record(&context, key, false, &policy)
        .await
        .expect("open current Redis breaker state");
    let raw_client = redis::Client::open(endpoint.as_str()).expect("raw test Redis client");
    let mut raw_connection = raw_client
        .get_multiplexed_async_connection()
        .await
        .expect("raw test Redis connection");
    let shutdown: Result<(), _> = redis::cmd("SHUTDOWN")
        .arg("NOSAVE")
        .query_async(&mut raw_connection)
        .await;
    assert!(
        shutdown.is_err(),
        "Redis shutdown closes its control connection"
    );
    let replay = store
        .allow_for_invocation(&context, key, &policy, &fingerprint)
        .await
        .expect("reuse the durable admission without Redis");

    // Assert
    assert!(initial);
    assert!(replay);
}

#[tokio::test]
async fn unavailable_redis_fails_readiness_and_flow_control_closed() {
    // Arrange
    if !services_enabled() {
        eprintln!(
            "SKIP Redis fail-closed conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let (container, endpoint, run_scope) = start_redis().await;
    let (plane, _) = connect_hosts(&endpoint, &run_scope).await;
    let flow = RedisFlowControlStore::new(Arc::clone(&plane));
    let cache = RedisCacheProvider::new(Arc::clone(&plane));
    let breaker = RedisCircuitBreakerStore::new(Arc::clone(&plane));
    let now = Utc::now();
    let (execution, context) = context("unavailable-execution", now);
    container
        .stop_with_timeout(Some(1))
        .await
        .expect("stop Redis for fail-closed check");

    // Act
    let health = TimeTimeout(Duration::from_secs(5), plane.health()).await;
    let unavailable_admission = TimeTimeout(
        Duration::from_secs(5),
        flow.admit(&context, admission_request(execution, now)),
    )
    .await;
    let unavailable_cache = cache.get(&context, "cache-key").await;
    let unavailable_breaker = breaker
        .allow(
            &context,
            "breaker-key",
            &CircuitBreakerPolicy {
                group: "unavailable".into(),
                threshold: 1,
                open_for_ms: 1_000,
                key: None,
            },
        )
        .await;

    // Assert
    assert!(matches!(health, Ok(Err(_)) | Err(_)));
    assert!(
        matches!(unavailable_admission, Ok(Err(CoreError::Store { .. }))),
        "unavailable Redis admission should fail with a retryable store error: {unavailable_admission:?}"
    );
    assert!(matches!(&unavailable_cache, Err(CoreError::Store { .. })));
    assert!(matches!(&unavailable_breaker, Err(CoreError::Store { .. })));
    let cache_error = unavailable_cache
        .expect_err("cache fails closed")
        .to_string();
    let breaker_error = unavailable_breaker
        .expect_err("breaker fails closed")
        .to_string();
    assert!(!cache_error.contains("cache-key"));
    assert!(!breaker_error.contains("breaker-key"));
}
