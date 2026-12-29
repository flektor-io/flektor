use base64::engine::general_purpose::STANDARD as EngineGeneralPurposeSTANDARD;
#[allow(
    deprecated,
    reason = "Keep the established ring provider until a post-quantum-capable provider migration is reviewed."
)]
use rustls::crypto::ring::default_provider as CryptoRingDefaultProvider;
use std::collections::BTreeMap;
use std::env::var as EnvVar;
use std::fs::read_to_string as FsReadToString;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpStream as NetTcpStream;
use tokio_rustls::server::TlsStream as ServerTlsStream;

use async_trait::async_trait;
use base64::Engine;
use flektor_connector_kubernetes_provider::KubernetesProvider;
use flektor_contracts::PINNED_ADDRESSES_METADATA_KEY;
use flektor_contracts::ports::{EgressPolicy, OriginRule};
use flektor_hosting_testkit::{
    ExternalExecutionHarness, FaultBehavior, FaultyHttpServer, MassCancellationHarness,
};
use flektor_plugin_sdk::{
    CancellationContext, ConnectorHostContext, ConnectorPackage, Invocation,
    InvocationExecutionJournalProvider, InvocationJournalClaim, InvocationJournalOutcome,
    InvocationReservation, InvocationReservationProvider, OperatorError, OperatorHandler,
    SecretHandleResolver,
};
use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use url::Url;

const API_TOKEN: &str = "kube-provider-secret-unique-sentinel";
const API_CERTIFICATE: &[u8] = include_bytes!("fixtures/kube-api-cert.der");
const API_PRIVATE_KEY: &[u8] = include_bytes!("fixtures/kube-api-key.der");
const API_CA_PEM: &[u8] = include_bytes!("fixtures/kube-api-ca.pem");

#[derive(Default)]
struct ReservationMetrics {
    acquired: AtomicUsize,
    released: AtomicUsize,
    retained: AtomicUsize,
}

struct TestReservations(Arc<ReservationMetrics>);

struct TestReservation(Arc<ReservationMetrics>);

type JournalEntries = BTreeMap<String, (i64, Option<Vec<u8>>)>;

#[derive(Default)]
struct JournalState {
    next_id: AtomicUsize,
    entries: Mutex<JournalEntries>,
}

struct TestJournalProvider(Arc<JournalState>);

#[async_trait]
impl InvocationReservationProvider for TestReservations {
    async fn acquire(
        &self,
        connector: &str,
        resource_scope: &str,
        max_concurrent: u32,
    ) -> Result<Box<dyn InvocationReservation>, OperatorError> {
        assert_eq!(connector, "kubernetes");
        assert!(resource_scope.starts_with("flektor-"));
        assert_eq!(max_concurrent, 1);
        self.0.acquired.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(TestReservation(Arc::clone(&self.0))))
    }
}

#[async_trait]
impl InvocationReservation for TestReservation {
    async fn release(self: Box<Self>) -> Result<(), OperatorError> {
        self.0.released.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn retain_on_uncertain(self: Box<Self>) -> Result<(), OperatorError> {
        self.0.retained.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[async_trait]
impl InvocationExecutionJournalProvider for TestJournalProvider {
    async fn claim(&self, fingerprint: &str) -> Result<InvocationJournalOutcome, OperatorError> {
        let mut entries = self
            .0
            .entries
            .lock()
            .map_err(|_| OperatorError::new("INTERNAL", "test journal is poisoned"))?;
        if let Some((_, Some(receipt))) = entries.get(fingerprint) {
            return Ok(InvocationJournalOutcome::Completed {
                receipt: receipt.clone(),
            });
        }
        if let Some((claim_id, None)) = entries.get(fingerprint) {
            return Ok(InvocationJournalOutcome::InProgress {
                claim: InvocationJournalClaim {
                    claim_id: *claim_id,
                    fingerprint: fingerprint.into(),
                },
            });
        }
        let claim_id = i64::try_from(self.0.next_id.fetch_add(1, Ordering::Relaxed) + 1)
            .map_err(|_| OperatorError::new("INTERNAL", "test journal id overflow"))?;
        entries.insert(fingerprint.into(), (claim_id, None));
        Ok(InvocationJournalOutcome::Claimed {
            claim: InvocationJournalClaim {
                claim_id,
                fingerprint: fingerprint.into(),
            },
        })
    }

    async fn complete(
        &self,
        claim: InvocationJournalClaim,
        receipt: Vec<u8>,
    ) -> Result<(), OperatorError> {
        let mut entries = self
            .0
            .entries
            .lock()
            .map_err(|_| OperatorError::new("INTERNAL", "test journal is poisoned"))?;
        let Some((claim_id, stored_receipt)) = entries.get_mut(&claim.fingerprint) else {
            return Err(OperatorError::new(
                "INTERNAL",
                "test journal claim is missing",
            ));
        };
        if *claim_id != claim.claim_id || stored_receipt.is_some() {
            return Err(OperatorError::new(
                "INTERNAL",
                "test journal claim is stale",
            ));
        }
        *stored_receipt = Some(receipt);
        Ok(())
    }

    async fn release(&self, claim: InvocationJournalClaim) -> Result<(), OperatorError> {
        let mut entries = self
            .0
            .entries
            .lock()
            .map_err(|_| OperatorError::new("INTERNAL", "test journal is poisoned"))?;
        if entries
            .get(&claim.fingerprint)
            .is_some_and(|(claim_id, receipt)| *claim_id == claim.claim_id && receipt.is_none())
        {
            entries.remove(&claim.fingerprint);
            Ok(())
        } else {
            Err(OperatorError::new(
                "INTERNAL",
                "test journal claim is stale",
            ))
        }
    }
}

struct KubeconfigSecret(String);

impl SecretHandleResolver for KubeconfigSecret {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "KUBECONFIG" {
            Ok(self.0.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "TEST.SECRET_MISSING",
                "fixture secret missing",
            ))
        }
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization != "org" {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        }
        self.resolve(handle)
    }
}

struct FixtureState {
    job: Option<Value>,
    network_policy: Option<Value>,
    posted_job: Option<Value>,
    posted_network_policy: Option<Value>,
    create_count: usize,
    network_policy_create_count: usize,
    delete_count: usize,
    network_policy_delete_count: usize,
    delete_failures_remaining: usize,
    fail_network_policy_create: bool,
    allow_access: bool,
    complete_jobs: bool,
    scheduling_failures: bool,
    deadline_exceeded: bool,
    container_exit_code: Option<i64>,
    stdout: String,
    stderr: String,
    requests: Vec<String>,
}

impl FixtureState {
    fn completed(stdout: impl Into<String>) -> Self {
        Self {
            job: None,
            network_policy: None,
            posted_job: None,
            posted_network_policy: None,
            create_count: 0,
            network_policy_create_count: 0,
            delete_count: 0,
            network_policy_delete_count: 0,
            delete_failures_remaining: 0,
            fail_network_policy_create: false,
            allow_access: true,
            complete_jobs: true,
            scheduling_failures: false,
            deadline_exceeded: false,
            container_exit_code: Some(0),
            stdout: stdout.into(),
            stderr: "fixture-stderr".into(),
            requests: Vec::new(),
        }
    }
}

struct ApiFixture {
    server: Url,
    state: Arc<Mutex<FixtureState>>,
    job_created: Arc<Notify>,
    task: JoinHandle<()>,
}

impl ApiFixture {
    #[expect(
        deprecated,
        reason = "the test TLS fixture explicitly selects ring because feature unification can enable multiple providers"
    )]
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn start(state: FixtureState) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind Kubernetes API fixture");
        let address: SocketAddr = listener.local_addr().expect("fixture address");
        let server_config =
            ServerConfig::builder_with_provider(Arc::new(CryptoRingDefaultProvider()))
                .with_safe_default_protocol_versions()
                .expect("safe TLS versions")
                .with_no_client_auth()
                .with_single_cert(
                    vec![CertificateDer::from(API_CERTIFICATE.to_vec())],
                    PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(API_PRIVATE_KEY.to_vec())),
                )
                .expect("fixture certificate and private key");
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let state = Arc::new(Mutex::new(state));
        let job_created = Arc::new(Notify::new());
        let task_state = Arc::clone(&state);
        let task_notify = Arc::clone(&job_created);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                let state = Arc::clone(&task_state);
                let job_created = Arc::clone(&task_notify);
                tokio::spawn(async move {
                    let Ok(mut stream) = acceptor.accept(socket).await else {
                        return;
                    };
                    let Some((method, path, body, raw_request)) =
                        Self::read_request(&mut stream).await
                    else {
                        return;
                    };
                    let response =
                        Self::route(&method, &path, &body, &raw_request, &state, &job_created);
                    let header = format!(
                        "HTTP/1.1 {} {}\r\ncontent-type: {}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        response.status,
                        response.reason,
                        response.content_type,
                        response.body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&response.body).await;
                });
            }
        });
        Self {
            server: Url::parse(&format!("https://{address}/")).expect("fixture URL"),
            state,
            job_created,
            task,
        }
    }

    async fn read_request(
        stream: &mut ServerTlsStream<NetTcpStream>,
    ) -> Option<(String, String, Vec<u8>, String)> {
        let mut request = Vec::new();
        let mut chunk = [0; 4096];
        let mut header_end = None;
        let mut content_length = 0;
        loop {
            let read = stream.read(&mut chunk).await.ok()?;
            if read == 0 {
                return None;
            }
            request.extend_from_slice(&chunk[..read]);
            if header_end.is_none() {
                header_end = request.windows(4).position(|window| window == b"\r\n\r\n");
                if let Some(end) = header_end {
                    let headers = String::from_utf8_lossy(&request[..end]);
                    content_length = headers
                        .lines()
                        .filter_map(|line| line.split_once(':'))
                        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                        .unwrap_or_default();
                }
            }
            if header_end.is_some_and(|end| request.len() >= end + 4 + content_length) {
                break;
            }
        }
        let end = header_end?;
        let raw_request = String::from_utf8_lossy(&request).into_owned();
        let request_line = String::from_utf8_lossy(&request[..end]);
        let mut words = request_line.lines().next()?.split_whitespace();
        let method = words.next()?.to_owned();
        let path = words.next()?.to_owned();
        Some((method, path, request[end + 4..].to_vec(), raw_request))
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn route(
        method: &str,
        path: &str,
        body: &[u8],
        raw_request: &str,
        state: &Arc<Mutex<FixtureState>>,
        job_created: &Arc<Notify>,
    ) -> FixtureResponse {
        let base_path = path.split('?').next().unwrap_or(path);
        let mut state = state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.requests.push(raw_request.to_ascii_lowercase());
        if method == "GET" && base_path == "/version" {
            return FixtureResponse::json(200, &json!({"gitVersion": "v1.34.0"}));
        }
        if method == "POST" && base_path == "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews"
        {
            return FixtureResponse::json(201, &json!({"status": {"allowed": state.allow_access}}));
        }
        if method == "POST"
            && base_path == "/apis/networking.k8s.io/v1/namespaces/jobs/networkpolicies"
        {
            if state.fail_network_policy_create {
                return FixtureResponse::json(403, &json!({"kind": "Status", "code": 403}));
            }
            let Ok(policy) = serde_json::from_slice::<Value>(body) else {
                return FixtureResponse::json(400, &json!({"status": "Failure"}));
            };
            if state.network_policy.is_some() {
                return FixtureResponse::json(409, &json!({"status": "Failure"}));
            }
            state.network_policy_create_count += 1;
            state.posted_network_policy = Some(policy.clone());
            state.network_policy = Some(policy.clone());
            return FixtureResponse::json(201, &policy);
        }
        if method == "GET"
            && base_path.starts_with("/apis/networking.k8s.io/v1/namespaces/jobs/networkpolicies/")
        {
            return state.network_policy.clone().map_or_else(
                || FixtureResponse::json(404, &json!({"kind": "Status", "code": 404})),
                |policy| FixtureResponse::json(200, &policy),
            );
        }
        if method == "DELETE"
            && base_path.starts_with("/apis/networking.k8s.io/v1/namespaces/jobs/networkpolicies/")
        {
            state.network_policy_delete_count += 1;
            state.network_policy = None;
            return FixtureResponse::json(200, &json!({"kind": "Status", "status": "Success"}));
        }
        if method == "POST" && base_path == "/apis/batch/v1/namespaces/jobs/jobs" {
            if state.network_policy.is_none() {
                return FixtureResponse::json(403, &json!({"kind": "Status", "code": 403}));
            }
            let Ok(mut job) = serde_json::from_slice::<Value>(body) else {
                return FixtureResponse::json(400, &json!({"status": "Failure"}));
            };
            if !Self::network_policy_applies_before_job(
                state
                    .network_policy
                    .as_ref()
                    .expect("checked policy presence"),
                &job,
            ) {
                return FixtureResponse::json(403, &json!({"kind": "Status", "code": 403}));
            }
            if state.job.is_some() {
                return FixtureResponse::json(409, &json!({"status": "Failure"}));
            }
            state.create_count += 1;
            state.posted_job = Some(job.clone());
            if state.scheduling_failures {
                job["status"] = json!({"conditions": [{"type": "Failed", "status": "True"}]});
            } else if state.deadline_exceeded {
                job["status"] = json!({
                    "conditions": [{
                        "type": "Failed",
                        "status": "True",
                        "reason": "DeadlineExceeded"
                    }]
                });
            } else if state
                .container_exit_code
                .is_some_and(|exit_code| exit_code != 0)
            {
                job["status"] = json!({"failed": 1});
            } else if state.complete_jobs {
                job["status"] = json!({"conditions": [{"type": "Complete", "status": "True"}]});
            }
            state.job = Some(job.clone());
            job_created.notify_one();
            return FixtureResponse::json(201, &job);
        }
        if method == "GET" && base_path.starts_with("/apis/batch/v1/namespaces/jobs/jobs/") {
            return state.job.clone().map_or_else(
                || FixtureResponse::json(404, &json!({"kind": "Status", "code": 404})),
                |job| FixtureResponse::json(200, &job),
            );
        }
        if method == "DELETE" && base_path.starts_with("/apis/batch/v1/namespaces/jobs/jobs/") {
            if state.delete_failures_remaining > 0 {
                state.delete_failures_remaining -= 1;
                return FixtureResponse::json(500, &json!({"kind": "Status", "code": 500}));
            }
            state.delete_count += 1;
            state.job = None;
            return FixtureResponse::json(200, &json!({"kind": "Status", "status": "Success"}));
        }
        if method == "GET" && base_path == "/api/v1/namespaces/jobs/pods" {
            let Some(job_name) = state
                .job
                .as_ref()
                .and_then(|job| job.pointer("/metadata/name"))
                .and_then(Value::as_str)
            else {
                return FixtureResponse::json(404, &json!({"kind": "Status", "code": 404}));
            };
            let Some(invocation_label) = state
                .job
                .as_ref()
                .and_then(|job| {
                    job.pointer("/spec/template/metadata/labels/flektor.io~1invocation")
                })
                .and_then(Value::as_str)
            else {
                return FixtureResponse::json(404, &json!({"kind": "Status", "code": 404}));
            };
            let pod_status = if state.scheduling_failures {
                json!({"conditions": [{"type": "PodScheduled", "status": "False", "reason": "Unschedulable"}]})
            } else {
                json!({"containerStatuses": [{"state": {"terminated": {"exitCode": state.container_exit_code.unwrap_or_default()}}}]})
            };
            return FixtureResponse::json(
                200,
                &json!({
                    "items": [{
                    "metadata": {"name": "fixture-pod", "labels": {
                        "job-name": job_name,
                        "flektor.io/invocation": invocation_label
                    }},
                        "status": pod_status
                    }]
                }),
            );
        }
        if method == "GET" && base_path.ends_with("/pods/fixture-pod/log") {
            let contents = if path.contains("stream=Stdout") {
                state.stdout.clone()
            } else {
                state.stderr.clone()
            };
            return FixtureResponse::text(200, contents);
        }
        FixtureResponse::json(404, &json!({"kind": "Status", "code": 404}))
    }

    fn network_policy_applies_before_job(policy: &Value, job: &Value) -> bool {
        let Some(policy_types) = policy
            .pointer("/spec/policyTypes")
            .and_then(Value::as_array)
        else {
            return false;
        };
        let Some(selector) = policy
            .pointer("/spec/podSelector/matchLabels")
            .and_then(Value::as_object)
        else {
            return false;
        };
        let Some(job_labels) = job
            .pointer("/spec/template/metadata/labels")
            .and_then(Value::as_object)
        else {
            return false;
        };
        if !policy_types
            .iter()
            .any(|value| value.as_str() == Some("Egress"))
            || selector.is_empty()
            || selector
                .iter()
                .any(|(key, value)| job_labels.get(key) != Some(value))
        {
            return false;
        }
        policy
            .pointer("/spec/egress")
            .and_then(Value::as_array)
            .is_some_and(|rules| {
                rules.iter().all(|rule| {
                    let peers = rule.get("to").and_then(Value::as_array);
                    let ports = rule.get("ports").and_then(Value::as_array);
                    peers.is_some_and(|peers| {
                        !peers.is_empty()
                            && peers.iter().all(|peer| {
                                peer.pointer("/ipBlock/cidr")
                                    .and_then(Value::as_str)
                                    .is_some_and(|cidr| cidr != "0.0.0.0/0" && cidr != "::/0")
                            })
                    }) && ports.is_some_and(|ports| {
                        !ports.is_empty()
                            && ports.iter().all(|port| {
                                port.get("protocol").and_then(Value::as_str) == Some("TCP")
                                    && port.get("port").is_none_or(|value| {
                                        value.as_u64().is_some_and(|port| {
                                            (1..=u16::MAX as u64).contains(&port)
                                        })
                                    })
                            })
                    })
                })
            })
    }

    fn snapshot(&self) -> FixtureSnapshot {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        FixtureSnapshot {
            create_count: state.create_count,
            network_policy_create_count: state.network_policy_create_count,
            delete_count: state.delete_count,
            network_policy_delete_count: state.network_policy_delete_count,
            posted_job: state.posted_job.clone(),
            posted_network_policy: state.posted_network_policy.clone(),
            job_exists: state.job.is_some(),
            network_policy_exists: state.network_policy.is_some(),
            requests: state.requests.clone(),
        }
    }

    async fn shutdown(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

struct FixtureResponse {
    status: u16,
    reason: &'static str,
    content_type: &'static str,
    body: Vec<u8>,
}

impl FixtureResponse {
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn json(status: u16, value: &Value) -> Self {
        Self {
            status,
            reason: match status {
                200 => "OK",
                201 => "Created",
                400 => "Bad Request",
                403 => "Forbidden",
                404 => "Not Found",
                409 => "Conflict",
                _ => "Internal Server Error",
            },
            content_type: "application/json",
            body: serde_json::to_vec(&value).expect("fixture JSON"),
        }
    }

    fn text(status: u16, value: String) -> Self {
        Self {
            status,
            reason: "OK",
            content_type: "text/plain",
            body: value.into_bytes(),
        }
    }
}

struct FixtureSnapshot {
    create_count: usize,
    network_policy_create_count: usize,
    delete_count: usize,
    network_policy_delete_count: usize,
    posted_job: Option<Value>,
    posted_network_policy: Option<Value>,
    job_exists: bool,
    network_policy_exists: bool,
    requests: Vec<String>,
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn configured_handler(server: &Url, namespace: &str) -> Arc<dyn OperatorHandler> {
    let profile = json!({
        "allowedApiServers": [server.origin().ascii_serialization()],
        "allowedNamespaces": {namespace: ["flektor-worker"]},
        "kubeconfigSecretHandles": ["KUBECONFIG"],
        "maxCpuMillicores": 1000,
        "maxMemoryBytes": 536870912,
        "allowedSecretNames": ["job-secret"],
        "maxConcurrent": 1
    });
    let package =
        KubernetesProvider::configured_package(profile).expect("configured Kubernetes provider");
    Arc::clone(
        package.operators()[0]
            .in_process
            .as_ref()
            .expect("configured Kubernetes handler"),
    )
}

fn invocation(
    server: &Url,
    namespace: &str,
    image: &str,
    invocation_id: &str,
    kubeconfig: String,
    cancellation: Arc<CancellationContext>,
    reservations: Arc<ReservationMetrics>,
) -> Invocation {
    invocation_with_journal(
        server,
        namespace,
        image,
        invocation_id,
        kubeconfig,
        cancellation,
        reservations,
        Arc::new(JournalState::default()),
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "A journaled invocation fixture keeps the server, namespace, image, identity, kubeconfig, cancellation, reservations, and journal explicit so each test states what it varies."
)]
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn invocation_with_journal(
    server: &Url,
    namespace: &str,
    image: &str,
    invocation_id: &str,
    kubeconfig: String,
    cancellation: Arc<CancellationContext>,
    reservations: Arc<ReservationMetrics>,
    journal: Arc<JournalState>,
) -> Invocation {
    let mut egress = EgressPolicy {
        allow_private_networks: true,
        ..Default::default()
    };
    egress.allowed_origins.insert(OriginRule::new(
        "https",
        server.host_str().expect("fixture host"),
        server.port(),
    ));
    let mut invocation = Invocation {
        execution_id: "kubernetes-promotion-execution".into(),
        invocation_id: invocation_id.into(),
        input: json!({
            "image": image,
            "namespace": namespace,
            "jobName": "promotion",
            "serviceAccountName": "flektor-worker",
            "command": ["/bin/sh"],
            "args": ["-c", "printf fixture-stdout; printf fixture-stderr >&2"],
            "kubeconfig": "@secret.KUBECONFIG",
            "timeoutMs": 300000,
            "maxLogBytes": 64
        }),
        egress_policy_json: serde_json::to_vec(&egress).expect("egress policy JSON"),
        ..Invocation::default()
    };
    invocation.metadata = BTreeMap::from([
        ("organizationId".into(), json!("org")),
        ("runId".into(), json!("kubernetes-promotion-run")),
        (
            "flektor.scopeKey".into(),
            json!("org/project/kubernetes-promotion"),
        ),
    ]);
    invocation.secret_handles.push("KUBECONFIG".into());
    invocation.services.cancellation = cancellation;
    invocation.services.secrets = Arc::new(KubeconfigSecret(kubeconfig));
    invocation.services.host_context = Some(Arc::new(
        ConnectorHostContext::new(
            "org/project/kubernetes-promotion",
            Some(Arc::new(TestReservations(reservations))),
        )
        .with_journal_provider(Some(Arc::new(TestJournalProvider(journal)))),
    ));
    invocation
}

#[tokio::test]
async fn kubernetes_provider_adopts_completed_receipt_after_cleanup_without_relaunching() {
    // Arrange
    let fixture = ApiFixture::start(FixtureState::completed("durable-output")).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let cancellation = Arc::new(CancellationContext::default());
    let journal = Arc::new(JournalState::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let make_invocation = || {
        invocation_with_journal(
            &fixture.server,
            "jobs",
            "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "durable-replay",
            kubeconfig(&fixture.server),
            Arc::clone(&cancellation),
            Arc::clone(&metrics),
            Arc::clone(&journal),
        )
    };

    // Act
    let first = handler
        .invoke(make_invocation())
        .await
        .expect("first invocation completes");
    let retry = handler
        .invoke(make_invocation())
        .await
        .expect("retry adopts the durable receipt");

    // Assert
    assert_eq!(first.output["success"], true);
    assert_eq!(first.output["stdout"], "durable-output");
    assert_eq!(retry.output, first.output);
    let snapshot = fixture.snapshot();
    assert_eq!(snapshot.create_count, 1);
    assert_eq!(snapshot.network_policy_create_count, 1);
    assert_eq!(snapshot.delete_count, 1);
    assert_eq!(snapshot.network_policy_delete_count, 1);
    assert!(!snapshot.job_exists);
    assert!(!snapshot.network_policy_exists);
    assert_eq!(metrics.released.load(Ordering::Relaxed), 2);
    assert_eq!(metrics.retained.load(Ordering::Relaxed), 0);
    fixture.shutdown().await;
}

fn kubeconfig(server: &Url) -> String {
    format!(
        "apiVersion: v1\nkind: Config\ncurrent-context: job\nclusters:\n- name: cluster\n  cluster:\n    server: {server}\n    certificate-authority-data: {}\ncontexts:\n- name: job\n  context:\n    cluster: cluster\n    user: job\nusers:\n- name: job\n  user:\n    token: {API_TOKEN}\n",
        EngineGeneralPurposeSTANDARD.encode(API_CA_PEM)
    )
}

#[tokio::test]
async fn kubernetes_provider_reconciles_same_identity_cleans_and_bounds_redacted_logs() {
    // Arrange
    let mut state = FixtureState::completed(format!("token={API_TOKEN};{}", "x".repeat(100)));
    state.delete_failures_remaining = 1;
    let fixture = ApiFixture::start(state).await;
    let kubeconfig = kubeconfig(&fixture.server);
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let harness = ExternalExecutionHarness::new(1, 167).expect("external provider harness");
    let probe = harness.redaction_probe([API_TOKEN]);
    let cancellation = Arc::new(CancellationContext::default());
    let first = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "same-identity",
        kubeconfig.clone(),
        Arc::clone(&cancellation),
        Arc::clone(&metrics),
    );

    // Act
    let uncertain = handler.invoke(first).await;
    let retry = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "same-identity",
        kubeconfig,
        Arc::clone(&cancellation),
        Arc::clone(&metrics),
    );
    let result = handler.invoke(retry).await;

    // Assert
    assert_eq!(
        uncertain.expect_err("failed cleanup is uncertain").code,
        "EXTERNAL_OUTCOME_UNCERTAIN"
    );
    let output = result.expect("retry reconciles the existing Job");
    assert_eq!(output.output["success"], true);
    assert_eq!(output.output["stdoutTruncated"], true);
    assert!(output.output["stdout"].as_str().expect("stdout").len() <= 64);
    assert!(
        !output.output["stdout"]
            .as_str()
            .expect("stdout")
            .contains(API_TOKEN)
    );
    probe
        .assert_absent(&output)
        .expect("secrets absent from output diagnostics");
    probe
        .capture_logs(Vec::<String>::new)
        .expect("secrets absent from logs");
    let snapshot = fixture.snapshot();
    assert_eq!(snapshot.create_count, 1);
    assert_eq!(snapshot.network_policy_create_count, 1);
    assert_eq!(snapshot.delete_count, 1);
    assert_eq!(snapshot.network_policy_delete_count, 1);
    assert!(!snapshot.job_exists);
    assert!(!snapshot.network_policy_exists);
    let posted = snapshot.posted_job.expect("captured Job manifest");
    let posted_policy = snapshot
        .posted_network_policy
        .expect("captured egress NetworkPolicy");
    assert_eq!(posted_policy["spec"]["policyTypes"], json!(["Egress"]));
    assert_eq!(
        posted_policy["spec"]["podSelector"]["matchLabels"],
        posted["spec"]["template"]["metadata"]["labels"]
    );
    assert_eq!(
        posted_policy["spec"]["egress"][0]["ports"][0]["protocol"],
        "TCP"
    );
    assert!(
        snapshot.requests.iter().position(|request| request
            .contains("post /apis/networking.k8s.io/v1/namespaces/jobs/networkpolicies"))
            < snapshot
                .requests
                .iter()
                .position(|request| request.contains("post /apis/batch/v1/namespaces/jobs/jobs"))
    );
    assert!(
        posted["metadata"]["name"]
            .as_str()
            .expect("Job name")
            .starts_with("promotion-")
    );
    assert_eq!(
        posted["spec"]["template"]["spec"]["serviceAccountName"],
        "flektor-worker"
    );
    assert_eq!(
        posted["spec"]["template"]["spec"]["automountServiceAccountToken"],
        false
    );
    assert!(
        posted["spec"]["template"]["spec"]["containers"][0]
            .get("env")
            .is_none()
    );
    assert!(
        !serde_json::to_string(&posted)
            .expect("manifest JSON")
            .contains(API_TOKEN)
    );
    assert!(snapshot.requests.iter().any(|request| {
        request.contains("authorization: bearer kube-provider-secret-unique-sentinel")
    }));
    assert_eq!(metrics.acquired.load(Ordering::Relaxed), 2);
    assert_eq!(metrics.retained.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.released.load(Ordering::Relaxed), 1);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_installs_a_pinned_allowlist_before_jobs_and_excludes_bypasses() {
    // Arrange
    let fixture = ApiFixture::start(FixtureState::completed("fixture-stdout")).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let mut invocation = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "network-policy-allowlist",
        kubeconfig(&fixture.server),
        Arc::new(CancellationContext::default()),
        metrics,
    );
    let mut egress: EgressPolicy =
        serde_json::from_slice(&invocation.egress_policy_json).expect("fixture egress policy");
    egress
        .allowed_origins
        .insert(OriginRule::new("https", "approved.example", Some(443)));
    invocation.egress_policy_json = serde_json::to_vec(&egress).expect("serialize egress policy");
    invocation.metadata.insert(
        PINNED_ADDRESSES_METADATA_KEY.into(),
        json!({"approved.example:443": ["203.0.113.7"]}),
    );

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert!(result.is_ok());
    let snapshot = fixture.snapshot();
    let policy = snapshot
        .posted_network_policy
        .expect("NetworkPolicy manifest");
    assert_eq!(policy["spec"]["policyTypes"], json!(["Egress"]));
    assert_eq!(policy["spec"]["egress"].as_array().map(Vec::len), Some(2));
    let rendered_policy = serde_json::to_string(&policy).expect("policy JSON");
    assert!(rendered_policy.contains("203.0.113.7/32"));
    assert!(!rendered_policy.contains("203.0.113.8/32"));
    assert!(!rendered_policy.contains("0.0.0.0/0"));
    assert!(!rendered_policy.contains("::/0"));
    assert!(
        policy["spec"]["egress"]
            .as_array()
            .expect("egress rules")
            .iter()
            .flat_map(|rule| rule["ports"].as_array().expect("egress ports"))
            .all(|port| port["port"] != 53)
    );
    assert_eq!(
        snapshot.posted_job.as_ref().expect("Job manifest")["spec"]["template"]["spec"]["hostAliases"]
            [0],
        json!({"ip": "203.0.113.7", "hostnames": ["approved.example"]})
    );
    let policy_create = snapshot
        .requests
        .iter()
        .position(|request| {
            request.contains("post /apis/networking.k8s.io/v1/namespaces/jobs/networkpolicies")
        })
        .expect("policy create request");
    let job_create = snapshot
        .requests
        .iter()
        .position(|request| request.contains("post /apis/batch/v1/namespaces/jobs/jobs"))
        .expect("Job create request");
    assert!(policy_create < job_create);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_fails_closed_when_the_cluster_rejects_networkpolicy() {
    // Arrange
    let mut state = FixtureState::completed("unused");
    state.fail_network_policy_create = true;
    let fixture = ApiFixture::start(state).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let invocation = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "network-policy-denied",
        kubeconfig(&fixture.server),
        Arc::new(CancellationContext::default()),
        Arc::clone(&metrics),
    );

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("NetworkPolicy RBAC denial").code,
        "EXTERNAL_POLICY_DENIED"
    );
    let snapshot = fixture.snapshot();
    assert_eq!(snapshot.create_count, 0);
    assert!(!snapshot.job_exists);
    assert_eq!(metrics.released.load(Ordering::Relaxed), 1);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_denies_an_unlisted_namespace_before_api_effects() {
    // Arrange
    let fixture = ApiFixture::start(FixtureState::completed("unused")).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let mut invocation = invocation(
        &fixture.server,
        "blocked",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "denied-namespace",
        kubeconfig(&fixture.server),
        Arc::new(CancellationContext::default()),
        Arc::clone(&metrics),
    );
    invocation.input["namespace"] = json!("blocked");

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("namespace policy denial").code,
        "EXTERNAL_POLICY_DENIED"
    );
    assert!(fixture.snapshot().requests.is_empty());
    assert_eq!(metrics.acquired.load(Ordering::Relaxed), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_denies_an_unlisted_service_account_before_api_effects() {
    // Arrange
    let fixture = ApiFixture::start(FixtureState::completed("unused")).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let mut invocation = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "denied-service-account",
        kubeconfig(&fixture.server),
        Arc::new(CancellationContext::default()),
        Arc::clone(&metrics),
    );
    invocation.input["serviceAccountName"] = json!("default");

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("service account policy denial").code,
        "EXTERNAL_POLICY_DENIED"
    );
    assert!(fixture.snapshot().requests.is_empty());
    assert_eq!(metrics.acquired.load(Ordering::Relaxed), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_denies_api_permissions_before_creating_a_job() {
    // Arrange
    let mut state = FixtureState::completed("unused");
    state.allow_access = false;
    let fixture = ApiFixture::start(state).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let invocation = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "denied-api-permission",
        kubeconfig(&fixture.server),
        Arc::new(CancellationContext::default()),
        Arc::clone(&metrics),
    );

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("API permission denial").code,
        "EXTERNAL_POLICY_DENIED"
    );
    let snapshot = fixture.snapshot();
    assert_eq!(snapshot.create_count, 0);
    assert_eq!(snapshot.requests.len(), 2);
    assert_eq!(metrics.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.released.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.retained.load(Ordering::Relaxed), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_denies_an_unlisted_egress_origin_before_api_effects() {
    // Arrange
    let fixture = ApiFixture::start(FixtureState::completed("unused")).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let mut invocation = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "denied-egress",
        kubeconfig(&fixture.server),
        Arc::new(CancellationContext::default()),
        Arc::clone(&metrics),
    );
    invocation.egress_policy_json =
        serde_json::to_vec(&EgressPolicy::default()).expect("empty egress policy");

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("egress policy denial").code,
        "EXTERNAL_POLICY_DENIED"
    );
    assert!(fixture.snapshot().requests.is_empty());
    assert_eq!(metrics.acquired.load(Ordering::Relaxed), 0);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_maps_scheduling_failure_and_cleans_the_failed_job() {
    // Arrange
    let mut state = FixtureState::completed("unused");
    state.scheduling_failures = true;
    let fixture = ApiFixture::start(state).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let invocation = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "scheduling-failure",
        kubeconfig(&fixture.server),
        Arc::new(CancellationContext::default()),
        Arc::clone(&metrics),
    );

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("scheduling failure").code,
        "EXTERNAL_SPAWN_FAILED"
    );
    let snapshot = fixture.snapshot();
    assert_eq!(snapshot.create_count, 1);
    assert_eq!(snapshot.delete_count, 1);
    assert!(!snapshot.job_exists);
    assert_eq!(metrics.released.load(Ordering::Relaxed), 1);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_maps_container_failure_separately_and_cleans_the_job() {
    // Arrange
    let mut state = FixtureState::completed("unused");
    state.container_exit_code = Some(7);
    let fixture = ApiFixture::start(state).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let invocation = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "container-failure",
        kubeconfig(&fixture.server),
        Arc::new(CancellationContext::default()),
        Arc::clone(&metrics),
    );

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    let error = result.expect_err("container failure");
    assert_eq!(error.code, "EXTERNAL_REMOTE_FAILED");
    assert_eq!(error.details.get("exitCode"), Some(&json!(7)));
    let snapshot = fixture.snapshot();
    assert_eq!(snapshot.create_count, 1);
    assert_eq!(snapshot.delete_count, 1);
    assert!(!snapshot.job_exists);
    assert_eq!(metrics.released.load(Ordering::Relaxed), 1);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_maps_job_deadline_to_timeout_and_cleans_the_job() {
    // Arrange
    let mut state = FixtureState::completed("unused");
    state.deadline_exceeded = true;
    let fixture = ApiFixture::start(state).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let invocation = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "deadline-exceeded",
        kubeconfig(&fixture.server),
        Arc::new(CancellationContext::default()),
        Arc::clone(&metrics),
    );

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("Job deadline exceeded").code,
        "EXTERNAL_TIMEOUT"
    );
    let snapshot = fixture.snapshot();
    assert_eq!(snapshot.create_count, 1);
    assert_eq!(snapshot.delete_count, 1);
    assert!(!snapshot.job_exists);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_mounts_only_profile_granted_secret_references() {
    // Arrange
    let fixture =
        ApiFixture::start(FixtureState::completed("secret-bearing-output".repeat(8))).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let mut invocation = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "secret-mount",
        kubeconfig(&fixture.server),
        Arc::new(CancellationContext::default()),
        metrics,
    );
    invocation.input["secretNames"] = json!(["job-secret"]);

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    let output = result.expect("granted Secret reference accepted").output;
    assert_eq!(output["logsSuppressed"], true);
    assert_eq!(output["stdout"], "");
    let manifest = fixture.snapshot().posted_job.expect("Job manifest");
    assert_eq!(
        manifest["spec"]["template"]["spec"]["volumes"][0]["secret"]["secretName"],
        "job-secret"
    );
    assert_eq!(
        manifest["spec"]["template"]["spec"]["containers"][0]["volumeMounts"][0]["readOnly"],
        true
    );
    assert!(
        manifest["spec"]["template"]["spec"]["containers"][0]
            .get("env")
            .is_none()
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_provider_cancellation_deletes_the_remote_job() {
    // Arrange
    let mut state = FixtureState::completed("unused");
    state.complete_jobs = false;
    let fixture = ApiFixture::start(state).await;
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&fixture.server, "jobs");
    let cancellation = Arc::new(CancellationContext::default());
    let invocation = invocation(
        &fixture.server,
        "jobs",
        "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "cancelled-job",
        kubeconfig(&fixture.server),
        Arc::clone(&cancellation),
        Arc::clone(&metrics),
    );
    let mut task = tokio::spawn(async move { handler.invoke(invocation).await });

    // Act
    tokio::select! {
        _ = fixture.job_created.notified() => cancellation.cancel(),
        result = &mut task => panic!("provider exited before Job creation: {result:?}"),
    }
    let result = task.await.expect("provider task");

    // Assert
    assert_eq!(
        result.expect_err("cancelled invocation").code,
        "EXTERNAL_CANCELLED"
    );
    let snapshot = fixture.snapshot();
    assert_eq!(snapshot.create_count, 1);
    assert_eq!(snapshot.delete_count, 1);
    assert!(!snapshot.job_exists);
    assert_eq!(metrics.released.load(Ordering::Relaxed), 1);
    fixture.shutdown().await;
}

#[tokio::test]
async fn kubernetes_mass_cancellation_cleans_jobs_policies_and_reservations() {
    // Arrange
    const INVOCATIONS: usize = 4;
    let readiness = FaultyHttpServer::start(vec![(
        "/kubernetes-cancel-ready".into(),
        FaultBehavior::Respond {
            status: 200,
            body: b"ready".to_vec(),
        },
    )])
    .await
    .expect("mass cancellation readiness server");
    let readiness_url = readiness
        .url("/kubernetes-cancel-ready")
        .expect("readiness route");
    let image = "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let reservations = Arc::new(ReservationMetrics::default());
    let jobs_cleaned = Arc::new(AtomicUsize::new(0));
    let policies_cleaned = Arc::new(AtomicUsize::new(0));
    let harness = MassCancellationHarness::new(INVOCATIONS, 0x38_167)
        .expect("Kubernetes cancellation harness");
    let captured_reservations = Arc::clone(&reservations);
    let captured_jobs_cleaned = Arc::clone(&jobs_cleaned);
    let captured_policies_cleaned = Arc::clone(&policies_cleaned);
    let readiness_url_for_invocations = readiness_url.clone();

    // Act
    let report = harness
        .run_with_server(&readiness, INVOCATIONS, move |index, cancellation| {
            let reservations = Arc::clone(&captured_reservations);
            let jobs_cleaned = Arc::clone(&captured_jobs_cleaned);
            let policies_cleaned = Arc::clone(&captured_policies_cleaned);
            let readiness_url = readiness_url_for_invocations.clone();
            let image = image.to_owned();
            async move {
                let mut state = FixtureState::completed("unused");
                state.complete_jobs = false;
                let fixture = ApiFixture::start(state).await;
                let handler = configured_handler(&fixture.server, "jobs");
                let server = fixture.server.clone();
                let invocation_reservations = Arc::clone(&reservations);
                let mut task = tokio::spawn(async move {
                    handler
                        .invoke(invocation(
                            &server,
                            "jobs",
                            &image,
                            &format!("mass-cancel-{index}"),
                            kubeconfig(&server),
                            Arc::new(cancellation),
                            invocation_reservations,
                        ))
                        .await
                });
                {
                    let job_created = fixture.job_created.notified();
                    tokio::pin!(job_created);
                    tokio::select! {
                        _ = &mut job_created => {},
                        result = &mut task => panic!("provider exited before Job creation: {result:?}"),
                    }
                }
                reqwest::get(readiness_url)
                    .await
                    .expect("signal created Kubernetes Job to cancellation harness")
                    .error_for_status()
                    .expect("readiness request succeeds")
                    .bytes()
                    .await
                    .expect("consume readiness response");
                let result = task.await.expect("Kubernetes invocation task");
                let snapshot = fixture.snapshot();
                assert_eq!(snapshot.create_count, 1);
                assert_eq!(snapshot.network_policy_create_count, 1);
                assert_eq!(snapshot.delete_count, 1);
                assert_eq!(snapshot.network_policy_delete_count, 1);
                assert!(!snapshot.job_exists);
                assert!(!snapshot.network_policy_exists);
                jobs_cleaned.fetch_add(snapshot.delete_count, Ordering::Relaxed);
                policies_cleaned.fetch_add(snapshot.network_policy_delete_count, Ordering::Relaxed);
                fixture.shutdown().await;
                match result {
                    Err(error) if error.code == "EXTERNAL_CANCELLED" => {
                        Err(OperatorError::cancelled())
                    }
                    Ok(_) => Err(OperatorError::new(
                        "TEST.UNEXPECTED_COMPLETION",
                        "Kubernetes job completed before cancellation",
                    )),
                    Err(error) => Err(error),
                }
            }
        })
        .await;

    // Assert
    assert_eq!(report.started, INVOCATIONS);
    assert_eq!(report.observed_requests, INVOCATIONS);
    assert_eq!(report.cancelled, INVOCATIONS, "{report:?}");
    assert_eq!(report.failed, 0, "{report:?}");
    assert!(report.is_clean(), "{report:?}");
    assert_eq!(jobs_cleaned.load(Ordering::Relaxed), INVOCATIONS);
    assert_eq!(policies_cleaned.load(Ordering::Relaxed), INVOCATIONS);
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), INVOCATIONS);
    assert_eq!(reservations.released.load(Ordering::Relaxed), INVOCATIONS);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    readiness
        .shutdown()
        .await
        .expect("shutdown readiness server");
}

#[tokio::test]
#[ignore = "requires the local kind cluster configured by platforms-nightly.yml"]
async fn local_kind_cluster_executes_a_digest_pinned_job_and_confirms_cleanup() {
    // Arrange
    let kubeconfig_path = EnvVar("KUBECONFIG").expect("nightly kubeconfig path");
    let kubeconfig = FsReadToString(kubeconfig_path).expect("read kind kubeconfig");
    let image = EnvVar("FLEKTOR_KUBERNETES_IMAGE").expect("digest-pinned test image");
    assert!(image.contains("@sha256:"));
    let document: Value = serde_norway::from_str(&kubeconfig).expect("kind kubeconfig YAML");
    let server = document["clusters"]
        .as_array()
        .and_then(|clusters| clusters.first())
        .and_then(|cluster| cluster.pointer("/cluster/server"))
        .and_then(Value::as_str)
        .and_then(|server| Url::parse(server).ok())
        .expect("kind API server URL");
    let namespace = "flektor-conformance";
    let metrics = Arc::new(ReservationMetrics::default());
    let handler = configured_handler(&server, namespace);
    let invocation = invocation(
        &server,
        namespace,
        &image,
        "kind-conformance",
        kubeconfig,
        Arc::new(CancellationContext::default()),
        Arc::clone(&metrics),
    );

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    let output = result
        .expect("digest-pinned Kubernetes Job completed")
        .output;
    assert_eq!(output["success"], true);
    assert_eq!(output["stdout"], "fixture-stdout");
    assert_eq!(output["stderr"], "fixture-stderr");
    assert_eq!(output["stdoutTruncated"], false);
    assert_eq!(output["stderrTruncated"], false);
    assert_eq!(metrics.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.released.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.retained.load(Ordering::Relaxed), 0);
}
