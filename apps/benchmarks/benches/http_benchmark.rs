use std::collections::BTreeMap;
use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io::{self, ErrorKind};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::process::Command;
use std::str::from_utf8;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use flektor_http::CAPABILITY as HTTP_REQUEST_CAPABILITY;
use flektor_plugin_sdk::{
    ArtifactReadStream, CapabilityInvocationContext, CapabilityInvocationRequest,
    CapabilityInvoker, ConnectorErrorKind, OperatorError, PayloadRef, StreamingArtifactStore,
    UploadSession,
};
use flektor_provider_http::HttpProvider;
use flektor_sdk::{
    EgressAuthorizer, EgressError, EgressPolicy, EgressRequest, EgressResolver,
    PINNED_ADDRESSES_METADATA_KEY, PinnedAddresses, PolicyEgressAuthorizer,
};
use futures::stream::iter;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use url::Url;

#[cfg(feature = "alloc-profile")]
mod allocation_profile;

#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

const WORKLOAD_REVISION: &str = "http-conn01-v1";
const ROUND_TRIP_SIZES: [usize; 3] = [1, 1_024, 65_536];
const STREAMING_SIZES: [usize; 3] = [65_536, 1_048_576, 8_388_608];
const POOL_REUSE_SIZES: [usize; 3] = [1, 8, 64];
const SMALL_RESPONSE: &[u8] = br#"{"ok":true}"#;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Lane {
    RequestRoundTrip,
    LargeResponseStreaming,
    PoolReuse,
}

impl Lane {
    const ALL: [Self; 3] = [
        Self::RequestRoundTrip,
        Self::LargeResponseStreaming,
        Self::PoolReuse,
    ];

    fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|lane| lane.name() == value)
    }

    const fn name(self) -> &'static str {
        match self {
            Self::RequestRoundTrip => "request_round_trip",
            Self::LargeResponseStreaming => "large_response_streaming",
            Self::PoolReuse => "pool_reuse",
        }
    }

    const fn sizes(self) -> &'static [usize] {
        match self {
            Self::RequestRoundTrip => &ROUND_TRIP_SIZES,
            Self::LargeResponseStreaming => &STREAMING_SIZES,
            Self::PoolReuse => &POOL_REUSE_SIZES,
        }
    }

    const fn size_unit(self) -> &'static str {
        match self {
            Self::RequestRoundTrip | Self::LargeResponseStreaming => "bytes",
            Self::PoolReuse => "requests",
        }
    }

    const fn requests_per_execution(self, size: usize) -> usize {
        match self {
            Self::PoolReuse => size,
            Self::RequestRoundTrip | Self::LargeResponseStreaming => 1,
        }
    }
}

struct BenchmarkCommand {
    lane: Lane,
    size: usize,
    warmup: usize,
    iterations: usize,
    output: String,
}

impl BenchmarkCommand {
    fn from_environment() -> Result<Self, Box<dyn Error>> {
        let lane_name =
            env::var("FLEKTOR_BENCH_LANE").unwrap_or_else(|_| Lane::RequestRoundTrip.name().into());
        let lane = Lane::parse(&lane_name).ok_or_else(|| {
            io::Error::new(
                ErrorKind::InvalidInput,
                format!("unsupported HTTP benchmark lane: {lane_name}"),
            )
        })?;
        let size = Self::environment_usize("FLEKTOR_BENCH_SIZE", lane.sizes()[0])?;
        if !lane.sizes().contains(&size) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("unsupported size {size} for {}", lane.name()),
            )
            .into());
        }
        let warmup = Self::environment_usize("FLEKTOR_BENCH_WARMUP", 1)?;
        let iterations = Self::environment_usize("FLEKTOR_BENCH_ITERATIONS", 5)?;
        if iterations == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "FLEKTOR_BENCH_ITERATIONS must be positive",
            )
            .into());
        }
        let output = env::args()
            .skip_while(|argument| argument != "--output")
            .nth(1)
            .unwrap_or_else(|| "target/profiling/http-results.json".into());
        Ok(Self {
            lane,
            size,
            warmup,
            iterations,
            output,
        })
    }

    fn environment_usize(name: &str, default: usize) -> Result<usize, Box<dyn Error>> {
        match env::var(name) {
            Ok(value) => Ok(value.parse()?),
            Err(env::VarError::NotPresent) => Ok(default),
            Err(error) => Err(error.into()),
        }
    }

    async fn run(self) -> Result<(), Box<dyn Error>> {
        let total_requests = self
            .lane
            .requests_per_execution(self.size)
            .saturating_mul(self.warmup + self.iterations + 1);
        let mut workload = HttpWorkload::new(self.lane, self.size, total_requests).await?;
        let expected = workload.expected.clone();
        let validation = workload.execute().await?;
        if validation != expected {
            return Err(
                io::Error::other("HTTP benchmark fixture changed before measurement").into(),
            );
        }
        let measurement = self.measure(&mut workload, expected).await?;
        let server_totals = workload.server.finish().await?;
        let result = json!({
            "schemaVersion": 3,
            "benchmark": "http-connector",
            "workloadRevision": WORKLOAD_REVISION,
            "digest": workload.digest,
            "profile": env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| if cfg!(debug_assertions) { "debug".into() } else { "release".into() }),
            "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "http".into()),
            "rustc": command_output("rustc", &["--version"]),
            "targetTriple": command_output("rustc", &["-vV"]).and_then(|value| value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)),
            "git": {
                "commit": command_output("git", &["rev-parse", "HEAD"]),
                "dirty": command_output("git", &["status", "--porcelain"]).is_some_and(|status| !status.is_empty())
            },
            "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
            "boundary": "HTTP provider request path with local loopback server",
            "providerIncluded": true,
            "startupIncluded": false,
            "serverTotals": server_totals,
            "measurements": [measurement]
        });
        if let Some(parent) = Path::new(&self.output).parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(&self.output, serde_json::to_vec_pretty(&result)?)?;
        Ok(())
    }

    async fn measure(
        &self,
        workload: &mut HttpWorkload,
        expected: Value,
    ) -> Result<Value, Box<dyn Error>> {
        for _ in 0..self.warmup {
            let actual = workload.execute().await?;
            if actual != expected {
                return Err(io::Error::other("HTTP benchmark warmup result changed").into());
            }
            black_box(actual);
        }
        let requests_before = workload.server.requests.load(Ordering::Relaxed);
        let connections_before = workload.server.connections.load(Ordering::Relaxed);
        let mut samples = Vec::with_capacity(self.iterations);
        for _ in 0..self.iterations {
            let started = Instant::now();
            let actual = workload.execute().await?;
            let elapsed = started.elapsed().as_nanos();
            if actual != expected {
                return Err(
                    io::Error::other("HTTP benchmark result changed during measurement").into(),
                );
            }
            black_box(actual);
            samples.push(elapsed);
        }
        samples.sort_unstable();
        let requests = workload
            .server
            .requests
            .load(Ordering::Relaxed)
            .saturating_sub(requests_before);
        let connections = workload
            .server
            .connections
            .load(Ordering::Relaxed)
            .saturating_sub(connections_before);
        let total_nanos = samples.iter().copied().sum::<u128>();
        let output_bytes = serde_json::to_vec(&expected)?.len();
        Ok(json!({
            "lane": self.lane.name(),
            "size": self.size,
            "sizeUnit": self.lane.size_unit(),
            "payloadBytes": workload.payload_bytes,
            "outputBytes": output_bytes,
            "warmupIterations": self.warmup,
            "measuredIterations": self.iterations,
            "repeatedCalls": self.lane.requests_per_execution(self.size),
            "boundary": "HTTP provider request path with local loopback server",
            "cacheState": "provider and pinned client pool reused for the command",
            "expected": expected,
            "p50Nanos": percentile(&samples, 50),
            "p95Nanos": percentile(&samples, 95),
            "p99Nanos": percentile(&samples, 99),
            "throughputCallsPerSecond": if total_nanos == 0 { Value::Null } else {
                json!(requests as f64 / (total_nanos as f64 / 1_000_000_000.0))
            },
            "providerIncluded": true,
            "startupIncluded": false,
            "counters": {
                "httpRequests": requests,
                "acceptedConnections": connections,
                "connectionReuses": requests.saturating_sub(connections),
                "requestBodyBytes": workload.request_body_bytes,
                "responseBodyBytes": workload.response_body_bytes.saturating_mul(requests)
            }
        }))
    }
}

struct HttpWorkload {
    lane: Lane,
    size: usize,
    request_count: usize,
    input: Value,
    expected: Value,
    digest: String,
    payload_bytes: usize,
    request_body_bytes: usize,
    response_body_bytes: usize,
    provider: HttpProvider,
    context: CapabilityInvocationContext,
    server: BenchServer,
}

impl HttpWorkload {
    async fn new(lane: Lane, size: usize, total_requests: usize) -> Result<Self, Box<dyn Error>> {
        let (response_body, response_content_type) = match lane {
            Lane::LargeResponseStreaming => (vec![b'x'; size], "application/octet-stream"),
            Lane::RequestRoundTrip | Lane::PoolReuse => {
                (SMALL_RESPONSE.to_vec(), "application/json")
            }
        };
        let server =
            BenchServer::start(response_body, response_content_type, total_requests).await?;
        let url = Url::parse(&server.url)?;
        let authorizer = PolicyEgressAuthorizer::new(
            EgressPolicy {
                allow_private_networks: true,
                ..Default::default()
            },
            BenchResolver {
                address: server.address.ip(),
            },
        );
        let authorized = authorizer.authorize(EgressRequest::new(url, "GET")).await?;
        let mut pinned_addresses = PinnedAddresses::default();
        pinned_addresses.insert(&authorized)?;
        let context = CapabilityInvocationContext {
            metadata: [(
                PINNED_ADDRESSES_METADATA_KEY.into(),
                pinned_addresses.to_metadata(),
            )]
            .into_iter()
            .collect(),
            ..CapabilityInvocationContext::default()
        };
        let artifact_store = Arc::new(BenchmarkArtifactStore::default());
        let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY])?
            .with_streaming_artifacts(artifact_store)
            .with_destination_limits(256, 0);

        let request_count = lane.requests_per_execution(size);
        let request_body_bytes = if lane == Lane::RequestRoundTrip {
            size
        } else {
            0
        };
        let response_body_bytes = if lane == Lane::LargeResponseStreaming {
            size
        } else {
            SMALL_RESPONSE.len()
        };
        let mut input = json!({
            "url": server.url,
            "method": if lane == Lane::RequestRoundTrip { "POST" } else { "GET" },
            "maxRequestBytes": request_body_bytes.max(1),
            "response": {
                "mode": "envelope",
                "maxBytes": response_body_bytes.max(1),
                "artifactThresholdBytes": response_body_bytes.max(1)
            }
        });
        if lane == Lane::RequestRoundTrip {
            input["bodyEncoding"] = json!("text");
            input["body"] = json!("x".repeat(size));
        }
        if lane == Lane::LargeResponseStreaming {
            input["response"]["as"] = json!("artifact");
        }
        let digest_input = json!({
            "lane": lane.name(),
            "size": size,
            "totalRequests": total_requests,
            "requestBodyBytes": request_body_bytes,
            "responseBodyBytes": response_body_bytes,
            "workloadRevision": WORKLOAD_REVISION
        });
        let digest = hex::encode(Sha256::digest(serde_json::to_vec(&digest_input)?));
        let expected = json!({
            "completedRequests": request_count,
            "requestBodyBytes": request_body_bytes,
            "responseBodyBytes": response_body_bytes
        });
        Ok(Self {
            lane,
            size,
            request_count,
            input,
            expected,
            digest,
            payload_bytes: request_body_bytes.saturating_add(response_body_bytes),
            request_body_bytes,
            response_body_bytes,
            provider,
            context,
            server,
        })
    }

    async fn execute(&self) -> Result<Value, Box<dyn Error>> {
        for _ in 0..self.request_count {
            let output = self
                .provider
                .invoke_with_context(CapabilityInvocationRequest {
                    capability: HTTP_REQUEST_CAPABILITY.into(),
                    operation: "request".into(),
                    descriptor_digest: String::new(),
                    request_schema_digest: String::new(),
                    response_schema_digest: String::new(),
                    input: self.input.clone(),
                    context: self.context.clone(),
                })
                .await?;
            if output.get("statusCode").and_then(Value::as_u64) != Some(200) {
                return Err(io::Error::other("HTTP benchmark response status changed").into());
            }
            if self.lane == Lane::LargeResponseStreaming {
                if output.pointer("/body/kind").and_then(Value::as_str) != Some("artifact")
                    || output.pointer("/body/size_bytes").and_then(Value::as_u64)
                        != Some(self.size as u64)
                {
                    return Err(io::Error::other("HTTP streaming artifact result changed").into());
                }
            } else if output.get("body") != Some(&json!({"ok": true})) {
                return Err(io::Error::other("HTTP benchmark response body changed").into());
            }
        }
        Ok(json!({
            "completedRequests": self.request_count,
            "requestBodyBytes": self.request_body_bytes,
            "responseBodyBytes": self.response_body_bytes
        }))
    }
}

struct BenchResolver {
    address: IpAddr,
}

#[async_trait]
impl EgressResolver for BenchResolver {
    async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        Ok(vec![self.address])
    }
}

#[derive(Default)]
struct BenchmarkArtifactStore {
    artifacts: Mutex<BTreeMap<String, Vec<u8>>>,
    sequence: AtomicUsize,
}

#[async_trait]
impl StreamingArtifactStore for BenchmarkArtifactStore {
    async fn begin_upload(
        &self,
        media_type: Option<String>,
        size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError> {
        let id = format!(
            "http-benchmark-{}",
            self.sequence.fetch_add(1, Ordering::Relaxed)
        );
        self.artifacts
            .lock()
            .map_err(|_| artifact_store_error())?
            .insert(id.clone(), Vec::new());
        Ok(UploadSession {
            id,
            media_type,
            size_hint,
            offset_bytes: 0,
            resume_token: None,
        })
    }

    async fn write_part(&self, session: &UploadSession, chunk: &[u8]) -> Result<(), OperatorError> {
        self.artifacts
            .lock()
            .map_err(|_| artifact_store_error())?
            .get_mut(&session.id)
            .ok_or_else(artifact_store_error)?
            .extend_from_slice(chunk);
        Ok(())
    }

    async fn finish_upload(
        &self,
        session: &UploadSession,
        expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError> {
        let artifacts = self.artifacts.lock().map_err(|_| artifact_store_error())?;
        let bytes = artifacts
            .get(&session.id)
            .ok_or_else(artifact_store_error)?;
        let digest = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
        if expected_digest.is_some_and(|expected| expected != digest) {
            return Err(artifact_store_error());
        }
        Ok(PayloadRef::Artifact {
            reference: session.id.clone(),
            digest,
            size_bytes: bytes.len() as u64,
            media_type: session.media_type.clone(),
        })
    }

    async fn abort_upload(&self, session: &UploadSession) -> Result<(), OperatorError> {
        self.artifacts
            .lock()
            .map_err(|_| artifact_store_error())?
            .remove(&session.id);
        Ok(())
    }

    async fn open_read(&self, reference: &str) -> Result<ArtifactReadStream, OperatorError> {
        let bytes = self
            .artifacts
            .lock()
            .map_err(|_| artifact_store_error())?
            .get(reference)
            .cloned()
            .ok_or_else(artifact_store_error)?;
        Ok(Box::pin(iter([Ok(bytes)])))
    }
}

fn artifact_store_error() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.BENCHMARK.ARTIFACT",
        "benchmark artifact store failed",
    )
    .with_kind(ConnectorErrorKind::Transient)
}

struct BenchServer {
    url: String,
    address: SocketAddr,
    requests: Arc<AtomicUsize>,
    connections: Arc<AtomicUsize>,
    join: JoinHandle<io::Result<()>>,
}

impl BenchServer {
    async fn start(
        response_body: Vec<u8>,
        content_type: &'static str,
        max_requests: usize,
    ) -> Result<Self, Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let url = format!("http://http-benchmark.test:{}/", address.port());
        let response_body = Arc::new(response_body);
        let requests = Arc::new(AtomicUsize::new(0));
        let connections = Arc::new(AtomicUsize::new(0));
        let requests_for_server = Arc::clone(&requests);
        let connections_for_server = Arc::clone(&connections);
        let (stop, _) = watch::channel(false);
        let join = tokio::spawn(run_bench_server(
            listener,
            response_body,
            content_type,
            max_requests,
            requests_for_server,
            connections_for_server,
            stop,
        ));
        Ok(Self {
            url,
            address,
            requests,
            connections,
            join,
        })
    }

    async fn finish(self) -> Result<Value, Box<dyn Error>> {
        self.join.await??;
        Ok(json!({
            "httpRequests": self.requests.load(Ordering::Relaxed),
            "acceptedConnections": self.connections.load(Ordering::Relaxed),
            "connectionReuses": self.requests.load(Ordering::Relaxed).saturating_sub(self.connections.load(Ordering::Relaxed))
        }))
    }
}

async fn run_bench_server(
    listener: TcpListener,
    response_body: Arc<Vec<u8>>,
    content_type: &'static str,
    max_requests: usize,
    requests: Arc<AtomicUsize>,
    connections: Arc<AtomicUsize>,
    stop: watch::Sender<bool>,
) -> io::Result<()> {
    let mut stop_receiver = stop.subscribe();
    let mut handlers = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            changed = stop_receiver.changed() => {
                if changed.is_err() || *stop_receiver.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                connections.fetch_add(1, Ordering::Relaxed);
                handlers.spawn(serve_bench_connection(
                    stream,
                    Arc::clone(&response_body),
                    content_type,
                    max_requests,
                    Arc::clone(&requests),
                    stop.clone(),
                    stop.subscribe(),
                ));
            }
        }
    }
    while let Some(result) = handlers.join_next().await {
        result.map_err(|_| io::Error::other("HTTP benchmark server task failed"))??;
    }
    Ok(())
}

async fn serve_bench_connection(
    mut stream: TcpStream,
    response_body: Arc<Vec<u8>>,
    content_type: &'static str,
    max_requests: usize,
    requests: Arc<AtomicUsize>,
    stop: watch::Sender<bool>,
    mut stop_receiver: watch::Receiver<bool>,
) -> io::Result<()> {
    loop {
        let has_request = tokio::select! {
            biased;
            changed = stop_receiver.changed() => {
                if changed.is_err() || *stop_receiver.borrow() {
                    return Ok(());
                }
                continue;
            }
            request = read_request(&mut stream) => request?,
        };
        if !has_request {
            return Ok(());
        }
        let completed = requests.fetch_add(1, Ordering::Relaxed) + 1;
        if completed > max_requests {
            let _ = stop.send(true);
            return Ok(());
        }
        let close = completed == max_requests;
        let connection = if close { "close" } else { "keep-alive" };
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: {connection}\r\n\r\n",
            response_body.len()
        );
        stream.write_all(headers.as_bytes()).await?;
        for chunk in response_body.chunks(16 * 1024) {
            stream.write_all(chunk).await?;
        }
        if close {
            let _ = stop.send(true);
            return Ok(());
        }
    }
}

async fn read_request(stream: &mut TcpStream) -> io::Result<bool> {
    let mut request = Vec::with_capacity(4_096);
    let mut request_end = None;
    let mut chunk = [0_u8; 16 * 1024];
    loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return if request.is_empty() {
                Ok(false)
            } else {
                Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "incomplete HTTP benchmark request",
                ))
            };
        }
        request.extend_from_slice(&chunk[..read]);
        if request_end.is_none()
            && let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n")
        {
            let headers = from_utf8(&request[..header_end]).map_err(|_| {
                io::Error::new(ErrorKind::InvalidData, "invalid HTTP request headers")
            })?;
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            request_end = Some(header_end + 4 + content_length);
        }
        if request_end.is_some_and(|end| request.len() >= end) {
            return Ok(true);
        }
    }
}

fn percentile(samples: &[u128], percentile: usize) -> u128 {
    if samples.is_empty() {
        return 0;
    }
    samples[((samples.len() - 1) * percentile)
        .div_ceil(100)
        .min(samples.len() - 1)]
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    if env::var_os("FLEKTOR_PROFILE_STEADY_STATE").is_some() {
        return None;
    }
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn main() -> Result<(), Box<dyn Error>> {
    #[cfg(feature = "alloc-profile")]
    let _allocation_profiler = AllocationProfiler::start()?;
    let command = BenchmarkCommand::from_environment()?;
    let runtime = RuntimeBuilder::new_current_thread().enable_all().build()?;
    runtime.block_on(command.run())
}

#[cfg(test)]
mod tests {
    use super::{HttpWorkload, Lane};

    #[tokio::test]
    async fn http_lanes_return_their_expected_results() {
        for lane in Lane::ALL {
            let size = lane.sizes()[0];
            let request_count = lane.requests_per_execution(size);
            let workload = HttpWorkload::new(lane, size, request_count)
                .await
                .expect("HTTP workload");
            let expected = workload.expected.clone();
            let actual = workload.execute().await.expect("HTTP benchmark execution");
            assert_eq!(actual, expected, "{}", lane.name());
            let totals = workload.server.finish().await.expect("server completion");
            assert_eq!(totals["httpRequests"], request_count);
            assert!(totals["acceptedConnections"].as_u64().unwrap_or_default() >= 1);
        }
    }
}
