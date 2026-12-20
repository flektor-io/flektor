//! Deterministic local fault injection and cancellation probes for provider tests.
//!
//! The kit binds only to loopback, keeps request history bounded, and closes its connection tasks
//! when shut down. It is exposed by the SDK's opt-in testing surface and adds no provider runtime.

use std::collections::BTreeMap;
use std::fmt::{self, Debug};
use std::future::Future;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::process::{ExitStatus, Stdio};
use std::str::from_utf8 as StrFromUtf8;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;
use url::form_urlencoded::parse as FormUrlencodedParse;

use hex::{decode, encode};
use ring::hmac;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::{Barrier, OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::{JoinError, JoinHandle, JoinSet};

use flektor_plugin_sdk::{
    BoundedResult, CancellationContext, ConnectorErrorKind, DATA_CANCELLED, DataErrorClass,
    DataProviderBudget, DataProviderLimits, Invocation, OperatorError, RetryPolicy, WriteIdentity,
};

const MAX_ACTIVE_CONNECTIONS: usize = 256;
const MAX_RECORDED_REQUESTS: usize = 1_024;
const MAX_FAULT_ROUTES: usize = 512;
const MAX_HUGE_RESPONSE_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_SEEDED_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_STALL_DURATION: Duration = Duration::from_secs(300);
const MAX_REQUEST_HEADER_BYTES: usize = 16 * 1024;
const MAX_S3_FIXTURE_BODY_BYTES: usize = 6 * 1024 * 1024;
const MAX_S3_FIXTURE_OBJECTS: usize = 128;
const CANCELLATION_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);
const CANCELLATION_SETUP_TIMEOUT: Duration = Duration::from_secs(10);
const BODY_PATTERN: [u8; 1_024] = [b'x'; 1_024];

/// Describes a deterministic response or connection fault for one local route.
#[derive(Clone, Debug)]
pub enum FaultBehavior {
    /// Sends a fixed status and response body.
    Respond {
        /// HTTP response status code.
        status: u16,
        /// Response body bytes.
        body: Vec<u8>,
    },
    /// Sends a response after selecting deterministic latency from a seeded profile.
    RespondWithSeededLatency {
        /// HTTP response status code.
        status: u16,
        /// Response body bytes.
        body: Vec<u8>,
        /// Per-route latency profile used for the response.
        profile: SeededLatencyProfile,
    },
    /// Sends seeded latency responses and replaces a seeded share of them with HTTP 500 errors or
    /// slow responses.
    RespondWithSeededFaults {
        /// HTTP response status code for requests that are not faulted.
        status: u16,
        /// Response body bytes for requests that are not errors.
        body: Vec<u8>,
        /// Per-route latency profile used for normal requests.
        profile: SeededLatencyProfile,
        /// Error and slow-response schedule.
        faults: SeededFaults,
    },
    /// Closes the connection after writing the requested number of response bytes.
    CutAfter {
        /// Number of response bytes written before the connection is cut.
        bytes: usize,
    },
    /// Writes a partial response, waits, then continues or is cancelled by the client.
    StallAfter {
        /// Number of response bytes written before waiting.
        bytes: usize,
        /// Maximum stall duration.
        duration: Duration,
    },
    /// Redirects the request to a supplied location.
    Redirect {
        /// Value returned in the HTTP `Location` header.
        location: String,
    },
    /// Streams a bounded response body of the requested size.
    Huge {
        /// Number of response bytes to stream.
        bytes: u64,
    },
    /// Keeps the connection open until the client disconnects or the server shuts down.
    HangForever,
    /// Resets the connection without sending a response.
    ResetConnection,
}

/// Reproducible per-route latency percentiles for benchmark HTTP responses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeededLatencyProfile {
    seed: u64,
    p50: Duration,
    p95: Duration,
    p99: Duration,
}

impl SeededLatencyProfile {
    /// Creates a latency profile with ordered percentiles no greater than five minutes.
    pub fn new(
        seed: u64,
        p50: Duration,
        p95: Duration,
        p99: Duration,
    ) -> Result<Self, ProviderFaultKitError> {
        if p50 > p95 || p95 > p99 || p99 > MAX_STALL_DURATION {
            return Err(ProviderFaultKitError::InvalidResponse);
        }
        Ok(Self {
            seed,
            p50,
            p95,
            p99,
        })
    }

    /// Returns the benchmark series default: p50 80 ms, p95 200 ms, p99 300 ms.
    pub fn benchmark_default(seed: u64) -> Self {
        Self {
            seed,
            p50: Duration::from_millis(80),
            p95: Duration::from_millis(200),
            p99: Duration::from_millis(300),
        }
    }

    fn sample(&self, route: &str, sequence: u64) -> Duration {
        if self.p50 == self.p95 && self.p95 == self.p99 {
            return self.p50;
        }
        let route_hash = route.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
        });
        let random = splitmix64(self.seed ^ route_hash ^ sequence);
        let quantile = random % 10_000;
        let p50 = self.p50.as_nanos();
        let p95 = self.p95.as_nanos();
        let p99 = self.p99.as_nanos();
        let nanos = match quantile {
            0..=4_999 => p50 * u128::from(quantile) / 5_000,
            5_000..=9_499 => p50 + (p95 - p50) * u128::from(quantile - 5_000) / 4_500,
            9_500..=9_899 => p95 + (p99 - p95) * u128::from(quantile - 9_500) / 400,
            _ => p99,
        };
        Duration::from_nanos(nanos as u64)
    }
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

/// What a seeded fault schedule does to one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeededFaultOutcome {
    /// The request gets the route's normal response and latency profile.
    Normal,
    /// The request gets an HTTP 500 response without a latency sample.
    Error,
    /// The request waits for the slow delay before the normal response.
    Slow,
}

/// Reproducible error and slow-response ratios for one benchmark route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeededFaults {
    seed: u64,
    error_per_mille: u16,
    slow_per_mille: u16,
    slow_delay: Duration,
}

impl SeededFaults {
    /// Creates a schedule whose error and slow ratios together stay within 1,000 per mille.
    pub fn new(
        seed: u64,
        error_per_mille: u16,
        slow_per_mille: u16,
        slow_delay: Duration,
    ) -> Result<Self, ProviderFaultKitError> {
        if u32::from(error_per_mille) + u32::from(slow_per_mille) > 1_000
            || slow_delay > MAX_STALL_DURATION
        {
            return Err(ProviderFaultKitError::InvalidResponse);
        }
        Ok(Self {
            seed,
            error_per_mille,
            slow_per_mille,
            slow_delay,
        })
    }

    /// Returns the delay applied to a slow request.
    pub fn slow_delay(&self) -> Duration {
        self.slow_delay
    }

    /// Selects the outcome of the request with the given per-route sequence number.
    pub fn outcome(&self, route: &str, sequence: u64) -> SeededFaultOutcome {
        let route_hash = route.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
        });
        let bucket = splitmix64(self.seed ^ route_hash.rotate_left(17) ^ sequence) % 1_000;
        if bucket < u64::from(self.error_per_mille) {
            SeededFaultOutcome::Error
        } else if bucket < u64::from(self.error_per_mille) + u64::from(self.slow_per_mille) {
            SeededFaultOutcome::Slow
        } else {
            SeededFaultOutcome::Normal
        }
    }
}

impl FaultBehavior {
    fn validate(&self) -> Result<(), ProviderFaultKitError> {
        match self {
            Self::Respond { status, .. } if !(100..=599).contains(status) => {
                Err(ProviderFaultKitError::InvalidResponse)
            }
            Self::RespondWithSeededLatency {
                status,
                body,
                profile,
            } if !(100..=599).contains(status)
                || body.len() > MAX_SEEDED_RESPONSE_BYTES
                || profile.p50 > profile.p95
                || profile.p95 > profile.p99
                || profile.p99 > MAX_STALL_DURATION =>
            {
                Err(ProviderFaultKitError::InvalidResponse)
            }
            Self::RespondWithSeededFaults {
                status,
                body,
                profile,
                ..
            } if !(100..=599).contains(status)
                || body.len() > MAX_SEEDED_RESPONSE_BYTES
                || profile.p50 > profile.p95
                || profile.p95 > profile.p99
                || profile.p99 > MAX_STALL_DURATION =>
            {
                Err(ProviderFaultKitError::InvalidResponse)
            }
            Self::Redirect { location }
                if (location.contains('\r') || location.contains('\n')) || location.is_empty() =>
            {
                Err(ProviderFaultKitError::InvalidResponse)
            }
            Self::Huge { bytes } if *bytes > MAX_HUGE_RESPONSE_BYTES => {
                Err(ProviderFaultKitError::InvalidResponse)
            }
            Self::StallAfter { duration, .. } if *duration > MAX_STALL_DURATION => {
                Err(ProviderFaultKitError::InvalidResponse)
            }
            _ => Ok(()),
        }
    }
}

/// A request line observed by the fault server without retaining headers or payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedRequest {
    method: String,
    path: String,
}

impl RecordedRequest {
    /// Returns the HTTP method from the request line.
    pub fn method(&self) -> &str {
        &self.method
    }

    /// Returns the request path without its query string.
    pub fn path(&self) -> &str {
        &self.path
    }
}

/// Reports invalid fault-server or cancellation-harness configuration and runtime failures.
#[derive(Debug, Error)]
pub enum ProviderFaultKitError {
    /// A route is malformed, duplicated, or outside the configured bound.
    #[error("fault server route is invalid or duplicated")]
    InvalidRoute,
    /// A fault behavior or response falls outside the configured bound.
    #[error("fault server response configuration is invalid")]
    InvalidResponse,
    /// The loopback listener could not be created.
    #[error("fault server could not bind its loopback listener: <redacted>")]
    Bind(#[source] io::Error),
    /// The fault-server task failed while accepting or serving a request.
    #[error("fault server accept loop failed: <redacted>")]
    Serve(#[source] io::Error),
    /// A server task failed to join.
    #[error("fault server task failed to join")]
    Join(#[from] JoinError),
    /// The invocation count is outside the supported range.
    #[error("cancellation harness invocation count must be between 1 and 256")]
    InvalidInvocationCount,
    /// The local S3 fixture credentials are empty or exceed their bounds.
    #[error("S3 fixture credentials are invalid")]
    InvalidS3FixtureCredentials,
    /// A local S3 fixture object is malformed or exceeds its bounds.
    #[error("S3 fixture object is invalid or exceeds its configured limit")]
    InvalidS3FixtureObject,
    /// An external fixture process could not start or finish.
    #[error("external fixture process could not be started or joined: <redacted>")]
    Process(#[source] io::Error),
    /// An external fixture process did not finish before its deadline.
    #[error("external fixture process exceeded its configured wait deadline")]
    ProcessTimeout,
}

struct ServerState {
    open_connections: AtomicUsize,
    lose_next_s3_put_response: AtomicBool,
    fail_next_s3_put: AtomicBool,
    requests: Mutex<Vec<RecordedRequest>>,
    route_sequences: Mutex<BTreeMap<String, u64>>,
    connection_updates: watch::Sender<usize>,
    request_updates: watch::Sender<usize>,
}

impl ServerState {
    fn new() -> Self {
        let (connection_updates, _) = watch::channel(0);
        let (request_updates, _) = watch::channel(0);
        Self {
            open_connections: AtomicUsize::new(0),
            lose_next_s3_put_response: AtomicBool::new(false),
            fail_next_s3_put: AtomicBool::new(false),
            requests: Mutex::new(Vec::new()),
            route_sequences: Mutex::new(BTreeMap::new()),
            connection_updates,
            request_updates,
        }
    }

    fn connection_started(&self) {
        let count = self.open_connections.fetch_add(1, Ordering::AcqRel) + 1;
        self.connection_updates.send_replace(count);
    }

    fn connection_finished(&self) {
        let count = self.open_connections.fetch_sub(1, Ordering::AcqRel) - 1;
        self.connection_updates.send_replace(count);
    }

    fn record_request(&self, request: RecordedRequest) {
        let mut requests = self
            .requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if requests.len() < MAX_RECORDED_REQUESTS {
            requests.push(request);
            self.request_updates.send_replace(requests.len());
        }
    }

    fn seeded_request_count(&self) -> u64 {
        self.route_sequences
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .sum()
    }

    fn request_count(&self) -> usize {
        self.requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    fn next_route_sequence(&self, path: &str) -> u64 {
        let mut sequences = self
            .route_sequences
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let sequence = sequences.entry(path.to_owned()).or_default();
        let current = *sequence;
        *sequence = sequence.saturating_add(1);
        current
    }
}

struct ConnectionLease {
    state: Arc<ServerState>,
}

impl Drop for ConnectionLease {
    fn drop(&mut self) {
        self.state.connection_finished();
    }
}

/// A bounded HTTP/1.1 fault server bound to an ephemeral loopback port.
pub struct FaultyHttpServer {
    address: SocketAddr,
    routes: Arc<BTreeMap<String, Arc<FaultBehavior>>>,
    state: Arc<ServerState>,
    shutdown: CancellationContext,
    task: Option<JoinHandle<io::Result<()>>>,
}

impl FaultyHttpServer {
    /// Starts a local server with one behavior assigned to each absolute request path.
    pub async fn start(
        routes: Vec<(String, FaultBehavior)>,
    ) -> Result<Self, ProviderFaultKitError> {
        if routes.is_empty() || routes.len() > MAX_FAULT_ROUTES {
            return Err(ProviderFaultKitError::InvalidRoute);
        }
        let mut route_map = BTreeMap::new();
        for (path, behavior) in routes {
            if !path.starts_with('/')
                || path.len() > 2_048
                || path.contains(['\r', '\n', '?', '#'])
                || route_map.contains_key(&path)
            {
                return Err(ProviderFaultKitError::InvalidRoute);
            }
            behavior.validate()?;
            route_map.insert(path, Arc::new(behavior));
        }
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(ProviderFaultKitError::Bind)?;
        let address = listener.local_addr().map_err(ProviderFaultKitError::Bind)?;
        let routes = Arc::new(route_map);
        let state = Arc::new(ServerState::new());
        let shutdown = CancellationContext::default();
        let task = ServerRunner {
            listener,
            routes: Arc::clone(&routes),
            state: Arc::clone(&state),
            shutdown: shutdown.clone(),
            connections: Arc::new(Semaphore::new(MAX_ACTIVE_CONNECTIONS)),
        };
        Ok(Self {
            address,
            routes,
            state,
            shutdown,
            task: Some(tokio::spawn(task.run())),
        })
    }

    /// Returns the ephemeral loopback address used by the server.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Builds a URL for a configured route.
    pub fn url(&self, path: &str) -> Result<String, ProviderFaultKitError> {
        if !self.routes.contains_key(path) {
            return Err(ProviderFaultKitError::InvalidRoute);
        }
        Ok(format!("http://{}{path}", self.address))
    }

    /// Returns how many requests the seeded-latency and seeded-fault routes have served.
    pub fn seeded_requests(&self) -> u64 {
        self.state.seeded_request_count()
    }

    /// Returns the number of accepted connections whose handlers have not finished.
    pub fn open_connections(&self) -> usize {
        self.state.open_connections.load(Ordering::Acquire)
    }

    /// Returns bounded request-line records without headers or request bodies.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state
            .requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Waits until the server has recorded at least `minimum` request lines.
    pub async fn wait_for_requests(&self, minimum: usize) {
        let mut updates = self.state.request_updates.subscribe();
        loop {
            if *updates.borrow_and_update() >= minimum {
                return;
            }
            if updates.changed().await.is_err() {
                return;
            }
        }
    }

    /// Waits until all accepted connection handlers have finished.
    pub async fn wait_for_no_connections(&self) {
        let mut updates = self.state.connection_updates.subscribe();
        loop {
            if *updates.borrow_and_update() == 0 {
                return;
            }
            if updates.changed().await.is_err() {
                return;
            }
        }
    }

    /// Stops accepting requests, aborts active connections, and joins the server task.
    pub async fn shutdown(mut self) -> Result<(), ProviderFaultKitError> {
        self.shutdown.cancel();
        if let Some(task) = self.task.take() {
            task.await
                .map_err(ProviderFaultKitError::Join)?
                .map_err(ProviderFaultKitError::Serve)?;
        }
        Ok(())
    }
}

impl Drop for FaultyHttpServer {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Credentials accepted by the local S3 fixture for SigV4 verification.
pub struct S3FixtureCredentials {
    access_key_id: String,
    secret_access_key: String,
}

impl S3FixtureCredentials {
    /// Creates credentials for a bounded local S3 fixture.
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
    ) -> Result<Self, ProviderFaultKitError> {
        let access_key_id = access_key_id.into();
        let secret_access_key = secret_access_key.into();
        if access_key_id.is_empty()
            || secret_access_key.is_empty()
            || access_key_id.len() > 256
            || secret_access_key.len() > 256
            || access_key_id.bytes().any(|byte| byte.is_ascii_whitespace())
        {
            return Err(ProviderFaultKitError::InvalidS3FixtureCredentials);
        }
        Ok(Self {
            access_key_id,
            secret_access_key,
        })
    }
}

impl fmt::Debug for S3FixtureCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3FixtureCredentials")
            .field("access_key_id", &"[redacted]")
            .field("secret_access_key", &"[redacted]")
            .finish()
    }
}

/// A bounded in-process S3-compatible server for provider tests.
pub struct FixtureS3Server {
    address: SocketAddr,
    state: Arc<ServerState>,
    objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    uploads: Arc<Mutex<BTreeMap<String, FixtureMultipartUpload>>>,
    shutdown: CancellationContext,
    task: Option<JoinHandle<io::Result<()>>>,
}

impl FixtureS3Server {
    /// Starts a loopback object service that validates AWS Signature Version 4 requests.
    pub async fn start(credentials: S3FixtureCredentials) -> Result<Self, ProviderFaultKitError> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(ProviderFaultKitError::Bind)?;
        let address = listener.local_addr().map_err(ProviderFaultKitError::Bind)?;
        let state = Arc::new(ServerState::new());
        let objects = Arc::new(Mutex::new(BTreeMap::new()));
        let uploads = Arc::new(Mutex::new(BTreeMap::new()));
        let shutdown = CancellationContext::default();
        let task = FixtureS3Runner {
            listener,
            credentials: Arc::new(credentials),
            state: Arc::clone(&state),
            objects: Arc::clone(&objects),
            uploads: Arc::clone(&uploads),
            shutdown: shutdown.clone(),
            connections: Arc::new(Semaphore::new(MAX_ACTIVE_CONNECTIONS)),
        };
        Ok(Self {
            address,
            state,
            objects,
            uploads,
            shutdown,
            task: Some(tokio::spawn(task.run())),
        })
    }

    /// Returns the local endpoint used by the object service.
    pub fn endpoint(&self) -> String {
        format!("http://{}", self.address)
    }

    /// Seeds an object while keeping the fixture's stored body and object count bounded.
    pub fn set_object(
        &self,
        bucket: &str,
        key: &str,
        body: impl Into<Vec<u8>>,
    ) -> Result<(), ProviderFaultKitError> {
        let path = Self::object_path(bucket, key)?;
        let body = body.into();
        if body.len() > MAX_S3_FIXTURE_BODY_BYTES {
            return Err(ProviderFaultKitError::InvalidS3FixtureObject);
        }
        let mut objects = self
            .objects
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !objects.contains_key(&path) && objects.len() >= MAX_S3_FIXTURE_OBJECTS {
            return Err(ProviderFaultKitError::InvalidS3FixtureObject);
        }
        objects.insert(path, body);
        Ok(())
    }

    /// Returns a bounded snapshot of objects stored by the fixture.
    pub fn objects(&self) -> BTreeMap<String, Vec<u8>> {
        self.objects
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Returns the number of live multipart sessions held by the bounded fixture.
    pub fn active_multipart_uploads(&self) -> usize {
        self.uploads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    /// Causes the next successful plain object PUT to commit and then lose its response.
    pub fn lose_next_put_response(&self) {
        self.state
            .lose_next_s3_put_response
            .store(true, Ordering::Release);
    }

    /// Causes the next plain object PUT to fail before storing its body.
    pub fn fail_next_put(&self) {
        self.state.fail_next_s3_put.store(true, Ordering::Release);
    }

    /// Returns bounded request-line records without credentials or payloads.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state
            .requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Waits until the server has observed the requested number of transfers.
    pub async fn wait_for_requests(&self, minimum: usize) {
        let mut updates = self.state.request_updates.subscribe();
        loop {
            if *updates.borrow_and_update() >= minimum.min(MAX_RECORDED_REQUESTS) {
                return;
            }
            if updates.changed().await.is_err() {
                return;
            }
        }
    }

    /// Stops accepting transfers, closes active connections, and joins the server task.
    pub async fn shutdown(mut self) -> Result<(), ProviderFaultKitError> {
        self.shutdown.cancel();
        if let Some(task) = self.task.take() {
            task.await
                .map_err(ProviderFaultKitError::Join)?
                .map_err(ProviderFaultKitError::Serve)?;
        }
        Ok(())
    }

    fn object_path(bucket: &str, key: &str) -> Result<String, ProviderFaultKitError> {
        if bucket.is_empty()
            || key.is_empty()
            || bucket.contains('/')
            || bucket.contains(['\\', '\r', '\n'])
            || key.contains(['\\', '\r', '\n'])
        {
            return Err(ProviderFaultKitError::InvalidS3FixtureObject);
        }
        let path = format!("/{bucket}/{key}");
        if path.len() > 2_048 {
            return Err(ProviderFaultKitError::InvalidS3FixtureObject);
        }
        Ok(path)
    }
}

impl Drop for FixtureS3Server {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

struct FixtureS3Runner {
    listener: TcpListener,
    credentials: Arc<S3FixtureCredentials>,
    state: Arc<ServerState>,
    objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    uploads: Arc<Mutex<BTreeMap<String, FixtureMultipartUpload>>>,
    shutdown: CancellationContext,
    connections: Arc<Semaphore>,
}

impl FixtureS3Runner {
    async fn run(self) -> io::Result<()> {
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                _ = self.shutdown.cancelled() => break,
                accepted = self.listener.accept() => {
                    let (stream, _) = accepted?;
                    if let Ok(permit) = Arc::clone(&self.connections).try_acquire_owned() {
                        self.state.connection_started();
                        tasks.spawn(FixtureS3Connection {
                            stream,
                            credentials: Arc::clone(&self.credentials),
                            state: Arc::clone(&self.state),
                            objects: Arc::clone(&self.objects),
                            uploads: Arc::clone(&self.uploads),
                            _permit: permit,
                            _lease: ConnectionLease { state: Arc::clone(&self.state) },
                        }.run());
                    }
                }
                joined = tasks.join_next(), if !tasks.is_empty() => {
                    let _joined = joined;
                }
            }
        }
        tasks.abort_all();
        while let Some(_joined) = tasks.join_next().await {}
        Ok(())
    }
}

struct FixtureS3Connection {
    stream: TcpStream,
    credentials: Arc<S3FixtureCredentials>,
    state: Arc<ServerState>,
    objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    uploads: Arc<Mutex<BTreeMap<String, FixtureMultipartUpload>>>,
    _permit: OwnedSemaphorePermit,
    _lease: ConnectionLease,
}

impl FixtureS3Connection {
    async fn run(mut self) {
        let request = match S3FixtureRequest::read(&mut self.stream).await {
            Ok(Some(request)) => request,
            Ok(None) | Err(_) => return,
        };
        self.state.record_request(RecordedRequest {
            method: request.method.clone(),
            path: request.path().to_owned(),
        });
        let status = if SigV4Verifier::new(&self.credentials).verify(&request) {
            self.transfer(&request).await
        } else {
            self.respond(403, b"Access Denied", None).await
        };
        let _ = status;
        let _ = self.stream.shutdown().await;
    }

    async fn transfer(&mut self, request: &S3FixtureRequest) -> io::Result<()> {
        match request.method.as_str() {
            "GET" => {
                if request.query_parameter("list-type") == Some("2") {
                    return self.list_objects(request).await;
                }
                let object = self
                    .objects
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .get(request.path())
                    .cloned();
                match object {
                    Some(body) => {
                        let etag = encode(Sha256::digest(&body).as_slice());
                        self.respond(200, &body, Some(&etag)).await
                    }
                    None => self.respond(404, b"Not Found", None).await,
                }
            }
            "PUT" => {
                if let (Some(upload_id), Some(part_number)) = (
                    request.query_parameter("uploadId"),
                    request
                        .query_parameter("partNumber")
                        .and_then(|value| value.parse::<u16>().ok()),
                ) {
                    return self.upload_part(request, upload_id, part_number).await;
                }
                if self.state.fail_next_s3_put.swap(false, Ordering::AcqRel) {
                    return self.respond(503, b"Injected S3 PUT failure", None).await;
                }
                let inserted = {
                    let mut objects = self
                        .objects
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if !objects.contains_key(request.path())
                        && objects.len() >= MAX_S3_FIXTURE_OBJECTS
                    {
                        false
                    } else {
                        objects.insert(request.path().to_owned(), request.body.clone());
                        true
                    }
                };
                if !inserted {
                    return self.respond(503, b"Fixture Full", None).await;
                }
                let etag = encode(Sha256::digest(&request.body).as_slice());
                if self
                    .state
                    .lose_next_s3_put_response
                    .swap(false, Ordering::AcqRel)
                {
                    return Ok(());
                }
                self.respond(200, b"", Some(&etag)).await
            }
            "HEAD" => {
                let exists = self
                    .objects
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .contains_key(request.path());
                if exists {
                    self.respond(200, b"", None).await
                } else {
                    self.respond(404, b"", None).await
                }
            }
            "DELETE" => {
                if let Some(upload_id) = request.query_parameter("uploadId") {
                    self.uploads
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .remove(upload_id);
                } else {
                    self.objects
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .remove(request.path());
                }
                self.respond(204, b"", None).await
            }
            "POST" if request.query_parameter("uploads").is_some() => {
                let upload_id = format!("upload-{}", self.state.request_count());
                let inserted = {
                    let mut uploads = self
                        .uploads
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if uploads.len() >= MAX_S3_FIXTURE_OBJECTS {
                        false
                    } else {
                        uploads.insert(
                            upload_id.clone(),
                            FixtureMultipartUpload {
                                object_path: request.path().to_owned(),
                                parts: BTreeMap::new(),
                            },
                        );
                        true
                    }
                };
                if !inserted {
                    return self.respond(503, b"Fixture Full", None).await;
                }
                let body = format!(
                    "<InitiateMultipartUploadResult><UploadId>{upload_id}</UploadId></InitiateMultipartUploadResult>"
                );
                self.respond(200, body.as_bytes(), None).await
            }
            "POST" => {
                let Some(upload_id) = request.query_parameter("uploadId") else {
                    return self.respond(400, b"Invalid Request", None).await;
                };
                if !request.body.starts_with(b"<CompleteMultipartUpload>") {
                    return self.respond(400, b"Invalid Request", None).await;
                }
                let upload = self
                    .uploads
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(upload_id);
                let Some(upload) = upload.filter(|upload| upload.object_path == request.path())
                else {
                    return self.respond(404, b"NoSuchUpload", None).await;
                };
                let total_bytes = upload
                    .parts
                    .values()
                    .map(|(_, bytes)| bytes.len())
                    .sum::<usize>();
                if total_bytes > MAX_S3_FIXTURE_BODY_BYTES {
                    return self.respond(413, b"Fixture Full", None).await;
                }
                let mut body = Vec::with_capacity(total_bytes);
                for (_, part) in upload.parts.into_values() {
                    body.extend_from_slice(&part);
                }
                let inserted = {
                    let mut objects = self
                        .objects
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if !objects.contains_key(request.path())
                        && objects.len() >= MAX_S3_FIXTURE_OBJECTS
                    {
                        false
                    } else {
                        objects.insert(request.path().to_owned(), body);
                        true
                    }
                };
                if !inserted {
                    return self.respond(503, b"Fixture Full", None).await;
                }
                self.respond(200, b"<CompleteMultipartUploadResult />", None)
                    .await
            }
            _ => self.respond(405, b"Method Not Allowed", None).await,
        }
    }

    async fn upload_part(
        &mut self,
        request: &S3FixtureRequest,
        upload_id: &str,
        part_number: u16,
    ) -> io::Result<()> {
        if part_number == 0 || request.body.is_empty() {
            return self.respond(400, b"Invalid Part", None).await;
        }
        let part_status = {
            let mut uploads = self
                .uploads
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match uploads
                .get_mut(upload_id)
                .filter(|upload| upload.object_path == request.path())
            {
                None => Err(404),
                Some(upload)
                    if upload.parts.len() >= 10_000 && !upload.parts.contains_key(&part_number) =>
                {
                    Err(400)
                }
                Some(upload) => {
                    let etag = encode(Sha256::digest(&request.body).as_slice());
                    upload
                        .parts
                        .insert(part_number, (etag.clone(), request.body.clone()));
                    Ok(etag)
                }
            }
        };
        let etag = match part_status {
            Ok(etag) => etag,
            Err(404) => return self.respond(404, b"NoSuchUpload", None).await,
            Err(_) => return self.respond(400, b"TooManyParts", None).await,
        };
        self.respond(200, b"", Some(&etag)).await
    }

    async fn list_objects(&mut self, request: &S3FixtureRequest) -> io::Result<()> {
        let bucket_prefix = request
            .path()
            .strip_prefix('/')
            .and_then(|path| path.split_once('/'))
            .map(|(bucket, _)| format!("/{bucket}/"))
            .unwrap_or_default();
        let prefix = FormUrlencodedParse(request.query().as_bytes())
            .find_map(|(name, value)| (name == "prefix").then(|| value.into_owned()))
            .unwrap_or_default();
        let body = {
            let objects = self
                .objects
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut body = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
            for key in objects
                .keys()
                .filter_map(|path| path.strip_prefix(&bucket_prefix))
            {
                if key.starts_with(&prefix) {
                    body.push_str("<Contents><Key>");
                    body.push_str(key);
                    body.push_str("</Key></Contents>");
                }
            }
            body.push_str("</ListBucketResult>");
            body
        };
        self.respond(200, body.as_bytes(), None).await
    }

    async fn respond(&mut self, status: u16, body: &[u8], etag: Option<&str>) -> io::Result<()> {
        let reason = match status {
            200 => "OK",
            204 => "No Content",
            403 => "Forbidden",
            404 => "Not Found",
            400 => "Bad Request",
            405 => "Method Not Allowed",
            413 => "Payload Too Large",
            503 => "Service Unavailable",
            _ => "Fixture Error",
        };
        let mut response = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        );
        if let Some(etag) = etag {
            response.push_str("ETag: \"");
            response.push_str(etag);
            response.push_str("\"\r\n");
        }
        response.push_str("\r\n");
        self.stream.write_all(response.as_bytes()).await?;
        self.stream.write_all(body).await
    }
}

struct FixtureMultipartUpload {
    object_path: String,
    parts: BTreeMap<u16, (String, Vec<u8>)>,
}

struct S3FixtureRequest {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl S3FixtureRequest {
    async fn read(stream: &mut TcpStream) -> io::Result<Option<Self>> {
        let mut bytes = Vec::with_capacity(1_024);
        let mut chunk = [0_u8; 1_024];
        let header_end = loop {
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                return Ok(None);
            }
            if bytes.len().saturating_add(read)
                > MAX_REQUEST_HEADER_BYTES + MAX_S3_FIXTURE_BODY_BYTES
            {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "S3 request exceeds fixture limit",
                ));
            }
            bytes.extend_from_slice(&chunk[..read]);
            if let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                break end;
            }
            if bytes.len() > MAX_REQUEST_HEADER_BYTES {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "S3 request headers exceed fixture limit",
                ));
            }
        };
        let header_body_start = header_end + 4;
        let header = StrFromUtf8(&bytes[..header_end]).map_err(|_| {
            io::Error::new(ErrorKind::InvalidData, "S3 request headers are invalid")
        })?;
        let mut lines = header.split("\r\n");
        let request_line = lines
            .next()
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "S3 request line is missing"))?;
        let mut request_parts = request_line.split_ascii_whitespace();
        let method = request_parts
            .next()
            .filter(|method| matches!(*method, "GET" | "PUT" | "HEAD" | "POST" | "DELETE"))
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "S3 method is unsupported"))?;
        let target = request_parts
            .next()
            .filter(|target| target.starts_with('/') && target.len() <= 2_048)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "S3 path is invalid"))?;
        let mut headers = BTreeMap::new();
        for line in lines {
            let (name, value) = line
                .split_once(':')
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "S3 header is invalid"))?;
            let name = name.to_ascii_lowercase();
            if headers.insert(name, value.trim().to_owned()).is_some() {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "S3 header is duplicated",
                ));
            }
        }
        if headers.contains_key("transfer-encoding") {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "chunked S3 requests are unsupported",
            ));
        }
        let content_length = headers
            .get("content-length")
            .map(|value| value.parse::<usize>())
            .transpose()
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "S3 content length is invalid"))?
            .unwrap_or_default();
        if content_length > MAX_S3_FIXTURE_BODY_BYTES {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "S3 body exceeds fixture limit",
            ));
        }
        let mut body = bytes[header_body_start..].to_vec();
        body.truncate(content_length);
        while body.len() < content_length {
            let remaining = content_length - body.len();
            let read_length = remaining.min(chunk.len());
            let read = stream.read(&mut chunk[..read_length]).await?;
            if read == 0 {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "S3 body is incomplete",
                ));
            }
            body.extend_from_slice(&chunk[..read]);
        }
        Ok(Some(Self {
            method: method.to_owned(),
            target: target.to_owned(),
            headers,
            body,
        }))
    }

    fn path(&self) -> &str {
        self.target.split('?').next().unwrap_or(&self.target)
    }

    fn query(&self) -> &str {
        self.target
            .split_once('?')
            .map(|(_, query)| query)
            .unwrap_or("")
    }

    fn query_parameter(&self, name: &str) -> Option<&str> {
        self.query().split('&').find_map(|pair| {
            let (candidate, value) = pair.split_once('=')?;
            (candidate == name).then_some(value)
        })
    }
}

struct SigV4Verifier<'a> {
    credentials: &'a S3FixtureCredentials,
}

impl<'a> SigV4Verifier<'a> {
    fn new(credentials: &'a S3FixtureCredentials) -> Self {
        Self { credentials }
    }

    fn verify(&self, request: &S3FixtureRequest) -> bool {
        let Some(authorization) = request.headers.get("authorization") else {
            return false;
        };
        let Some(authorization) = authorization.strip_prefix("AWS4-HMAC-SHA256 Credential=") else {
            return false;
        };
        let Some((credential, signed)) = authorization.split_once(", SignedHeaders=") else {
            return false;
        };
        let Some((signed_headers, signature)) = signed.split_once(", Signature=") else {
            return false;
        };
        let mut scope = credential.split('/');
        let Some(access_key_id) = scope.next() else {
            return false;
        };
        let Some(date_stamp) = scope.next() else {
            return false;
        };
        let Some(region) = scope.next() else {
            return false;
        };
        if access_key_id != self.credentials.access_key_id
            || scope.next() != Some("s3")
            || scope.next() != Some("aws4_request")
            || scope.next().is_some()
        {
            return false;
        }
        let Some(host) = request.headers.get("host") else {
            return false;
        };
        let Some(amz_date) = request.headers.get("x-amz-date") else {
            return false;
        };
        if amz_date.len() != 16
            || !amz_date.is_ascii()
            || &amz_date[..8] != date_stamp
            || !amz_date.ends_with('Z')
        {
            return false;
        }
        let payload_hash = encode(Sha256::digest(&request.body).as_slice());
        if request
            .headers
            .get("x-amz-content-sha256")
            .is_none_or(|provided| provided != &payload_hash)
        {
            return false;
        }
        let canonical_headers = match signed_headers {
            "host;x-amz-content-sha256;x-amz-date"
                if !request.headers.contains_key("x-amz-server-side-encryption") =>
            {
                format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n")
            }
            "host;x-amz-content-sha256;x-amz-date;x-amz-server-side-encryption" => {
                let Some(encryption) = request.headers.get("x-amz-server-side-encryption") else {
                    return false;
                };
                if encryption != "AES256" {
                    return false;
                }
                format!(
                    "host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\nx-amz-server-side-encryption:{encryption}\n"
                )
            }
            _ => return false,
        };
        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            request.method,
            request.path(),
            request.query(),
            canonical_headers,
            signed_headers,
            payload_hash
        );
        let credential_scope = format!("{date_stamp}/{region}/s3/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
            encode(Sha256::digest(canonical_request.as_bytes()).as_slice())
        );
        let Some(signature) = decode(signature).ok() else {
            return false;
        };
        let signing_key =
            Self::signing_key(&self.credentials.secret_access_key, date_stamp, region);
        hmac::verify(&signing_key, string_to_sign.as_bytes(), &signature).is_ok()
    }

    fn signing_key(secret: &str, date_stamp: &str, region: &str) -> hmac::Key {
        let date_key = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, format!("AWS4{secret}").as_bytes()),
            date_stamp.as_bytes(),
        );
        let region_key = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, date_key.as_ref()),
            region.as_bytes(),
        );
        let service_key = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, region_key.as_ref()),
            b"s3",
        );
        let signing = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, service_key.as_ref()),
            b"aws4_request",
        );
        hmac::Key::new(hmac::HMAC_SHA256, signing.as_ref())
    }
}

struct ServerRunner {
    listener: TcpListener,
    routes: Arc<BTreeMap<String, Arc<FaultBehavior>>>,
    state: Arc<ServerState>,
    shutdown: CancellationContext,
    connections: Arc<Semaphore>,
}

impl ServerRunner {
    async fn run(self) -> io::Result<()> {
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                _ = self.shutdown.cancelled() => break,
                accepted = self.listener.accept() => {
                    let (stream, _) = accepted?;
                    if let Ok(permit) = self.connections.clone().try_acquire_owned() {
                        self.state.connection_started();
                        tasks.spawn(FaultyConnection {
                            stream,
                            routes: Arc::clone(&self.routes),
                            state: Arc::clone(&self.state),
                            shutdown: self.shutdown.clone(),
                            _permit: permit,
                            _lease: ConnectionLease { state: Arc::clone(&self.state) },
                        }.run());
                    }
                }
                joined = tasks.join_next(), if !tasks.is_empty() => {
                    let _joined = joined;
                }
            }
        }
        tasks.abort_all();
        while let Some(_joined) = tasks.join_next().await {}
        Ok(())
    }
}

struct FaultyConnection {
    stream: TcpStream,
    routes: Arc<BTreeMap<String, Arc<FaultBehavior>>>,
    state: Arc<ServerState>,
    shutdown: CancellationContext,
    _permit: OwnedSemaphorePermit,
    _lease: ConnectionLease,
}

impl FaultyConnection {
    async fn run(mut self) {
        let request = match Self::read_request(&mut self.stream).await {
            Ok(Some(request)) => request,
            Ok(None) | Err(_) => return,
        };
        self.state.record_request(request.clone());
        let behavior = self.routes.get(&request.path).cloned();
        match behavior {
            Some(behavior) => match behavior.as_ref() {
                FaultBehavior::Respond { status, body } => {
                    let _ = self.write_headers(*status, body.len() as u64, None).await;
                    let _ = self.stream.write_all(body).await;
                }
                FaultBehavior::RespondWithSeededLatency {
                    status,
                    body,
                    profile,
                } => {
                    let delay = profile
                        .sample(&request.path, self.state.next_route_sequence(&request.path));
                    let shutdown = self.shutdown.clone();
                    tokio::select! {
                        _ = shutdown.cancelled() => return,
                        _ = TimeSleep(delay) => {}
                    }
                    let delay_nanos = delay.as_nanos().min(u128::from(u64::MAX)) as u64;
                    let extra = format!(
                        "Content-Type: application/json\r\nx-flektor-benchmark-delay-nanos: {delay_nanos}\r\n"
                    );
                    if self
                        .write_headers_with_extra(*status, body.len() as u64, None, &extra)
                        .await
                        .is_ok()
                    {
                        let _ = self.stream.write_all(body).await;
                    }
                }
                FaultBehavior::RespondWithSeededFaults {
                    status,
                    body,
                    profile,
                    faults,
                } => {
                    let sequence = self.state.next_route_sequence(&request.path);
                    let (status, body, delay) = match faults.outcome(&request.path, sequence) {
                        SeededFaultOutcome::Error => {
                            (500, br#"{"error":"injected"}"#.as_slice(), Duration::ZERO)
                        }
                        SeededFaultOutcome::Slow => (*status, body.as_slice(), faults.slow_delay()),
                        SeededFaultOutcome::Normal => (
                            *status,
                            body.as_slice(),
                            profile.sample(&request.path, sequence),
                        ),
                    };
                    let shutdown = self.shutdown.clone();
                    tokio::select! {
                        _ = shutdown.cancelled() => return,
                        _ = TimeSleep(delay) => {}
                    }
                    let delay_nanos = delay.as_nanos().min(u128::from(u64::MAX)) as u64;
                    let extra = format!(
                        "Content-Type: application/json\r\nx-flektor-benchmark-delay-nanos: {delay_nanos}\r\n"
                    );
                    if self
                        .write_headers_with_extra(status, body.len() as u64, None, &extra)
                        .await
                        .is_ok()
                    {
                        let _ = self.stream.write_all(body).await;
                    }
                }
                FaultBehavior::CutAfter { bytes } => {
                    let content_length = (*bytes as u64).saturating_add(1);
                    if self.write_headers(200, content_length, None).await.is_ok() {
                        let _ = Self::write_pattern(&mut self.stream, *bytes as u64).await;
                    }
                }
                FaultBehavior::StallAfter { bytes, duration } => {
                    let content_length = (*bytes as u64).saturating_add(1);
                    if self.write_headers(200, content_length, None).await.is_ok() {
                        let _ = Self::write_pattern(&mut self.stream, *bytes as u64).await;
                        let shutdown = self.shutdown.clone();
                        tokio::select! {
                            _ = shutdown.cancelled() => return,
                            peer = TimeTimeout(*duration, self.wait_for_peer()) => {
                                if peer.is_ok() {
                                    return;
                                }
                            }
                        }
                        let _ = self.stream.write_all(b"x").await;
                    }
                }
                FaultBehavior::Redirect { location } => {
                    let _ = self.write_headers(302, 0, Some(location.as_str())).await;
                }
                FaultBehavior::Huge { bytes } => {
                    if self.write_headers(200, *bytes, None).await.is_ok() {
                        let _ = Self::write_pattern(&mut self.stream, *bytes).await;
                    }
                }
                FaultBehavior::HangForever => {
                    let shutdown = self.shutdown.clone();
                    let _ = tokio::select! {
                        _ = shutdown.cancelled() => Ok(()),
                        result = self.wait_for_peer() => result,
                    };
                }
                FaultBehavior::ResetConnection => {}
            },
            None => {
                let _ = self.write_headers(404, 0, None).await;
            }
        }
        let _ = self.stream.shutdown().await;
    }

    async fn read_request(stream: &mut TcpStream) -> io::Result<Option<RecordedRequest>> {
        let mut header = Vec::with_capacity(1_024);
        let mut chunk = [0_u8; 1_024];
        loop {
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                return Ok(None);
            }
            if header.len().saturating_add(read) > MAX_REQUEST_HEADER_BYTES {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "request headers too large",
                ));
            }
            header.extend_from_slice(&chunk[..read]);
            let Some(end) = header.windows(4).position(|window| window == b"\r\n\r\n") else {
                continue;
            };
            let line_end = header[..end]
                .windows(2)
                .position(|window| window == b"\r\n")
                .unwrap_or(end);
            let line = StrFromUtf8(&header[..line_end])
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "invalid request line"))?;
            let mut fields = line.split_ascii_whitespace();
            let method = fields
                .next()
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing method"))?;
            let target = fields
                .next()
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "missing path"))?;
            let path = target.split('?').next().unwrap_or(target);
            return Ok(Some(RecordedRequest {
                method: method.to_owned(),
                path: path.to_owned(),
            }));
        }
    }

    async fn write_headers(
        &mut self,
        status: u16,
        content_length: u64,
        location: Option<&str>,
    ) -> io::Result<()> {
        self.write_headers_with_extra(status, content_length, location, "")
            .await
    }

    async fn write_headers_with_extra(
        &mut self,
        status: u16,
        content_length: u64,
        location: Option<&str>,
        extra: &str,
    ) -> io::Result<()> {
        let reason = match status {
            200 => "OK",
            201 => "Created",
            302 => "Found",
            404 => "Not Found",
            _ => "Fault",
        };
        let mut headers = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Length: {content_length}\r\nConnection: close\r\n"
        );
        if let Some(location) = location {
            headers.push_str("Location: ");
            headers.push_str(location);
            headers.push_str("\r\n");
        }
        headers.push_str(extra);
        headers.push_str("\r\n");
        self.stream.write_all(headers.as_bytes()).await
    }

    async fn write_pattern(stream: &mut TcpStream, mut bytes: u64) -> io::Result<()> {
        while bytes > 0 {
            let write = bytes.min(BODY_PATTERN.len() as u64) as usize;
            stream.write_all(&BODY_PATTERN[..write]).await?;
            bytes -= write as u64;
        }
        Ok(())
    }

    async fn wait_for_peer(&mut self) -> io::Result<()> {
        let mut buffer = [0_u8; 1_024];
        loop {
            if self.stream.read(&mut buffer).await? == 0 {
                return Ok(());
            }
        }
    }
}

/// A bounded deterministic harness for concurrently cancelling provider invocations.
pub struct MassCancellationHarness {
    invocations: usize,
    seed: u64,
}

/// A bounded test fixture for shared data-provider guarantees.
pub struct DataProviderHarness {
    cancellation: MassCancellationHarness,
}

impl DataProviderHarness {
    /// Creates a data-provider fixture with deterministic mass-cancellation ordering.
    pub fn new(invocations: usize, seed: u64) -> Result<Self, ProviderFaultKitError> {
        Ok(Self {
            cancellation: MassCancellationHarness::new(invocations, seed)?,
        })
    }

    /// Returns the bounded concurrent-cancellation fixture.
    pub fn cancellation(&self) -> &MassCancellationHarness {
        &self.cancellation
    }

    /// Derives a write identity or returns the shared unsupported-operation error.
    pub fn write_identity(
        &self,
        invocation: &Invocation,
        connector_namespace: &str,
        operation_scope: &str,
    ) -> Result<WriteIdentity, OperatorError> {
        WriteIdentity::from_invocation(invocation, connector_namespace, operation_scope)
    }

    /// Creates a per-invocation cursor and buffer budget.
    pub fn budget(&self, limits: DataProviderLimits) -> Result<DataProviderBudget, OperatorError> {
        DataProviderBudget::new(limits)
    }

    /// Creates a result counter that rejects rows or bytes beyond the supplied limits.
    pub fn bounded_result(
        &self,
        limits: DataProviderLimits,
    ) -> Result<BoundedResult, OperatorError> {
        BoundedResult::new(limits)
    }

    /// Maps a provider-native classification to the stable shared data error class.
    pub fn classify(&self, kind: &ConnectorErrorKind) -> DataErrorClass {
        DataErrorClass::from_error_kind(kind)
    }

    /// Reports whether the declared operation can be retried automatically.
    pub fn permits_automatic_retry(&self, policy: RetryPolicy) -> bool {
        policy.permits_automatic_retry()
    }

    /// Creates a probe for diagnostics emitted by a provider fixture.
    pub fn redaction_probe<I, S>(&self, sentinels: I) -> RedactionProbe
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        RedactionProbe::new(sentinels)
    }
}

/// A bounded test fixture for child processes, daemon-like servers, and provider cancellation.
pub struct ExternalExecutionHarness {
    cancellation: MassCancellationHarness,
    child_processes: Arc<Semaphore>,
}

impl ExternalExecutionHarness {
    /// Creates an external execution fixture with bounded invocation and process counts.
    pub fn new(invocations: usize, seed: u64) -> Result<Self, ProviderFaultKitError> {
        Ok(Self {
            cancellation: MassCancellationHarness::new(invocations, seed)?,
            child_processes: Arc::new(Semaphore::new(MAX_ACTIVE_CONNECTIONS)),
        })
    }

    /// Returns the bounded provider mass-cancellation harness.
    pub fn cancellation(&self) -> &MassCancellationHarness {
        &self.cancellation
    }

    /// Starts a daemon-like local HTTP fixture with deterministic faults.
    pub async fn start_daemon(
        &self,
        routes: Vec<(String, FaultBehavior)>,
    ) -> Result<FaultyHttpServer, ProviderFaultKitError> {
        FaultyHttpServer::start(routes).await
    }

    /// Starts a remote faulty HTTP fixture for provider reconciliation tests.
    pub async fn start_remote_server(
        &self,
        routes: Vec<(String, FaultBehavior)>,
    ) -> Result<FaultyHttpServer, ProviderFaultKitError> {
        FaultyHttpServer::start(routes).await
    }

    /// Starts one quiet child process and bounds the total concurrent children to 256.
    pub async fn start_process(
        &self,
        command: &mut Command,
    ) -> Result<ManagedExternalProcess, ProviderFaultKitError> {
        let permit = Arc::clone(&self.child_processes)
            .acquire_owned()
            .await
            .map_err(|_| ProviderFaultKitError::InvalidInvocationCount)?;
        command
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let child = command.spawn().map_err(ProviderFaultKitError::Process)?;
        Ok(ManagedExternalProcess {
            child,
            _permit: permit,
        })
    }

    /// Creates a redaction probe for provider error and log assertions.
    pub fn redaction_probe<I, S>(&self, sentinels: I) -> RedactionProbe
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        RedactionProbe::new(sentinels)
    }
}

/// A child process owned by the external execution test fixture.
pub struct ManagedExternalProcess {
    child: Child,
    _permit: OwnedSemaphorePermit,
}

impl ManagedExternalProcess {
    /// Waits for process completion and terminates it if the wait deadline expires.
    pub async fn wait(mut self, deadline: Duration) -> Result<ExitStatus, ProviderFaultKitError> {
        match TimeTimeout(deadline, self.child.wait()).await {
            Ok(Ok(status)) => Ok(status),
            Ok(Err(error)) => Err(ProviderFaultKitError::Process(error)),
            Err(_) => {
                self.terminate_child().await?;
                Err(ProviderFaultKitError::ProcessTimeout)
            }
        }
    }

    /// Terminates and reaps the child process.
    pub async fn terminate(mut self) -> Result<ExitStatus, ProviderFaultKitError> {
        self.terminate_child().await
    }

    async fn terminate_child(&mut self) -> Result<ExitStatus, ProviderFaultKitError> {
        let _ = self.child.kill().await;
        self.child
            .wait()
            .await
            .map_err(ProviderFaultKitError::Process)
    }
}

impl MassCancellationHarness {
    /// Creates a harness for one through 256 concurrent invocations.
    pub fn new(invocations: usize, seed: u64) -> Result<Self, ProviderFaultKitError> {
        if !(1..=MAX_ACTIVE_CONNECTIONS).contains(&invocations) {
            return Err(ProviderFaultKitError::InvalidInvocationCount);
        }
        Ok(Self { invocations, seed })
    }

    /// Runs invocations and cancels their shared contexts in a seed-stable order.
    pub async fn run<F, Fut>(&self, make: F) -> CancellationReport
    where
        F: Fn(usize, CancellationContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), OperatorError>> + Send + 'static,
    {
        self.run_inner(None, make).await
    }

    /// Waits for a local server to observe a request before cancelling the invocations.
    pub async fn run_with_server<F, Fut>(
        &self,
        server: &FaultyHttpServer,
        minimum_requests: usize,
        make: F,
    ) -> CancellationReport
    where
        F: Fn(usize, CancellationContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), OperatorError>> + Send + 'static,
    {
        self.run_inner(Some((server, minimum_requests)), make).await
    }

    async fn run_inner<F, Fut>(
        &self,
        server: Option<(&FaultyHttpServer, usize)>,
        make: F,
    ) -> CancellationReport
    where
        F: Fn(usize, CancellationContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), OperatorError>> + Send + 'static,
    {
        let make = Arc::new(make);
        let barrier = Arc::new(Barrier::new(self.invocations + 1));
        let mut cancellation_contexts = Vec::with_capacity(self.invocations);
        let mut tasks = JoinSet::new();
        for index in 0..self.invocations {
            let context = CancellationContext::default();
            cancellation_contexts.push(context.clone());
            let make = Arc::clone(&make);
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                barrier.wait().await;
                let result = make(index, context).await;
                match result {
                    Ok(()) => InvocationOutcome::Completed,
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "FLEKTOR.OPERATOR.CANCELLED" | DATA_CANCELLED
                        ) =>
                    {
                        InvocationOutcome::Cancelled
                    }
                    Err(_) => InvocationOutcome::Failed,
                }
            });
        }
        barrier.wait().await;
        let mut observed_requests = 0;
        if let Some((server, minimum_requests)) = server {
            let _request_gate = TimeTimeout(
                CANCELLATION_SETUP_TIMEOUT,
                server.wait_for_requests(minimum_requests.min(MAX_RECORDED_REQUESTS)),
            )
            .await;
            observed_requests = server.state.request_count();
        }
        let order = self.cancellation_order();
        for index in order {
            cancellation_contexts[index].cancel();
            TaskYieldNow().await;
        }

        let mut report = CancellationReport {
            started: self.invocations,
            observed_requests,
            ..CancellationReport::default()
        };
        let joined = TimeTimeout(CANCELLATION_DRAIN_TIMEOUT, async {
            while let Some(result) = tasks.join_next().await {
                match result {
                    Ok(InvocationOutcome::Completed) => report.completed += 1,
                    Ok(InvocationOutcome::Cancelled) => report.cancelled += 1,
                    Ok(InvocationOutcome::Failed) | Err(_) => report.failed += 1,
                }
            }
        })
        .await;
        if joined.is_err() {
            report.leaked_tasks = tasks.len();
            tasks.abort_all();
            while let Some(_joined) = tasks.join_next().await {}
        }
        if let Some((server, _)) = server {
            let _connections_closed =
                TimeTimeout(CANCELLATION_DRAIN_TIMEOUT, server.wait_for_no_connections()).await;
            report.open_connections = server.open_connections();
        }
        report
    }

    fn cancellation_order(&self) -> Vec<usize> {
        let mut order: Vec<usize> = (0..self.invocations).collect();
        let mut state = self.seed ^ 0x9e37_79b9_7f4a_7c15;
        for end in (1..order.len()).rev() {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let random = state.wrapping_mul(0x2545_f491_4f6c_dd1d);
            order.swap(end, (random as usize) % (end + 1));
        }
        order
    }
}

enum InvocationOutcome {
    Completed,
    Cancelled,
    Failed,
}

/// Summarizes invocation completion and resources observed by the cancellation harness.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CancellationReport {
    /// Number of invocations started by the harness.
    pub started: usize,
    /// Number of requests observed before cancellation began.
    pub observed_requests: usize,
    /// Number of invocations that completed successfully.
    pub completed: usize,
    /// Number of invocations that returned a cancellation result.
    pub cancelled: usize,
    /// Number of invocations that failed for another reason.
    pub failed: usize,
    /// Number of tasks still running after the cancellation drain deadline.
    pub leaked_tasks: usize,
    /// Number of server connections still open after the cancellation drain deadline.
    pub open_connections: usize,
}

impl CancellationReport {
    /// Returns whether every invocation and observed server connection completed cleanly.
    pub fn is_clean(&self) -> bool {
        self.failed == 0 && self.leaked_tasks == 0 && self.open_connections == 0
    }
}

/// Identifies the output channel where a redaction sentinel was found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedactionLocation {
    /// Formatted debug output passed to the probe.
    DebugOutput,
    /// A captured log record.
    CapturedLog,
}

/// Describes a redaction failure without retaining or displaying the sentinel value.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("redaction sentinel {sentinel_index} appeared in {location:?}")]
pub struct RedactionError {
    /// Index of the sentinel in the probe's input sequence.
    pub sentinel_index: usize,
    /// Output channel in which the sentinel was found.
    pub location: RedactionLocation,
}

/// Checks provider diagnostics and captured log records for supplied secret sentinels.
pub struct RedactionProbe {
    sentinels: Vec<String>,
}

impl RedactionProbe {
    /// Creates a probe from non-empty sentinel values that must never appear in diagnostics.
    pub fn new<I, S>(sentinels: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            sentinels: sentinels
                .into_iter()
                .map(Into::into)
                .filter(|sentinel: &String| !sentinel.is_empty())
                .collect(),
        }
    }

    /// Returns an error when a formatted diagnostic contains a sentinel.
    pub fn assert_absent(&self, output: &impl Debug) -> Result<(), RedactionError> {
        self.assert_text(&format!("{output:?}"), RedactionLocation::DebugOutput)
    }

    /// Validates log records captured by the caller's existing logging test backend.
    pub fn capture_logs<F>(&self, capture: F) -> Result<Vec<String>, RedactionError>
    where
        F: FnOnce() -> Vec<String>,
    {
        let records = capture();
        for record in &records {
            self.assert_text(record, RedactionLocation::CapturedLog)?;
        }
        Ok(records)
    }

    fn assert_text(&self, output: &str, location: RedactionLocation) -> Result<(), RedactionError> {
        for (sentinel_index, sentinel) in self.sentinels.iter().enumerate() {
            if output.contains(sentinel) {
                return Err(RedactionError {
                    sentinel_index,
                    location,
                });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "provider_fault_kit_tests.rs"]
mod tests;
