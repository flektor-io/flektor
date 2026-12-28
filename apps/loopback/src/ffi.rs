//! C ABI pointer boundary, buffer ownership, and opaque host lifecycle handle.

#![deny(
    clippy::undocumented_unsafe_blocks,
    clippy::multiple_unsafe_ops_per_block
)]

use serde::Deserialize;
use serde_json::{Value, from_slice, to_vec};
use std::{
    error::Error,
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    ptr::{self, NonNull},
    slice, str,
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::runtime::Handle as RuntimeHandle;
#[cfg(feature = "test-session")]
use tokio::runtime::Runtime as RuntimeRuntime;
#[cfg(feature = "test-session")]
use tokio::sync::mpsc::error::TryRecvError as SyncMpscErrorTryRecvError;
use tokio::sync::oneshot;

use flektor_contracts::domain::context::{Principal, ProductScope};
use flektor_contracts::domain::error::CoreError;
#[cfg(feature = "test-session")]
use flektor_contracts::domain::error::ErrorCode;
use flektor_contracts::domain::error::{ErrorPhase, FlektorError};
#[cfg(feature = "test-session")]
use flektor_contracts::domain::state::HumanTaskCompletion;
#[cfg(feature = "test-session")]
use flektor_contracts::ports::{
    ActivationIntent, ActivationOutcome, WorkerActivationPort, WorkerActivationResult,
};
use flektor_host::protocol_impl::EmbeddedControlHost;
use flektor_sdk::Scope;
#[cfg(feature = "test-session")]
use flektor_sdk::Workflow;
#[cfg(feature = "test-session")]
use flektor_sdk::testing::{
    Handler, TestExecution, TestSession, TestWorkflowRegistration, TestkitError,
};
#[cfg(feature = "test-session")]
use std::collections::BTreeMap;
#[cfg(feature = "test-session")]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(feature = "test-session")]
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::{
    FLEKTOR_LOOPBACK_HOST_ABI_VERSION, LoopbackOptions, MAX_OPTIONS_BYTES, MAX_STOP_DEADLINE_MS,
    STATUS_INVALID_ARGUMENT, STATUS_OK, STATUS_PANIC, STATUS_START_FAILED, STATUS_STOP_FAILED,
    STATUS_TIMEOUT, bridge_info, cancel_startup, run_process_host, start_thread,
};

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlektorLoopbackBuffer {
    pub data: *mut u8,
    pub len: usize,
}

impl Default for FlektorLoopbackBuffer {
    fn default() -> Self {
        Self {
            data: ptr::null_mut(),
            len: 0,
        }
    }
}

#[repr(C)]
pub struct FlektorLoopbackHost {
    inner: Mutex<Option<LoopbackHost>>,
    close_timeout_ms: u64,
}

/// Opaque handle to the engine-backed session used by SDK workflow tests.
#[cfg(feature = "test-session")]
pub struct FlektorTestSession {
    inner: Arc<Mutex<TestSessionState>>,
    code_bridge: Arc<TestSessionCodeBridge>,
    dispatches: Mutex<BTreeMap<String, oneshot::Receiver<Result<Value, TestkitError>>>>,
    next_dispatch: AtomicU64,
}

#[cfg(feature = "test-session")]
struct TestSessionState {
    runtime: RuntimeRuntime,
    session: TestSession,
    registrations: BTreeMap<String, TestWorkflowRegistration>,
    executions: BTreeMap<String, TestExecution>,
    next_registration: u64,
}

#[cfg(feature = "test-session")]
enum TestSessionCodeMessage {
    Activation {
        intent: Box<ActivationIntent>,
        completion: oneshot::Sender<WorkerActivationResult>,
        delivery_attempt: u32,
        fence: u64,
    },
    Quiescent,
}

#[cfg(feature = "test-session")]
struct PendingTestSessionCode {
    completion: oneshot::Sender<WorkerActivationResult>,
    delivery_attempt: u32,
    fence: u64,
}

#[cfg(feature = "test-session")]
struct TestSessionCodeBridge {
    sender: UnboundedSender<TestSessionCodeMessage>,
    receiver: Mutex<UnboundedReceiver<TestSessionCodeMessage>>,
    pending: Mutex<BTreeMap<String, PendingTestSessionCode>>,
    next_fence: AtomicU64,
}

#[cfg(feature = "test-session")]
struct TestSessionCodePort {
    bridge: Arc<TestSessionCodeBridge>,
}

#[cfg(feature = "test-session")]
#[async_trait::async_trait]
impl WorkerActivationPort for TestSessionCodePort {
    async fn activate(
        &self,
        intent: ActivationIntent,
    ) -> Result<WorkerActivationResult, CoreError> {
        intent
            .validate()
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        let fence = self.bridge.next_fence.fetch_add(1, Ordering::Relaxed);
        let fence = fence.max(1);
        let (completion, result) = oneshot::channel();
        self.bridge
            .sender
            .send(TestSessionCodeMessage::Activation {
                delivery_attempt: intent.attempt.max(1),
                intent: Box::new(intent),
                completion,
                fence,
            })
            .map_err(|_| CoreError::MessageHandlerUnavailable)?;
        result
            .await
            .map_err(|_| CoreError::MessageHandlerUnavailable)
    }
}

#[cfg(feature = "test-session")]
impl TestSessionCodeBridge {
    fn new() -> Arc<Self> {
        let (sender, receiver) = unbounded_channel();
        Arc::new(Self {
            sender,
            receiver: Mutex::new(receiver),
            pending: Mutex::new(BTreeMap::new()),
            next_fence: AtomicU64::new(1),
        })
    }

    fn take(&self) -> Result<Value, TestkitError> {
        let mut receiver = self
            .receiver
            .lock()
            .map_err(|_| TestkitError::Runtime(String::new()))?;
        match receiver.try_recv() {
            Ok(TestSessionCodeMessage::Activation {
                intent,
                completion,
                delivery_attempt,
                fence,
            }) => {
                let activation_id = intent.activation_id.clone();
                self.pending
                    .lock()
                    .map_err(|_| TestkitError::Runtime(String::new()))?
                    .insert(
                        activation_id.clone(),
                        PendingTestSessionCode {
                            completion,
                            delivery_attempt,
                            fence,
                        },
                    );
                Ok(serde_json::json!({
                    "kind": "activation",
                    "activationId": activation_id,
                    "intent": intent,
                }))
            }
            Ok(TestSessionCodeMessage::Quiescent) => Ok(serde_json::json!({"kind": "quiescent"})),
            Err(SyncMpscErrorTryRecvError::Empty) => Ok(serde_json::json!({"kind": "pending"})),
            Err(SyncMpscErrorTryRecvError::Disconnected) => {
                Ok(serde_json::json!({"kind": "closed"}))
            }
        }
    }

    fn complete(&self, request: &Value) -> Result<Value, TestkitError> {
        let object = request.as_object().ok_or_else(test_session_case_error)?;
        let activation_id = object
            .get("activationId")
            .and_then(Value::as_str)
            .ok_or_else(test_session_case_error)?;
        let outcome = match object.get("result").and_then(Value::as_array) {
            Some(bytes) => {
                let bytes = bytes
                    .iter()
                    .map(|byte| byte.as_u64().and_then(|byte| u8::try_from(byte).ok()))
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(test_session_case_error)?;
                ActivationOutcome::Succeeded(bytes)
            }
            None => ActivationOutcome::Failed(Box::new(FlektorError::new(
                ErrorCode::Internal,
                ErrorPhase::NodeRun,
                "Code workflow callback failed",
            ))),
        };
        let pending = self
            .pending
            .lock()
            .map_err(|_| TestkitError::Runtime(String::new()))?
            .remove(activation_id)
            .ok_or_else(test_session_case_error)?;
        let result = WorkerActivationResult {
            activation_id: activation_id.to_owned(),
            delivery_attempt: pending.delivery_attempt,
            fence: pending.fence,
            outcome,
        };
        pending
            .completion
            .send(result)
            .map_err(|_| TestkitError::Runtime(String::new()))?;
        Ok(Value::Null)
    }

    fn finish_drive(&self) {
        let _ = self.sender.send(TestSessionCodeMessage::Quiescent);
    }
}

#[cfg(feature = "test-session")]
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TestSessionOptions {
    #[serde(default)]
    handlers: BTreeMap<String, Vec<TestHandlerReply>>,
    #[serde(default)]
    secrets: BTreeMap<String, String>,
    #[serde(default)]
    seed: Option<u64>,
}

#[cfg(feature = "test-session")]
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum TestHandlerReply {
    Output { value: Value },
    Failure { code: String },
}

/// Safe lifecycle access to the private native bridge for Rust-side integration tests.
#[doc(hidden)]
pub struct BridgeSession {
    handle: NonNull<FlektorLoopbackHost>,
}

impl BridgeSession {
    /// Start a Host through the same exported function used by native SDK loaders.
    pub fn start(options: &[u8]) -> Result<Self, BridgeFailure> {
        let mut handle = ptr::null_mut();
        let mut error = OwnedBuffer::default();
        // SAFETY: `options` remains readable for the call and both output pointers refer to live
        // local storage owned by this wrapper.
        let status = unsafe {
            flektor_loopback_host_start(
                options.as_ptr(),
                options.len(),
                &mut handle,
                error.as_mut_ptr(),
            )
        };
        if status != STATUS_OK {
            return Err(BridgeFailure::from_status(status, error));
        }
        let handle = NonNull::new(handle).ok_or_else(|| {
            BridgeFailure::new(STATUS_START_FAILED, "bridge returned a null host handle")
        })?;
        Ok(Self { handle })
    }

    /// Cancel a startup associated with the `startupId` in its options.
    pub fn cancel_start(startup_id: &str) -> Result<(), BridgeFailure> {
        let mut error = OwnedBuffer::default();
        // SAFETY: `startup_id` remains readable for the call and `error` owns the writable output.
        let status = unsafe {
            flektor_loopback_host_cancel_start(
                startup_id.as_ptr(),
                startup_id.len(),
                error.as_mut_ptr(),
            )
        };
        if status == STATUS_OK {
            Ok(())
        } else {
            Err(BridgeFailure::from_status(status, error))
        }
    }

    /// Return a copied Connect endpoint for the running Host.
    pub fn endpoint(&self) -> Result<String, BridgeFailure> {
        let mut endpoint = OwnedBuffer::default();
        let mut error = OwnedBuffer::default();
        // SAFETY: the session owns a live handle and both buffers provide valid writable outputs.
        let status = unsafe {
            flektor_loopback_host_endpoint(
                self.handle.as_ptr(),
                endpoint.as_mut_ptr(),
                error.as_mut_ptr(),
            )
        };
        if status == STATUS_OK {
            endpoint.into_string()
        } else {
            Err(BridgeFailure::from_status(status, error))
        }
    }

    /// Return a copied bearer token for the running Host.
    pub fn token(&self) -> Result<String, BridgeFailure> {
        let mut token = OwnedBuffer::default();
        let mut error = OwnedBuffer::default();
        // SAFETY: the session owns a live handle and both buffers provide valid writable outputs.
        let status = unsafe {
            flektor_loopback_host_token(
                self.handle.as_ptr(),
                token.as_mut_ptr(),
                error.as_mut_ptr(),
            )
        };
        if status == STATUS_OK {
            token.into_string()
        } else {
            Err(BridgeFailure::from_status(status, error))
        }
    }

    pub fn admin_endpoint(&self) -> Result<String, BridgeFailure> {
        let mut endpoint = OwnedBuffer::default();
        let mut error = OwnedBuffer::default();
        // SAFETY: the session owns a live handle and both buffers provide valid writable outputs.
        let status = unsafe {
            flektor_loopback_host_admin_endpoint(
                self.handle.as_ptr(),
                endpoint.as_mut_ptr(),
                error.as_mut_ptr(),
            )
        };
        if status == STATUS_OK {
            endpoint.into_string()
        } else {
            Err(BridgeFailure::from_status(status, error))
        }
    }

    pub fn admin_token(&self) -> Result<String, BridgeFailure> {
        let mut token = OwnedBuffer::default();
        let mut error = OwnedBuffer::default();
        // SAFETY: the session owns a live handle and both buffers provide valid writable outputs.
        let status = unsafe {
            flektor_loopback_host_admin_token(
                self.handle.as_ptr(),
                token.as_mut_ptr(),
                error.as_mut_ptr(),
            )
        };
        if status == STATUS_OK {
            token.into_string()
        } else {
            Err(BridgeFailure::from_status(status, error))
        }
    }

    /// Runs one workflow circuit-breaker control operation through the in-process Host.
    pub fn workflow_circuit_breaker(&self, request: &Value) -> Result<Value, BridgeFailure> {
        let request = to_vec(request)
            .map_err(|error| BridgeFailure::new(STATUS_INVALID_ARGUMENT, error.to_string()))?;
        let mut response = OwnedBuffer::default();
        let mut error = OwnedBuffer::default();
        // SAFETY: the session owns a live handle; request bytes remain readable and both output
        // buffers are valid writable locations for ABI-owned results.
        let status = unsafe {
            flektor_loopback_host_workflow_circuit_breaker(
                self.handle.as_ptr(),
                request.as_ptr(),
                request.len(),
                response.as_mut_ptr(),
                error.as_mut_ptr(),
            )
        };
        if status != STATUS_OK {
            return Err(BridgeFailure::from_status(status, error));
        }
        let bytes = response
            .as_bytes()
            .map_err(|message| BridgeFailure::new(STATUS_STOP_FAILED, message))?;
        from_slice(bytes).map_err(|error| BridgeFailure::new(STATUS_STOP_FAILED, error.to_string()))
    }

    /// Stop the Host, preserving the ABI's bounded and repeatable shutdown behavior.
    pub fn stop(&self, deadline_ms: u64) -> Result<(), BridgeFailure> {
        let mut error = OwnedBuffer::default();
        // SAFETY: the session owns a live handle and `error` provides a valid writable output.
        let status = unsafe {
            flektor_loopback_host_stop(self.handle.as_ptr(), deadline_ms, error.as_mut_ptr())
        };
        if status == STATUS_OK {
            Ok(())
        } else {
            Err(BridgeFailure::from_status(status, error))
        }
    }
}

impl Drop for BridgeSession {
    fn drop(&mut self) {
        // SAFETY: this wrapper uniquely owns the handle and calls the matching free exactly once.
        unsafe { flektor_loopback_host_free(self.handle.as_ptr()) };
    }
}

/// Typed status and message returned from a native bridge operation.
#[doc(hidden)]
#[derive(Debug, PartialEq, Eq)]
pub struct BridgeFailure {
    pub status: i32,
    pub message: String,
}

impl BridgeFailure {
    fn new(status: i32, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    fn from_status(status: i32, error: OwnedBuffer) -> Self {
        let message = match error.into_string() {
            Ok(message) => message,
            Err(_) => String::from("bridge returned an invalid UTF-8 error buffer"),
        };
        Self { status, message }
    }
}

impl fmt::Display for BridgeFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "bridge status {}: <redacted>", self.status)
    }
}

impl Error for BridgeFailure {}

/// Reads the bridge identity through the exported information function.
#[doc(hidden)]
pub struct BridgeInfo;

impl BridgeInfo {
    /// Return the bridge identity document without exposing its native output buffer.
    pub fn read() -> Result<Value, BridgeFailure> {
        let mut info = OwnedBuffer::default();
        let mut error = OwnedBuffer::default();
        // SAFETY: both buffers are live local outputs and the ABI accepts these writable pointers.
        let status = unsafe { flektor_loopback_host_info(info.as_mut_ptr(), error.as_mut_ptr()) };
        if status != STATUS_OK {
            return Err(BridgeFailure::from_status(status, error));
        }
        let bytes = info
            .as_bytes()
            .map_err(|message| BridgeFailure::new(STATUS_STOP_FAILED, message))?;
        from_slice(bytes).map_err(|error| BridgeFailure::new(STATUS_STOP_FAILED, error.to_string()))
    }
}

#[derive(Default)]
struct OwnedBuffer {
    buffer: FlektorLoopbackBuffer,
}

impl OwnedBuffer {
    fn as_mut_ptr(&mut self) -> *mut FlektorLoopbackBuffer {
        &mut self.buffer
    }

    fn as_bytes(&self) -> Result<&[u8], &'static str> {
        if self.buffer.len == 0 {
            return Ok(&[]);
        }
        if self.buffer.data.is_null() {
            return Err("bridge returned a null non-empty buffer");
        }
        // SAFETY: the ABI owns this allocation until `OwnedBuffer::drop`; a non-empty buffer has a
        // non-null pointer and the reported length is the initialized allocation length.
        Ok(unsafe { slice::from_raw_parts(self.buffer.data, self.buffer.len) })
    }

    fn into_string(self) -> Result<String, BridgeFailure> {
        let bytes = self
            .as_bytes()
            .map_err(|message| BridgeFailure::new(STATUS_STOP_FAILED, message))?;
        String::from_utf8(bytes.to_vec()).map_err(|_| {
            BridgeFailure::new(STATUS_STOP_FAILED, "bridge returned a non-UTF-8 buffer")
        })
    }
}

impl Drop for OwnedBuffer {
    fn drop(&mut self) {
        // SAFETY: this wrapper owns the ABI buffer and frees it exactly once.
        unsafe { flektor_loopback_host_buffer_free(&mut self.buffer) };
    }
}

pub(super) struct LoopbackHost {
    endpoint: String,
    token: String,
    admin_endpoint: Option<String>,
    admin_token: Option<String>,
    control: Option<Arc<EmbeddedControlHost>>,
    runtime_handle: Option<RuntimeHandle>,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WorkflowCircuitBreakerRequest {
    operation: String,
    scope: Scope,
    workflow_id: String,
    version: String,
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    until_ms: Option<i64>,
    #[serde(default)]
    principal: Option<Principal>,
}

fn dispatch_workflow_circuit_breaker(
    control: &EmbeddedControlHost,
    runtime_handle: &RuntimeHandle,
    request: WorkflowCircuitBreakerRequest,
) -> Result<Value, (i32, String)> {
    let scope = ProductScope::new(
        request.scope.organization,
        request.scope.project,
        request.scope.environment,
    )
    .map_err(|_| {
        (
            STATUS_INVALID_ARGUMENT,
            "workflow breaker scope is invalid".into(),
        )
    })?;
    let breaker = runtime_handle.block_on(control.workflow_circuit_breaker(scope));
    let result = runtime_handle.block_on(async {
        let principal = || {
            request
                .principal
                .as_ref()
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "workflow breaker mutations require a principal".into(),
                })
        };
        match request.operation.as_str() {
            "get" => {
                breaker
                    .get(
                        &request.workflow_id,
                        &request.version,
                        request.key.as_deref(),
                    )
                    .await
            }
            "enable" => {
                breaker
                    .enable(
                        &request.workflow_id,
                        &request.version,
                        request.key.as_deref(),
                        principal()?,
                    )
                    .await
            }
            "partially_enable" => {
                breaker
                    .partially_enable(
                        &request.workflow_id,
                        &request.version,
                        request.key.as_deref(),
                        principal()?,
                    )
                    .await
            }
            "disable" => {
                breaker
                    .disable(
                        &request.workflow_id,
                        &request.version,
                        request.key.as_deref(),
                        request.until_ms,
                        principal()?,
                    )
                    .await
            }
            "reset_failures" => {
                breaker
                    .reset_failures(
                        &request.workflow_id,
                        &request.version,
                        request.key.as_deref(),
                        principal()?,
                    )
                    .await
            }
            "reset_successes" => {
                breaker
                    .reset_successes(
                        &request.workflow_id,
                        &request.version,
                        request.key.as_deref(),
                        principal()?,
                    )
                    .await
            }
            _ => Err(CoreError::InvalidCommand {
                reason: "workflow breaker operation is invalid".into(),
            }),
        }
    });
    result
        .map_err(|error| {
            let envelope = FlektorError::from_core(&error, ErrorPhase::Dispatch);
            let message = serde_json::to_string(&envelope)
                .unwrap_or_else(|_| "workflow breaker operation failed".into());
            (STATUS_START_FAILED, message)
        })
        .and_then(|snapshot| {
            serde_json::to_value(snapshot).map_err(|_| {
                (
                    STATUS_STOP_FAILED,
                    "workflow breaker response encoding failed".into(),
                )
            })
        })
}

impl Drop for FlektorLoopbackHost {
    fn drop(&mut self) {
        let _ = stop_host(&self.inner, Duration::from_millis(self.close_timeout_ms));
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn flektor_loopback_host_abi_version() -> u32 {
    FLEKTOR_LOOPBACK_HOST_ABI_VERSION
}

/// Return the bridge identity as an owned UTF-8 JSON buffer.
///
/// The document carries bridge, ABI, contract, SDK/host version, source revision, target triple,
/// compiled profile and capabilities, and the options limit. Loaders verify its identity before
/// calling `flektor_loopback_host_start`.
///
/// # Safety
/// `out_info` must be a valid writable buffer pointer and `out_error` must be a valid writable
/// buffer pointer or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_info(
    out_info: *mut FlektorLoopbackBuffer,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        let document = to_vec(&bridge_info())
            .map_err(|error| (STATUS_STOP_FAILED, format!("encode bridge info: {error}")))?;
        write_buffer(out_info, &document)
    })
}

/// Run a managed loopback Host using the process protocol over inherited standard streams.
///
/// The launcher owns the process lifetime and calls this entry point once. The Host writes its
/// readiness frame to stdout and waits for a shutdown frame or EOF on stdin.
///
/// # Safety
/// `out_error` must be null or point to a valid writable buffer initialized by the caller. If an
/// error buffer is returned, the caller owns it and must release it with
/// `flektor_loopback_host_buffer_free`. Panics are contained and returned as status 4.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_process_host_run(
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        let runtime = RuntimeBuilder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| {
                (
                    STATUS_START_FAILED,
                    "managed process Host runtime could not be created".into(),
                )
            })?;
        runtime
            .block_on(run_process_host())
            .map_err(|_| (STATUS_START_FAILED, "managed process Host failed".into()))?;
        Ok(STATUS_OK)
    })
}

/// Start a host on `127.0.0.1:0`.
///
/// `options_ptr == NULL` is accepted only when `options_len == 0`. `out_host` and `out_error`
/// must be non-null. The JSON options are bounded to 64 KiB. The returned handle owns the host
/// thread and must be released with `flektor_loopback_host_free`.
///
/// # Safety
/// `options_ptr` must point to `options_len` readable bytes when non-null, `out_host` must be a
/// valid writable pointer, and `out_error` must be a valid writable buffer pointer or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_start(
    options_ptr: *const u8,
    options_len: usize,
    out_host: *mut *mut FlektorLoopbackHost,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        if out_host.is_null() || (options_ptr.is_null() && options_len != 0) {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "null pointer or invalid options buffer".into(),
            ));
        }
        // SAFETY: `out_host` was checked non-null and its writable validity is part of the ABI
        // caller's safety contract.
        unsafe {
            *out_host = ptr::null_mut();
        }
        if options_len > MAX_OPTIONS_BYTES {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "loopback options exceed 64 KiB".into(),
            ));
        }
        let options = if options_len == 0 {
            LoopbackOptions::default()
        } else {
            // SAFETY: the caller guarantees `options_ptr` addresses `options_len` readable bytes;
            // null and oversized inputs were rejected above.
            let bytes = unsafe { slice::from_raw_parts(options_ptr, options_len) };
            from_slice(bytes).map_err(|error| {
                (
                    STATUS_INVALID_ARGUMENT,
                    format!("invalid loopback options JSON: {error}"),
                )
            })?
        };
        options.validate()?;
        let ready = start_thread(options)?;
        let host = Box::new(FlektorLoopbackHost {
            inner: Mutex::new(Some(LoopbackHost {
                endpoint: ready.endpoint,
                token: ready.token,
                admin_endpoint: ready.admin_endpoint,
                admin_token: ready.admin_token,
                control: Some(ready.control),
                runtime_handle: Some(ready.runtime_handle),
                stop: Some(ready.stop),
                thread: Some(ready.thread),
            })),
            close_timeout_ms: ready.close_timeout_ms,
        });
        // SAFETY: `out_host` is non-null and writable by its ABI contract, and this transfers the
        // newly allocated handle to the caller for one matching free.
        unsafe {
            *out_host = Box::into_raw(host);
        }
        Ok(STATUS_OK)
    })
}

/// Dispatch a scoped workflow circuit-breaker operation through the in-process Host.
///
/// The request and response are UTF-8 JSON. The Host handle owns the runtime control object and
/// remains locked for the call, so shutdown cannot stop the runtime during an operation. Response
/// and error buffers are owned by the caller and must be released with
/// `flektor_loopback_host_buffer_free`.
///
/// # Safety
/// `host` must be a live handle returned by `flektor_loopback_host_start`; `request_ptr` must
/// address `request_len` readable bytes when non-null; `out_response` must be a valid writable
/// buffer pointer; `out_error` must be a valid writable buffer pointer or null. The handle remains
/// live until the call returns, and the request is copied before return.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_workflow_circuit_breaker(
    host: *const FlektorLoopbackHost,
    request_ptr: *const u8,
    request_len: usize,
    out_response: *mut FlektorLoopbackBuffer,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        if host.is_null() || (request_ptr.is_null() && request_len != 0) {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "null host handle or invalid workflow breaker request".into(),
            ));
        }
        if request_len > MAX_OPTIONS_BYTES {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "workflow breaker request exceeds 64 KiB".into(),
            ));
        }
        let bytes = if request_len == 0 {
            &[][..]
        } else {
            // SAFETY: the caller guarantees readable request bytes; null and oversized requests
            // were rejected above, and an empty request never dereferences the pointer.
            unsafe { slice::from_raw_parts(request_ptr, request_len) }
        };
        let request = from_slice::<WorkflowCircuitBreakerRequest>(bytes).map_err(|_| {
            (
                STATUS_INVALID_ARGUMENT,
                "workflow breaker request JSON is invalid".into(),
            )
        })?;
        // SAFETY: the ABI requires a live handle; null was rejected and the caller keeps it alive
        // until return.
        let host = unsafe { &*host };
        let inner = host.inner.lock().map_err(|_| {
            (
                STATUS_STOP_FAILED,
                "loopback host lifecycle lock is poisoned".into(),
            )
        })?;
        let running = inner.as_ref().ok_or((
            STATUS_INVALID_ARGUMENT,
            "host handle is null or stopped".into(),
        ))?;
        let control = running.control.as_deref().ok_or((
            STATUS_STOP_FAILED,
            "workflow breaker control is unavailable".into(),
        ))?;
        let runtime_handle = running.runtime_handle.as_ref().ok_or((
            STATUS_STOP_FAILED,
            "workflow breaker runtime is unavailable".into(),
        ))?;
        let response = dispatch_workflow_circuit_breaker(control, runtime_handle, request)?;
        let response = to_vec(&response).map_err(|_| {
            (
                STATUS_STOP_FAILED,
                "workflow breaker response encoding failed".into(),
            )
        })?;
        write_buffer(out_response, &response)
    })
}

/// Cancel an in-progress startup identified by `startup_id` in its options JSON.
///
/// Cancellation is idempotent: unknown or already completed IDs are accepted. The call only
/// signals the startup operation; the matching `start` call joins its worker before returning.
///
/// # Safety
/// `startup_id_ptr` must point to `startup_id_len` readable UTF-8 bytes when non-null, and
/// `out_error` must be a valid writable buffer pointer or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_cancel_start(
    startup_id_ptr: *const u8,
    startup_id_len: usize,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        if startup_id_ptr.is_null() || startup_id_len == 0 || startup_id_len > 128 {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "startupId must contain 1 to 128 bytes".into(),
            ));
        }
        // SAFETY: the caller guarantees the non-null pointer addresses the requested readable
        // bytes; the length is bounded to 1..=128 above.
        let bytes = unsafe { slice::from_raw_parts(startup_id_ptr, startup_id_len) };
        let id = str::from_utf8(bytes)
            .map_err(|_| (STATUS_INVALID_ARGUMENT, "startupId must be UTF-8".into()))?;
        cancel_startup(id)?;
        Ok(STATUS_OK)
    })
}

/// Return the loopback Connect endpoint as an owned UTF-8 buffer.
///
/// # Safety
/// `host` must be null or a live handle returned by `flektor_loopback_host_start`, `out_endpoint`
/// must be a valid writable buffer pointer, and `out_error` must be a valid writable buffer
/// pointer or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_endpoint(
    host: *const FlektorLoopbackHost,
    out_endpoint: *mut FlektorLoopbackBuffer,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        // SAFETY: the ABI requires `host` to be null or a live handle; `as_ref` handles null and
        // the caller keeps any non-null handle alive for this call.
        let host = unsafe { host.as_ref() }.ok_or((
            STATUS_INVALID_ARGUMENT,
            "host handle is null or stopped".into(),
        ))?;
        let inner = host.inner.lock().map_err(|_| {
            (
                STATUS_STOP_FAILED,
                "loopback host lifecycle lock is poisoned".into(),
            )
        })?;
        let host = inner.as_ref().ok_or((
            STATUS_INVALID_ARGUMENT,
            "host handle is null or stopped".into(),
        ))?;
        write_buffer(out_endpoint, host.endpoint.as_bytes())
    })
}

/// Return the bearer token as an owned UTF-8 buffer.
///
/// # Safety
/// `host` must be null or a live handle returned by `flektor_loopback_host_start`, `out_token`
/// must be a valid writable buffer pointer, and `out_error` must be a valid writable buffer
/// pointer or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_token(
    host: *const FlektorLoopbackHost,
    out_token: *mut FlektorLoopbackBuffer,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        // SAFETY: the ABI requires `host` to be null or a live handle; `as_ref` handles null and
        // the caller keeps any non-null handle alive for this call.
        let host = unsafe { host.as_ref() }.ok_or((
            STATUS_INVALID_ARGUMENT,
            "host handle is null or stopped".into(),
        ))?;
        let inner = host.inner.lock().map_err(|_| {
            (
                STATUS_STOP_FAILED,
                "loopback host lifecycle lock is poisoned".into(),
            )
        })?;
        let host = inner.as_ref().ok_or((
            STATUS_INVALID_ARGUMENT,
            "host handle is null or stopped".into(),
        ))?;
        write_buffer(out_token, host.token.as_bytes())
    })
}

/// Return the opt-in administration endpoint as an owned UTF-8 buffer.
///
/// # Safety
/// `host` must be a live handle returned by `flektor_loopback_host_start`, `out_endpoint` must be
/// a valid writable buffer pointer, and `out_error` must be a valid writable buffer pointer or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_admin_endpoint(
    host: *const FlektorLoopbackHost,
    out_endpoint: *mut FlektorLoopbackBuffer,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        // SAFETY: the ABI requires a live handle; `as_ref` handles null and the caller keeps the
        // non-null handle alive for this call.
        let host = unsafe { host.as_ref() }.ok_or((
            STATUS_INVALID_ARGUMENT,
            "host handle is null or stopped".into(),
        ))?;
        let inner = host.inner.lock().map_err(|_| {
            (
                STATUS_STOP_FAILED,
                "loopback host lifecycle lock is poisoned".into(),
            )
        })?;
        let endpoint = inner
            .as_ref()
            .and_then(|host| host.admin_endpoint.as_deref())
            .ok_or((
                STATUS_INVALID_ARGUMENT,
                "admin service is not enabled".into(),
            ))?;
        write_buffer(out_endpoint, endpoint.as_bytes())
    })
}

/// Return the opt-in administration bearer as an owned UTF-8 buffer.
///
/// # Safety
/// `host` must be a live handle returned by `flektor_loopback_host_start`, `out_token` must be a
/// valid writable buffer pointer, and `out_error` must be a valid writable buffer pointer or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_admin_token(
    host: *const FlektorLoopbackHost,
    out_token: *mut FlektorLoopbackBuffer,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        // SAFETY: the ABI requires a live handle; `as_ref` handles null and the caller keeps the
        // non-null handle alive for this call.
        let host = unsafe { host.as_ref() }.ok_or((
            STATUS_INVALID_ARGUMENT,
            "host handle is null or stopped".into(),
        ))?;
        let inner = host.inner.lock().map_err(|_| {
            (
                STATUS_STOP_FAILED,
                "loopback host lifecycle lock is poisoned".into(),
            )
        })?;
        let token = inner
            .as_ref()
            .and_then(|host| host.admin_token.as_deref())
            .ok_or((
                STATUS_INVALID_ARGUMENT,
                "admin service is not enabled".into(),
            ))?;
        write_buffer(out_token, token.as_bytes())
    })
}

/// Stop a loopback host, waiting at most `deadline_ms` for it to finish.
///
/// `deadline_ms == 0` selects the host's configured `closeTimeoutMs` (30 s by default); values above 300 s are rejected. Repeated calls
/// are idempotent. When the deadline elapses the handle is already marked stopped, shutdown keeps
/// running in the background, and the call returns the timeout status instead of blocking the
/// caller's thread indefinitely.
///
/// # Safety
/// `host` must be null or a valid handle returned by `flektor_loopback_host_start`;
/// `out_error` must be a valid writable buffer pointer or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_stop(
    host: *mut FlektorLoopbackHost,
    deadline_ms: u64,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        // SAFETY: the ABI requires `host` to be null or a live handle; `as_ref` handles null and
        // the caller keeps any non-null handle alive for this call.
        let host = unsafe { host.as_ref() }
            .ok_or((STATUS_INVALID_ARGUMENT, "host handle is null".into()))?;
        if deadline_ms > MAX_STOP_DEADLINE_MS {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "stop deadline exceeds 300000 ms".into(),
            ));
        }
        let deadline = if deadline_ms == 0 {
            host.close_timeout_ms
        } else {
            deadline_ms
        };
        stop_host(&host.inner, Duration::from_millis(deadline))
    })
}

/// Stop and free an opaque handle. Passing NULL is a no-op.
///
/// # Safety
/// `host` must be null or the unique handle returned by `flektor_loopback_host_start` and must
/// not be used again after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_free(host: *mut FlektorLoopbackHost) {
    if host.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: the caller's contract gives this function unique ownership of a live handle;
        // the null case returned above and Box drops it exactly once.
        let host = unsafe { Box::from_raw(host) };
        let _ = stop_host(&host.inner, Duration::from_millis(host.close_timeout_ms));
    }));
}

/// Free a buffer returned by this ABI. Passing NULL is a no-op.
///
/// # Safety
/// `buffer` must be null or point to a buffer previously initialized by this ABI that has not
/// already been freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_host_buffer_free(buffer: *mut FlektorLoopbackBuffer) {
    if buffer.is_null() {
        return;
    }
    // SAFETY: the caller guarantees a valid writable buffer object; null was rejected above.
    let buffer = unsafe { &mut *buffer };
    if !buffer.data.is_null() {
        // SAFETY: ABI-created buffers use an allocation whose capacity equals `len`; the pointer,
        // length, and allocation are transferred together by `write_buffer` and freed once here.
        unsafe {
            drop(Vec::from_raw_parts(buffer.data, buffer.len, buffer.len));
        }
    }
    *buffer = FlektorLoopbackBuffer::default();
}

/// Create an engine-backed workflow test session from a bounded JSON options document.
///
/// The session owns a Tokio runtime and all volatile engine ports for its lifetime. Options may
/// provide scripted operator replies, in-memory secrets, and a deterministic random seed. The
/// returned handle is caller-owned and must be released exactly once with
/// `flektor_loopback_test_session_free`. Returned error buffers belong to the caller and must be
/// released with `flektor_loopback_host_buffer_free`. Panics are contained and reported through
/// the status code and error buffer.
///
/// # Safety
/// `options_ptr` must point to `options_len` readable bytes when non-null, `out_session` must be
/// a valid writable pointer, and `out_error` must be a valid writable buffer pointer or null. The
/// caller must keep the options buffer alive for this call only; the session copies its contents.
#[cfg(feature = "test-session")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_test_session_create(
    options_ptr: *const u8,
    options_len: usize,
    out_session: *mut *mut FlektorTestSession,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        if out_session.is_null() || (options_ptr.is_null() && options_len != 0) {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "null pointer or invalid test session options buffer".into(),
            ));
        }
        // SAFETY: `out_session` is non-null and its writable validity is guaranteed by the ABI
        // caller contract.
        unsafe { *out_session = ptr::null_mut() };
        if options_len > MAX_OPTIONS_BYTES {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "test session options exceed 64 KiB".into(),
            ));
        }
        let options = if options_len == 0 {
            TestSessionOptions::default()
        } else {
            // SAFETY: the caller guarantees readable bytes, and null/oversized inputs were
            // rejected above.
            let bytes = unsafe { slice::from_raw_parts(options_ptr, options_len) };
            from_slice::<TestSessionOptions>(bytes).map_err(|_| {
                (
                    STATUS_INVALID_ARGUMENT,
                    "test session options JSON is invalid".into(),
                )
            })?
        };
        let code_bridge = TestSessionCodeBridge::new();
        let mut builder = TestSession::builder()
            .seed(options.seed.unwrap_or_default())
            .worker_activation_port(Arc::new(TestSessionCodePort {
                bridge: Arc::clone(&code_bridge),
            }));
        for (name, value) in options.secrets {
            builder = builder.secret(name, value);
        }
        for (kind, replies) in options.handlers {
            let replies = replies.into_iter().map(|reply| match reply {
                TestHandlerReply::Output { value } => Handler::output(value),
                TestHandlerReply::Failure { code } => Handler::fail(code),
            });
            builder = builder.handler(kind, Handler::sequence(replies));
        }
        let runtime = RuntimeBuilder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|_| {
                (
                    STATUS_START_FAILED,
                    "test session runtime failed to start".into(),
                )
            })?;
        let session = runtime.block_on(builder.build()).map_err(|_| {
            (
                STATUS_START_FAILED,
                "test session failed to initialize".into(),
            )
        })?;
        let handle = Box::new(FlektorTestSession {
            inner: Arc::new(Mutex::new(TestSessionState {
                runtime,
                session,
                registrations: BTreeMap::new(),
                executions: BTreeMap::new(),
                next_registration: 0,
            })),
            code_bridge,
            dispatches: Mutex::new(BTreeMap::new()),
            next_dispatch: AtomicU64::new(1),
        });
        // SAFETY: `out_session` is non-null and writable by contract; this transfers the new
        // unique handle to the caller for one matching free.
        unsafe { *out_session = Box::into_raw(handle) };
        Ok(STATUS_OK)
    })
}

/// Dispatch one bounded JSON operation to a live workflow test session.
///
/// The request and response are UTF-8 JSON. Test-session errors are returned as an `ok: false`
/// response with their stable Flektor error code; ABI argument and panic errors use the status
/// and error buffer. The caller owns returned response and error buffers and must release them
/// with `flektor_loopback_host_buffer_free`.
///
/// # Safety
/// `session` must be a live handle returned by `flektor_loopback_test_session_create`;
/// `request_ptr` must point to `request_len` readable bytes when non-null; `out_response` must be a
/// valid non-null writable buffer pointer; and `out_error` must be a valid writable buffer pointer
/// or null. The session must remain live until the call returns. Request bytes are copied before
/// the call returns.
#[cfg(feature = "test-session")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_test_session_dispatch(
    session: *const FlektorTestSession,
    request_ptr: *const u8,
    request_len: usize,
    out_response: *mut FlektorLoopbackBuffer,
    out_error: *mut FlektorLoopbackBuffer,
) -> i32 {
    ffi_guard(out_error, || {
        if session.is_null() || (request_ptr.is_null() && request_len != 0) {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "null test session handle or invalid request buffer".into(),
            ));
        }
        if request_len > 2 * 1024 * 1024 {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "test session request exceeds 2 MiB".into(),
            ));
        }
        let bytes = if request_len == 0 {
            &[][..]
        } else {
            // SAFETY: the caller guarantees readable request bytes; null and oversized requests
            // were rejected above.
            unsafe { slice::from_raw_parts(request_ptr, request_len) }
        };
        let request = from_slice::<Value>(bytes).map_err(|_| {
            (
                STATUS_INVALID_ARGUMENT,
                "test session request JSON is invalid".into(),
            )
        })?;
        // SAFETY: the caller supplies a live session handle and null was rejected above.
        let handle = unsafe { &*session };
        let method = request
            .get("method")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                (
                    STATUS_INVALID_ARGUMENT,
                    "test session method is invalid".into(),
                )
            })?;
        let response = match method {
            "dispatchAsyncStart" => start_test_session_dispatch(handle, &request),
            "dispatchAsyncPoll" => poll_test_session_dispatch(handle, &request),
            "takeCodeActivation" => handle.code_bridge.take(),
            "completeCodeActivation" => handle.code_bridge.complete(&request),
            _ => {
                let mut inner = handle
                    .inner
                    .lock()
                    .map_err(|_| (STATUS_STOP_FAILED, "test session lock is poisoned".into()))?;
                let TestSessionState {
                    runtime,
                    session,
                    registrations,
                    executions,
                    next_registration,
                } = &mut *inner;
                runtime.block_on(dispatch_test_session(
                    session,
                    registrations,
                    executions,
                    next_registration,
                    &handle.code_bridge,
                    request,
                ))
            }
        };
        let encoded = match response {
            Ok(value) => serde_json::json!({"ok": true, "value": value}),
            Err(error) => serde_json::json!({
                "ok": false,
                "error": {"code": error.code(), "message": error.to_string()},
            }),
        };
        let bytes = to_vec(&encoded).map_err(|_| {
            (
                STATUS_STOP_FAILED,
                "test session response encoding failed".into(),
            )
        })?;
        // SAFETY: the caller guarantees a valid writable response object; null was rejected as an
        // ABI argument error above through `write_buffer`.
        write_buffer(out_response, &bytes)
    })
}

/// Free the unique caller-owned test-session handle. Passing null is a no-op. This closes the
/// session and releases its Tokio runtime and volatile engine ports.
///
/// # Safety
/// `session` must be null or the unique handle returned by
/// `flektor_loopback_test_session_create` and must not be used again after this call.
#[cfg(feature = "test-session")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flektor_loopback_test_session_free(session: *mut FlektorTestSession) {
    if session.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: the caller transfers unique ownership of a live session; the null case returned
        // above and Box drops the allocation exactly once.
        let handle = unsafe { Box::from_raw(session) };
        if let Ok(inner) = handle.inner.lock() {
            inner.session.close();
        }
    }));
}

#[cfg(feature = "test-session")]
fn start_test_session_dispatch(
    handle: &FlektorTestSession,
    request: &Value,
) -> Result<Value, TestkitError> {
    let operation = request
        .get("request")
        .cloned()
        .ok_or_else(test_session_case_error)?;
    let sequence = handle.next_dispatch.fetch_add(1, Ordering::Relaxed).max(1);
    let dispatch_id = format!("dispatch-{sequence}");
    let inner = Arc::clone(&handle.inner);
    let code_bridge = Arc::clone(&handle.code_bridge);
    let (completion, receiver) = oneshot::channel();
    handle
        .dispatches
        .lock()
        .map_err(|_| TestkitError::Runtime(String::new()))?
        .insert(dispatch_id.clone(), receiver);
    let thread_dispatch_id = dispatch_id.clone();
    if thread::Builder::new()
        .name(format!("flektor-test-session-{sequence}"))
        .spawn(move || {
            let result = match inner.lock() {
                Ok(mut inner) => {
                    let TestSessionState {
                        runtime,
                        session,
                        registrations,
                        executions,
                        next_registration,
                    } = &mut *inner;
                    runtime.block_on(dispatch_test_session(
                        session,
                        registrations,
                        executions,
                        next_registration,
                        &code_bridge,
                        operation,
                    ))
                }
                Err(_) => Err(TestkitError::Runtime(String::new())),
            };
            let _ = completion.send(result);
        })
        .is_err()
    {
        handle
            .dispatches
            .lock()
            .map_err(|_| TestkitError::Runtime(String::new()))?
            .remove(&thread_dispatch_id);
        return Err(TestkitError::Runtime(String::new()));
    }
    Ok(serde_json::json!({"dispatchId": dispatch_id}))
}

#[cfg(feature = "test-session")]
fn poll_test_session_dispatch(
    handle: &FlektorTestSession,
    request: &Value,
) -> Result<Value, TestkitError> {
    let dispatch_id = required_string(
        request.as_object().ok_or_else(test_session_case_error)?,
        "dispatchId",
    )?;
    let mut dispatches = handle
        .dispatches
        .lock()
        .map_err(|_| TestkitError::Runtime(String::new()))?;
    let receiver = dispatches
        .get_mut(dispatch_id)
        .ok_or_else(test_session_case_error)?;
    let result = match receiver.try_recv() {
        Ok(result) => Some(result),
        Err(oneshot::error::TryRecvError::Empty) => None,
        Err(oneshot::error::TryRecvError::Closed) => {
            Some(Err(TestkitError::Runtime(String::new())))
        }
    };
    let Some(result) = result else {
        return Ok(serde_json::json!({"pending": true}));
    };
    dispatches.remove(dispatch_id);
    let response = match result {
        Ok(value) => serde_json::json!({"ok": true, "value": value}),
        Err(error) => serde_json::json!({
            "ok": false,
            "error": {"code": error.code(), "message": error.to_string()},
        }),
    };
    Ok(serde_json::json!({
        "pending": false,
        "response": response,
    }))
}

#[cfg(feature = "test-session")]
async fn dispatch_test_session(
    session: &TestSession,
    registrations: &mut BTreeMap<String, TestWorkflowRegistration>,
    executions: &mut BTreeMap<String, TestExecution>,
    next_registration: &mut u64,
    code_bridge: &TestSessionCodeBridge,
    request: Value,
) -> Result<Value, TestkitError> {
    let object = request.as_object().ok_or_else(test_session_case_error)?;
    let method = object
        .get("method")
        .and_then(Value::as_str)
        .ok_or_else(test_session_case_error)?;
    match method {
        "register" => {
            let source = object.get("workflow").ok_or_else(test_session_case_error)?;
            let workflow_json =
                serde_json::to_string(source).map_err(|_| test_session_case_error())?;
            let workflow = Workflow::from_json(&workflow_json)
                .map_err(|_| TestkitError::InvalidDocument(String::new()))?;
            let registration = session.register(workflow).await?;
            *next_registration = next_registration.saturating_add(1);
            let registration_id = format!("registration-{next_registration}");
            let response = serde_json::json!({
                "registrationId": registration_id,
                "workflowId": registration.workflow_id,
                "workflowVersion": registration.workflow_version,
            });
            registrations.insert(registration_id, registration);
            Ok(response)
        }
        #[cfg(feature = "graph-code")]
        "registerCode" => {
            let workflow_id = required_string(object, "workflowId")?;
            let workflow_version = required_string(object, "workflowVersion")?;
            let manifest = object
                .get("manifest")
                .cloned()
                .ok_or_else(test_session_case_error)?;
            let registration = session
                .register_code_manifest(workflow_id, workflow_version, manifest)
                .await?;
            *next_registration = next_registration.saturating_add(1);
            let registration_id = format!("registration-{next_registration}");
            let response = serde_json::json!({
                "registrationId": registration_id,
                "workflowId": registration.workflow_id,
                "workflowVersion": registration.workflow_version,
                "digest": registration.digest(),
                "kind": "code",
            });
            registrations.insert(registration_id, registration);
            Ok(response)
        }
        "start" => {
            let registration_id = required_string(object, "registrationId")?;
            let registration = registrations
                .get(registration_id)
                .ok_or_else(test_session_case_error)?;
            let input = object
                .get("input")
                .and_then(Value::as_object)
                .cloned()
                .ok_or_else(test_session_case_error)?;
            let execution = session.start(registration, input).await?;
            let execution_id = execution.execution().execution_id.clone();
            let response = serde_json::json!({
                "execution": execution.execution(),
            });
            executions.insert(execution_id.to_string(), execution);
            Ok(response)
        }
        "runUntilIdle" => {
            session.run_until_idle().await?;
            code_bridge.finish_drive();
            Ok(Value::Null)
        }
        "deliverTwice" => {
            let execution = required_execution(object, executions)?;
            let node_id = required_string(object, "nodeId")?;
            let deliveries = session.deliver_twice(execution, node_id).await?;
            code_bridge.finish_drive();
            serde_json::to_value(deliveries).map_err(|_| TestkitError::Runtime(String::new()))
        }
        "dropResultOnce" => {
            let execution = required_execution(object, executions)?;
            let node_id = required_string(object, "nodeId")?;
            session.drop_result_once(execution, node_id).await?;
            code_bridge.finish_drive();
            Ok(Value::Null)
        }
        "publishEvent" | "signal" => {
            let execution = required_execution(object, executions)?;
            let name = required_string(object, "name")?;
            let correlation_id = required_string(object, "correlationId")?;
            let payload = object
                .get("payload")
                .and_then(Value::as_object)
                .cloned()
                .ok_or_else(test_session_case_error)?;
            if method == "signal" {
                session
                    .signal(execution, name, correlation_id, payload)
                    .await?;
            } else {
                session
                    .publish_event(execution, name, correlation_id, payload)
                    .await?;
            }
            code_bridge.finish_drive();
            Ok(Value::Null)
        }
        "completeHumanTask" => {
            let execution = required_execution(object, executions)?;
            let task_id = required_string(object, "taskId")?;
            let completion: HumanTaskCompletion = object
                .get("completion")
                .cloned()
                .ok_or_else(test_session_case_error)
                .and_then(|value| {
                    serde_json::from_value(value).map_err(|_| test_session_case_error())
                })?;
            session
                .complete_human_task(execution, task_id, completion)
                .await?;
            code_bridge.finish_drive();
            Ok(Value::Null)
        }
        "clock" => Ok(serde_json::json!({
            "now": session.clock().now().to_rfc3339(),
            "pendingTimers": session.clock().pending_timers(),
        })),
        "advanceClock" => {
            let milliseconds = object
                .get("milliseconds")
                .and_then(Value::as_u64)
                .ok_or_else(test_session_case_error)?;
            session
                .clock()
                .advance(Duration::from_millis(milliseconds))
                .await?;
            code_bridge.finish_drive();
            Ok(serde_json::json!({
                "now": session.clock().now().to_rfc3339(),
                "pendingTimers": session.clock().pending_timers(),
            }))
        }
        "advanceToNextTimer" => {
            session.clock().advance_to_next_timer().await?;
            code_bridge.finish_drive();
            Ok(serde_json::json!({
                "now": session.clock().now().to_rfc3339(),
                "pendingTimers": session.clock().pending_timers(),
            }))
        }
        "result" => {
            let execution = required_execution(object, executions)?;
            let result = execution.result().await?;
            let trace = serde_json::to_value(result.trace)
                .map_err(|_| TestkitError::Runtime(String::new()))?;
            let mut response = serde_json::json!({
                "executionId": result.execution.execution_id,
                "runId": result.execution.run_id,
                "workflowId": result.workflow_id,
                "workflowVersion": result.workflow_version,
                "status": result.status.as_str(),
                "requestId": result.request_id,
                "idempotencyKey": result.idempotency_key,
                "revision": result.revision.to_string(),
                "trace": trace,
            });
            if let Some(output) = result.output
                && let Some(response) = response.as_object_mut()
            {
                response.insert("output".into(), output);
            }
            Ok(response)
        }
        "close" => {
            session.close();
            Ok(Value::Null)
        }
        _ => Err(test_session_case_error()),
    }
}

#[cfg(feature = "test-session")]
fn required_string<'a>(
    object: &'a serde_json::Map<String, Value>,
    name: &str,
) -> Result<&'a str, TestkitError> {
    object
        .get(name)
        .and_then(Value::as_str)
        .ok_or_else(test_session_case_error)
}

#[cfg(feature = "test-session")]
fn required_execution<'a>(
    object: &serde_json::Map<String, Value>,
    executions: &'a BTreeMap<String, TestExecution>,
) -> Result<&'a TestExecution, TestkitError> {
    let execution_id = object
        .get("executionId")
        .and_then(Value::as_str)
        .ok_or_else(test_session_case_error)?;
    executions
        .get(execution_id)
        .ok_or_else(test_session_case_error)
}

#[cfg(feature = "test-session")]
fn test_session_case_error() -> TestkitError {
    TestkitError::CaseError(String::new())
}

fn ffi_guard<F>(out_error: *mut FlektorLoopbackBuffer, operation: F) -> i32
where
    F: FnOnce() -> Result<i32, (i32, String)>,
{
    // Keep unwind containment at the ABI edge. C callers receive a status and owned error buffer,
    // never a Rust panic crossing the foreign stack frame.
    let result = catch_unwind(AssertUnwindSafe(operation));
    match result {
        Ok(Ok(status)) => status,
        Ok(Err((status, message))) => {
            set_error(out_error, &message);
            status
        }
        Err(_) => {
            set_error(out_error, "loopback host operation panicked");
            STATUS_PANIC
        }
    }
}

fn set_error(out_error: *mut FlektorLoopbackBuffer, message: &str) {
    if out_error.is_null() {
        return;
    }
    let _ = write_buffer(out_error, message.as_bytes());
}

pub(super) fn write_buffer(
    out_buffer: *mut FlektorLoopbackBuffer,
    bytes: &[u8],
) -> Result<i32, (i32, String)> {
    if out_buffer.is_null() {
        return Err((
            STATUS_INVALID_ARGUMENT,
            "output buffer pointer is null".into(),
        ));
    }
    let buffer = FlektorLoopbackBuffer {
        data: Box::into_raw(bytes.to_vec().into_boxed_slice()).cast(),
        len: bytes.len(),
    };
    // SAFETY: callers provide a valid writable output buffer under the exported function's ABI
    // contract; the explicit null check rejects absent outputs before the write.
    unsafe {
        *out_buffer = buffer;
    }
    Ok(STATUS_OK)
}

pub(super) fn stop_host(
    lifecycle: &Mutex<Option<LoopbackHost>>,
    deadline: Duration,
) -> Result<i32, (i32, String)> {
    let mut guard = lifecycle.lock().map_err(|_| {
        (
            STATUS_STOP_FAILED,
            "loopback host lifecycle lock is poisoned".into(),
        )
    })?;
    let Some(mut inner) = guard.take() else {
        return Ok(STATUS_OK);
    };
    drop(guard);
    if let Some(stop) = inner.stop.take() {
        // A completed startup thread has already released its receiver. Treat that as an
        // idempotent stop; the join below still reports an actual panic.
        let _ = stop.send(());
    }
    let Some(thread) = inner.thread.take() else {
        return Ok(STATUS_OK);
    };
    let limit = Instant::now() + deadline;
    let mut pause = Duration::from_micros(50);
    while !thread.is_finished() {
        if Instant::now() >= limit {
            return Err((
                STATUS_TIMEOUT,
                format!(
                    "loopback host did not stop within {} ms; shutdown continues in the background",
                    deadline.as_millis()
                ),
            ));
        }
        thread::sleep(pause);
        pause = (pause * 2).min(Duration::from_millis(5));
    }
    if thread.join().is_err() {
        return Err((STATUS_STOP_FAILED, "loopback host thread panicked".into()));
    }
    Ok(STATUS_OK)
}

#[cfg(test)]
mod tests {
    use super::super::{bridge_capabilities, bridge_profile};
    use super::{
        BridgeInfo, BridgeSession, FlektorLoopbackBuffer, FlektorLoopbackHost, LoopbackHost,
        OwnedBuffer, ffi_guard, flektor_loopback_host_buffer_free,
        flektor_loopback_host_cancel_start, flektor_loopback_host_endpoint,
        flektor_loopback_host_free, flektor_loopback_host_info, flektor_loopback_host_start,
        flektor_loopback_host_stop, flektor_loopback_host_token, stop_host, write_buffer,
    };
    #[cfg(feature = "test-session")]
    use super::{
        FlektorTestSession, flektor_loopback_test_session_create,
        flektor_loopback_test_session_dispatch, flektor_loopback_test_session_free,
    };
    use crate::STATUS_START_FAILED;
    use crate::tests::lock_host_start_test;
    use crate::{
        DEFAULT_STOP_DEADLINE_MS, FLEKTOR_LOOPBACK_HOST_ABI_MINOR,
        FLEKTOR_LOOPBACK_HOST_ABI_VERSION, MAX_OPTIONS_BYTES, MAX_STOP_DEADLINE_MS,
        STATUS_INVALID_ARGUMENT, STATUS_OK, STATUS_PANIC, STATUS_STOP_FAILED, STATUS_TIMEOUT,
    };
    use serde_json::{Value, from_slice, json, to_vec};
    use std::{
        io::{ErrorKind, Read},
        net::TcpListener,
        ptr, slice,
        sync::{Mutex, mpsc},
        thread,
        time::{Duration, Instant},
    };
    use tokio::sync::oneshot;

    #[cfg(feature = "test-session")]
    #[test]
    #[cfg_attr(miri, ignore = "test sessions start a multi-thread Tokio runtime")]
    fn test_session_abi_registers_runs_and_returns_the_engine_trace() {
        // Arrange
        let fixture: Value = from_slice(include_bytes!(
            "../../../sdk/metadata/conformance/native-bridge-conformance.json"
        ))
        .expect("shared native bridge fixture");
        let workflow = fixture["workflow"]["document"].clone();
        let options = b"{}";
        let mut session = ptr::null_mut();
        let mut error = OwnedBuffer::default();

        // Act
        // SAFETY: `options` stays live for the call and the handle and error outputs are local,
        // writable storage owned by this test.
        let created = unsafe {
            flektor_loopback_test_session_create(
                options.as_ptr(),
                options.len(),
                &mut session,
                error.as_mut_ptr(),
            )
        };
        assert_eq!(created, STATUS_OK);
        let registered = call_test_session(
            session,
            &json!({"method": "register", "workflow": workflow}),
        );
        let registration_id = registered["value"]["registrationId"]
            .as_str()
            .expect("registration id");
        let started = call_test_session(
            session,
            &json!({"method": "start", "registrationId": registration_id, "input": {}}),
        );
        let execution_id = started["value"]["execution"]["executionId"]
            .as_str()
            .expect("execution id");
        let _ = call_test_session(session, &json!({"method": "runUntilIdle"}));
        let result = call_test_session(
            session,
            &json!({"method": "result", "executionId": execution_id}),
        );
        // SAFETY: this test owns the returned non-null session and releases it exactly once.
        unsafe { flektor_loopback_test_session_free(session) };
        session = ptr::null_mut();

        // Assert
        assert_eq!(result["ok"], true);
        assert_eq!(
            result["value"]["status"],
            fixture["workflow"]["expectedStatus"]
        );
        assert_eq!(
            result["value"]["output"],
            fixture["workflow"]["expectedOutput"]
        );
        assert_eq!(
            result["value"]["trace"]["workflowId"],
            fixture["workflow"]["document"]["workflow"]["id"]
        );
        assert!(session.is_null());
    }

    #[cfg(feature = "test-session")]
    fn call_test_session(session: *mut FlektorTestSession, request: &Value) -> Value {
        let request = to_vec(&request).expect("request json");
        let mut response = FlektorLoopbackBuffer::default();
        let mut error = FlektorLoopbackBuffer::default();
        // SAFETY: `session` is owned by this test, `request` remains readable for the call, and
        // both response objects are valid writable local buffers.
        let status = unsafe {
            flektor_loopback_test_session_dispatch(
                session,
                request.as_ptr(),
                request.len(),
                &mut response,
                &mut error,
            )
        };
        assert_eq!(status, STATUS_OK);
        // SAFETY: the dispatch call initialized `error` with an ABI-owned allocation.
        unsafe { flektor_loopback_host_buffer_free(&mut error) };
        // SAFETY: a successful dispatch initializes a non-null allocation with the reported
        // length; this test retains exclusive ownership until the matching free below.
        let bytes = unsafe { slice::from_raw_parts(response.data, response.len) }.to_vec();
        // SAFETY: `response` still uniquely owns the allocation returned by dispatch.
        unsafe { flektor_loopback_host_buffer_free(&mut response) };
        from_slice(&bytes).expect("response json")
    }

    #[test]
    #[cfg_attr(miri, ignore = "the test starts an OS thread")]
    fn stop_joins_an_already_finished_host_thread() {
        // Arrange
        let (stop, receiver) = oneshot::channel();
        drop(receiver);
        let thread = thread::spawn(|| {});
        let lifecycle = Mutex::new(Some(LoopbackHost {
            endpoint: String::new(),
            token: String::new(),
            admin_endpoint: None,
            admin_token: None,
            control: None,
            runtime_handle: None,
            stop: Some(stop),
            thread: Some(thread),
        }));

        // Act
        let result = stop_host(&lifecycle, Duration::from_secs(1));

        // Assert
        assert_eq!(result, Ok(STATUS_OK));
        assert!(lifecycle.lock().expect("lifecycle lock").is_none());
    }

    #[test]
    #[cfg_attr(miri, ignore = "the test starts an OS thread")]
    fn stop_returns_a_timeout_instead_of_blocking_on_a_stuck_host_thread() {
        // Arrange
        let (stop, _receiver) = oneshot::channel();
        let (release, blocked) = mpsc::channel::<()>();
        let thread = thread::spawn(move || {
            let _ = blocked.recv();
        });
        let lifecycle = Mutex::new(Some(LoopbackHost {
            endpoint: String::new(),
            token: String::new(),
            admin_endpoint: None,
            admin_token: None,
            control: None,
            runtime_handle: None,
            stop: Some(stop),
            thread: Some(thread),
        }));

        // Act
        let first = stop_host(&lifecycle, Duration::from_millis(20));
        let second = stop_host(&lifecycle, Duration::from_millis(20));
        let _ = release.send(());

        // Assert
        assert!(matches!(first, Err((STATUS_TIMEOUT, _))));
        assert_eq!(second, Ok(STATUS_OK));
        assert!(lifecycle.lock().expect("lifecycle lock").is_none());
    }

    #[test]
    fn guard_contains_a_panic_and_reports_an_owned_error_buffer() {
        // Arrange
        let mut error = FlektorLoopbackBuffer::default();

        // Act
        let status = ffi_guard(&mut error, || -> Result<i32, (i32, String)> {
            panic!("boundary panic")
        });

        // Assert
        assert_eq!(status, STATUS_PANIC);
        // SAFETY: ffi_guard initializes this owned error buffer and records its initialized length.
        let message = unsafe { slice::from_raw_parts(error.data, error.len) };
        assert_eq!(message, b"loopback host operation panicked");
        // SAFETY: this test uniquely owns the allocation returned by ffi_guard.
        unsafe {
            flektor_loopback_host_buffer_free(&mut error);
        }
        assert!(error.data.is_null());
    }

    #[test]
    fn guard_without_an_error_buffer_still_returns_the_status() {
        // Arrange
        let error_pointer = ptr::null_mut();

        // Act
        let status = ffi_guard(error_pointer, || -> Result<i32, (i32, String)> {
            Err((STATUS_INVALID_ARGUMENT, "ignored".into()))
        });

        // Assert
        assert_eq!(status, STATUS_INVALID_ARGUMENT);
    }

    #[test]
    fn write_buffer_rejects_a_null_destination() {
        // Arrange
        let destination = ptr::null_mut();

        // Act
        let result = write_buffer(destination, b"data");

        // Assert
        assert!(matches!(result, Err((STATUS_INVALID_ARGUMENT, _))));
    }

    #[test]
    fn info_reports_the_verifiable_bridge_identity() {
        // Arrange
        let mut info = FlektorLoopbackBuffer::default();
        let mut error = FlektorLoopbackBuffer::default();

        // Act
        // SAFETY: both output pointers refer to writable buffers owned by this test.
        let status = unsafe { flektor_loopback_host_info(&mut info, &mut error) };
        // SAFETY: a successful info call initializes an owned buffer with the reported length.
        let document: Value =
            from_slice(unsafe { slice::from_raw_parts(info.data, info.len) }).expect("info JSON");
        // SAFETY: the info call transferred this allocation to `info`, which this test frees once.
        unsafe {
            flektor_loopback_host_buffer_free(&mut info);
        }

        // Assert
        assert_eq!(status, STATUS_OK);
        assert_eq!(document["bridge"], "flektor.core-bridge");
        assert_eq!(document["abiVersion"], FLEKTOR_LOOPBACK_HOST_ABI_VERSION);
        assert_eq!(document["abiMinor"], FLEKTOR_LOOPBACK_HOST_ABI_MINOR);
        assert_eq!(document["maxOptionsBytes"], MAX_OPTIONS_BYTES);
        assert!(
            !document["targetTriple"]
                .as_str()
                .unwrap_or_default()
                .is_empty()
        );
        assert!(
            !document["contractVersion"]
                .as_str()
                .unwrap_or_default()
                .is_empty()
        );
    }

    #[test]
    fn info_requires_an_output_buffer() {
        // Arrange
        let mut error = FlektorLoopbackBuffer::default();

        // Act
        // SAFETY: null `out_info` is an explicitly rejected input; `error` is a valid writable
        // output owned by this test.
        let status = unsafe { flektor_loopback_host_info(ptr::null_mut(), &mut error) };

        // Assert
        assert_eq!(status, STATUS_INVALID_ARGUMENT);
        // SAFETY: the call above initialized `error` with an ABI-owned allocation.
        unsafe {
            flektor_loopback_host_buffer_free(&mut error);
        }
    }

    #[test]
    fn null_handles_are_rejected_without_dereferencing() {
        // Arrange
        let mut out = FlektorLoopbackBuffer::default();
        let mut endpoint_error = FlektorLoopbackBuffer::default();
        let mut stop_error = FlektorLoopbackBuffer::default();

        // Act
        // SAFETY: null handles are an explicit error input and both non-null output pointers are
        // valid local buffers.
        let endpoint =
            unsafe { flektor_loopback_host_endpoint(ptr::null(), &mut out, &mut endpoint_error) };
        // SAFETY: a null handle is rejected before dereferencing; `out` is a valid writable buffer.
        let token = unsafe { flektor_loopback_host_token(ptr::null(), &mut out, ptr::null_mut()) };
        // SAFETY: a null handle is rejected before dereferencing and `stop_error` is writable.
        let stop = unsafe { flektor_loopback_host_stop(ptr::null_mut(), 0, &mut stop_error) };
        // SAFETY: the free function explicitly treats a null handle as a no-op.
        unsafe { flektor_loopback_host_free(ptr::null_mut()) };

        // Assert
        assert_eq!(endpoint, STATUS_INVALID_ARGUMENT);
        assert_eq!(token, STATUS_INVALID_ARGUMENT);
        assert_eq!(stop, STATUS_INVALID_ARGUMENT);
        // SAFETY: the endpoint call initialized `endpoint_error` with an ABI-owned allocation.
        unsafe {
            flektor_loopback_host_buffer_free(&mut endpoint_error);
        }
        // SAFETY: the stop call initialized `stop_error` with an ABI-owned allocation.
        unsafe {
            flektor_loopback_host_buffer_free(&mut stop_error);
        }
    }

    #[test]
    fn stopped_handles_reject_reads_and_repeat_stop_and_free() {
        // Arrange
        let host = FlektorLoopbackHost {
            inner: Mutex::new(Some(LoopbackHost {
                endpoint: "http://127.0.0.1:1".into(),
                token: "token".into(),
                admin_endpoint: None,
                admin_token: None,
                control: None,
                runtime_handle: None,
                stop: None,
                thread: None,
            })),
            close_timeout_ms: DEFAULT_STOP_DEADLINE_MS,
        };
        let handle = Box::into_raw(Box::new(host));
        let mut out = FlektorLoopbackBuffer::default();
        let mut error = FlektorLoopbackBuffer::default();

        // Act
        // SAFETY: `handle` is a live Box allocation owned by this test through all calls below.
        let live = unsafe { flektor_loopback_host_endpoint(handle, &mut out, &mut error) };
        // SAFETY: the endpoint call initialized `out` with a buffer uniquely owned by this test.
        unsafe { flektor_loopback_host_buffer_free(&mut out) };
        // SAFETY: `handle` remains live and stop does not free it; `error` is writable local storage.
        let first_stop = unsafe { flektor_loopback_host_stop(handle, 5, &mut error) };
        // SAFETY: stop is idempotent and the same live handle remains owned by this test.
        let second_stop = unsafe { flektor_loopback_host_stop(handle, 5, &mut error) };
        // SAFETY: the handle remains allocated after stop and both outputs are writable.
        let after = unsafe { flektor_loopback_host_token(handle, &mut out, &mut error) };
        // SAFETY: this test created and uniquely owns the Box allocation for `handle`.
        unsafe { flektor_loopback_host_free(handle) };

        // Assert
        assert_eq!(live, STATUS_OK);
        assert_eq!(first_stop, STATUS_OK);
        assert_eq!(second_stop, STATUS_OK);
        assert_eq!(after, STATUS_INVALID_ARGUMENT);
        // SAFETY: `error` is the valid output object initialized by the endpoint call.
        unsafe {
            flektor_loopback_host_buffer_free(&mut error);
        }
    }

    #[test]
    fn stop_rejects_deadlines_above_the_maximum() {
        // Arrange
        let handle = Box::into_raw(Box::new(FlektorLoopbackHost {
            inner: Mutex::new(None),
            close_timeout_ms: DEFAULT_STOP_DEADLINE_MS,
        }));
        let mut error = FlektorLoopbackBuffer::default();

        // Act
        // SAFETY: `handle` is a live, uniquely owned Box; this invalid deadline is rejected before
        // host state is accessed.
        let status =
            unsafe { flektor_loopback_host_stop(handle, MAX_STOP_DEADLINE_MS + 1, &mut error) };
        // SAFETY: this test created and uniquely owns the Box allocation for `handle`.
        unsafe { flektor_loopback_host_free(handle) };

        // Assert
        assert_eq!(status, STATUS_INVALID_ARGUMENT);
        // SAFETY: the stop call initialized `error` with an ABI-owned allocation.
        unsafe {
            flektor_loopback_host_buffer_free(&mut error);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "the test starts and joins an OS thread")]
    fn stop_reports_a_panicked_host_thread() {
        // Arrange
        let (stop, receiver) = oneshot::channel();
        drop(receiver);
        let thread = thread::spawn(|| panic!("host thread failed"));
        let lifecycle = Mutex::new(Some(LoopbackHost {
            endpoint: String::new(),
            token: String::new(),
            admin_endpoint: None,
            admin_token: None,
            control: None,
            runtime_handle: None,
            stop: Some(stop),
            thread: Some(thread),
        }));

        // Act
        let result = stop_host(&lifecycle, Duration::from_secs(1));

        // Assert
        assert!(matches!(result, Err((STATUS_STOP_FAILED, _))));
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "a valid start launches a socket listener and host thread"
    )]
    fn start_accepts_null_options_only_with_zero_length() {
        // Arrange
        let mut accepted_handle = ptr::null_mut();
        let mut rejected_handle = ptr::null_mut();
        let mut accepted_error = OwnedBuffer::default();
        let mut rejected_error = OwnedBuffer::default();
        let mut null_output_error = OwnedBuffer::default();

        // Act
        // SAFETY: null options with zero length is allowed; both outputs are writable local storage.
        let accepted = unsafe {
            flektor_loopback_host_start(
                ptr::null(),
                0,
                &mut accepted_handle,
                accepted_error.as_mut_ptr(),
            )
        };
        // SAFETY: null options with a nonzero length is rejected before reading; outputs are valid.
        let rejected = unsafe {
            flektor_loopback_host_start(
                ptr::null(),
                3,
                &mut rejected_handle,
                rejected_error.as_mut_ptr(),
            )
        };
        // SAFETY: null `out_host` is rejected before writing; the null options pair is valid.
        let null_output = unsafe {
            flektor_loopback_host_start(
                ptr::null(),
                0,
                ptr::null_mut(),
                null_output_error.as_mut_ptr(),
            )
        };
        // SAFETY: the accepted call transferred a live handle to this test, which frees it once.
        unsafe { flektor_loopback_host_free(accepted_handle) };

        // Assert
        assert_eq!(accepted, STATUS_OK);
        assert!(!accepted_handle.is_null());
        assert_eq!(rejected, STATUS_INVALID_ARGUMENT);
        assert!(rejected_handle.is_null());
        assert!(rejected_error.into_string().is_ok());
        assert_eq!(null_output, STATUS_INVALID_ARGUMENT);
        assert!(null_output_error.into_string().is_ok());
    }

    #[test]
    fn cancel_start_rejects_null_empty_long_and_binary_identifiers() {
        // Arrange
        let empty: &[u8] = b"";
        let too_long = [b'a'; 129];
        let invalid_utf8 = [0xff, 0xfe];
        let unknown_startup_id = "never-started";
        let mut null_error = OwnedBuffer::default();
        let mut empty_error = OwnedBuffer::default();
        let mut long_error = OwnedBuffer::default();
        let mut binary_error = OwnedBuffer::default();

        // Act
        // SAFETY: null identifiers are rejected before reading and the error output is live.
        let null =
            unsafe { flektor_loopback_host_cancel_start(ptr::null(), 4, null_error.as_mut_ptr()) };
        // SAFETY: the zero length is rejected before reading; the empty slice pointer is valid.
        let zero = unsafe {
            flektor_loopback_host_cancel_start(empty.as_ptr(), 0, empty_error.as_mut_ptr())
        };
        // SAFETY: `too_long` is readable for the supplied length, which is rejected before slicing.
        let long = unsafe {
            flektor_loopback_host_cancel_start(
                too_long.as_ptr(),
                too_long.len(),
                long_error.as_mut_ptr(),
            )
        };
        // SAFETY: `invalid_utf8` is readable for the supplied length; UTF-8 is validated before
        // string use and the output buffer is live.
        let binary = unsafe {
            flektor_loopback_host_cancel_start(
                invalid_utf8.as_ptr(),
                invalid_utf8.len(),
                binary_error.as_mut_ptr(),
            )
        };
        let unknown = BridgeSession::cancel_start(unknown_startup_id);
        let repeated_unknown = BridgeSession::cancel_start(unknown_startup_id);

        // Assert
        for status in [null, zero, long, binary] {
            assert_eq!(status, STATUS_INVALID_ARGUMENT);
        }
        assert_eq!(unknown, Ok(()));
        assert_eq!(repeated_unknown, Ok(()));
        assert!(
            null_error
                .into_string()
                .expect("null id error")
                .contains("startupId")
        );
        assert!(
            empty_error
                .into_string()
                .expect("empty id error")
                .contains("startupId")
        );
        assert!(
            long_error
                .into_string()
                .expect("long id error")
                .contains("startupId")
        );
        assert!(
            binary_error
                .into_string()
                .expect("binary id error")
                .contains("UTF-8")
        );
    }

    #[test]
    fn null_handle_and_buffer_free_functions_are_no_ops() {
        // Arrange
        let host = ptr::null_mut();
        let buffer = ptr::null_mut();

        // Act
        // SAFETY: the free function explicitly treats a null handle as a no-op.
        unsafe { flektor_loopback_host_free(host) };
        // SAFETY: the free function explicitly treats a null buffer as a no-op.
        unsafe { flektor_loopback_host_buffer_free(buffer) };

        // Assert
        assert!(host.is_null());
        assert!(buffer.is_null());
    }

    #[test]
    fn buffer_free_clears_owned_memory() {
        // Arrange
        let mut buffer = FlektorLoopbackBuffer::default();
        write_buffer(&mut buffer, b"owned").expect("buffer allocation");

        // Act
        // SAFETY: `buffer` owns the ABI allocation created above and has not yet been freed.
        unsafe { flektor_loopback_host_buffer_free(&mut buffer) };

        // Assert
        assert_eq!(buffer, FlektorLoopbackBuffer::default());
    }

    #[test]
    fn bridge_info_reads_the_exported_identity() {
        // Arrange
        let expected_abi = FLEKTOR_LOOPBACK_HOST_ABI_VERSION;

        // Act
        let result = BridgeInfo::read();

        // Assert
        let info = result.expect("bridge identity");
        assert_eq!(info["bridge"], "flektor.core-bridge");
        assert_eq!(info["abiVersion"], expected_abi);
        assert_eq!(info["profile"], bridge_profile());
        assert_eq!(
            info["capabilities"],
            serde_json::to_value(bridge_capabilities()).expect("capabilities")
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "the test starts a socket listener and several OS threads"
    )]
    fn bridge_session_stops_the_exported_host_and_rejects_reads_after_stop() {
        let _startup_test_guard = lock_host_start_test();
        // Arrange
        let session = BridgeSession::start(b"{}").expect("bridge session");

        // Act
        let endpoint = session.endpoint();
        let token = session.token();
        let first_stop = session.stop(10_000);
        let second_stop = session.stop(10_000);
        let endpoint_after_stop = session.endpoint();

        // Assert
        assert!(endpoint.expect("endpoint").starts_with("http://127.0.0.1:"));
        assert_eq!(token.expect("token").len(), 128);
        assert_eq!(first_stop, Ok(()));
        assert_eq!(second_stop, Ok(()));
        assert_eq!(
            endpoint_after_stop
                .expect_err("stopped Host rejects reads")
                .status,
            STATUS_INVALID_ARGUMENT
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "the test starts a socket listener and several OS threads"
    )]
    fn workflow_circuit_breaker_control_rejects_mutation_without_an_event_sink() {
        let _startup_test_guard = lock_host_start_test();
        let session = BridgeSession::start(b"{}").expect("bridge session");
        let scope = json!({
            "organization": "org",
            "project": "payments",
            "environment": "prod"
        });
        let selector = json!({
            "operation": "get",
            "scope": scope,
            "workflowId": "authorize",
            "version": "1.0.0"
        });

        let before = session
            .workflow_circuit_breaker(&selector)
            .expect("read breaker state");
        let mutation = json!({
            "operation": "disable",
            "scope": scope,
            "workflowId": "authorize",
            "version": "1.0.0",
            "principal": {"subject": "operator", "kind": "user"}
        });
        let rejected = session.workflow_circuit_breaker(&mutation);
        let after = session
            .workflow_circuit_breaker(&selector)
            .expect("read breaker state after rejected mutation");

        assert_eq!(before["state"], "closed");
        assert!(rejected.is_err(), "mutation needs an event sink");
        assert_eq!(after["state"], "closed");
        session.stop(10_000).expect("stop bridge session");
    }

    #[test]
    #[cfg_attr(miri, ignore = "the test uses a TCP listener and several OS threads")]
    fn cancelling_a_pending_startup_releases_its_identifier() {
        let _startup_test_guard = lock_host_start_test();
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").expect("bridge listener");
        listener
            .set_nonblocking(true)
            .expect("non-blocking bridge accept");
        let address = listener.local_addr().expect("bridge address");
        let (request_seen_tx, request_seen_rx) = mpsc::channel();
        let (release_bridge_tx, release_bridge_rx) = mpsc::channel();
        let bridge = thread::spawn(move || {
            loop {
                if release_bridge_rx.try_recv().is_ok() {
                    return;
                }
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let mut request = [0_u8; 1024];
                        let _ = stream.read(&mut request);
                        request_seen_tx.send(()).expect("notify bridge request");
                        release_bridge_rx.recv().expect("release bridge");
                        return;
                    }
                    Err(error) if error.kind() == ErrorKind::WouldBlock => thread::yield_now(),
                    Err(error) => panic!("accept bridge request: {error}"),
                }
            }
        });
        let startup_id = String::from("bridge-cancel-before-ready");
        let options = json!({
            "token": "a".repeat(64),
            "portBridgeEndpoint": format!("http://{address}"),
            "portBridgeToken": "b".repeat(64),
            "portBridgeProtocol": "json",
            "startupId": startup_id,
            "startupTimeoutMs": 10_000,
            "hostConfig": {"adapters": {"executionStore": {"local": true}}}
        });
        let payload = to_vec(&options).expect("encode startup options");
        let startup_id = String::from("bridge-cancel-before-ready");
        let (start_done_tx, start_done_rx) = mpsc::channel();
        let started_at = Instant::now();
        let starter = thread::spawn(move || {
            let error = BridgeSession::start(&payload).err();
            start_done_tx.send(error).expect("send startup result");
        });

        // Act
        let request_seen = request_seen_rx.recv_timeout(Duration::from_secs(5));
        let cancel_result = BridgeSession::cancel_start(&startup_id);
        let startup_error = start_done_rx.recv_timeout(Duration::from_secs(5));
        let release_result = release_bridge_tx.send(());
        let starter_result = starter.join();
        let bridge_result = bridge.join();

        // Assert
        assert!(
            request_seen.is_ok(),
            "startup did not reach the bridge handshake"
        );
        assert_eq!(cancel_result, Ok(()));
        assert!(release_result.is_ok());
        assert!(starter_result.is_ok());
        assert!(bridge_result.is_ok());
        let failure = startup_error
            .expect("cancelled startup returned")
            .expect("cancelled startup failed");
        assert_eq!(failure.status, STATUS_START_FAILED);
        assert!(failure.message.contains("cancelled"));
        assert!(started_at.elapsed() < Duration::from_secs(6));
        assert!(BridgeSession::start(br#"{"startupId":"bridge-cancel-before-ready"}"#).is_ok());
    }
}
