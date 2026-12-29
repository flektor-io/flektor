use std::future::pending;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::task::yield_now as TaskYieldNow;

use async_trait::async_trait;
use futures::stream;
use serde_json::{Value, json};

use super::{
    BoundedResult, DATA_CANCELLED, DATA_CREDENTIAL, DATA_LIMIT_EXCEEDED, DATA_TIMEOUT,
    DATA_UNSUPPORTED, DataErrorClass, DataProviderBudget, DataProviderCall, DataProviderLimits,
    RetryPolicy, SecretHandle, WriteIdentity, effect_key,
};
use crate::plugins::api::neutral::invocation::{
    CancellationContext, Invocation, OperatorError, SecretHandleResolver,
};
use crate::plugins::api::neutral::payload::{
    ArtifactReadStream, ConnectorErrorKind, PayloadRef, StreamingArtifactStore, UploadSession,
};

#[derive(Default)]
struct MemoryArtifactStore {
    events: Mutex<Vec<&'static str>>,
}

#[async_trait]
impl StreamingArtifactStore for MemoryArtifactStore {
    async fn begin_upload(
        &self,
        media_type: Option<String>,
        size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError> {
        assert!(matches!(
            media_type.as_deref(),
            None | Some("application/jsonl")
        ));
        assert!(size_hint.is_none());
        self.events.lock().expect("events").push("begin");
        Ok(UploadSession {
            id: "upload-1".into(),
            media_type: None,
            size_hint: None,
            offset_bytes: 0,
            resume_token: None,
        })
    }

    async fn write_part(&self, session: &UploadSession, chunk: &[u8]) -> Result<(), OperatorError> {
        assert_eq!(session.id, "upload-1");
        assert!(!chunk.is_empty());
        self.events.lock().expect("events").push("write");
        Ok(())
    }

    async fn finish_upload(
        &self,
        session: &UploadSession,
        expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError> {
        assert_eq!(session.id, "upload-1");
        assert!(expected_digest.is_none());
        self.events.lock().expect("events").push("finish");
        Ok(PayloadRef::Artifact {
            reference: "artifact-1".into(),
            digest: format!("sha256:{}", "a".repeat(64)),
            size_bytes: 1,
            media_type: None,
        })
    }

    async fn abort_upload(&self, session: &UploadSession) -> Result<(), OperatorError> {
        assert_eq!(session.id, "upload-1");
        self.events.lock().expect("events").push("abort");
        Ok(())
    }

    async fn open_read(&self, _reference: &str) -> Result<ArtifactReadStream, OperatorError> {
        Ok(Box::pin(stream::empty()))
    }
}

struct MemorySecretResolver;

impl SecretHandleResolver for MemorySecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        assert_eq!(handle, "@secret.PG_URL");
        Ok(b"credential".to_vec())
    }
}

fn invocation() -> Invocation {
    Invocation {
        invocation_id: "invocation-1".into(),
        idempotency_key: "idempotency-1".into(),
        ..Default::default()
    }
}

#[test]
fn write_identity_requires_invocation_and_engine_managed_effect_key() {
    // Arrange
    let mut without_effect_key = invocation();
    without_effect_key.idempotency_key.clear();

    // Act
    let missing_effect_key =
        WriteIdentity::from_invocation(&without_effect_key, "flektor.sql", "execute");

    // Assert
    assert_eq!(
        missing_effect_key
            .expect_err("the engine must supply an effect key")
            .code,
        DATA_UNSUPPORTED
    );

    let mut invocation = invocation();
    let identity = WriteIdentity::from_invocation(&invocation, "flektor.sql", "execute")
        .expect("valid invocation has an effect key");
    let repeated = WriteIdentity::from_invocation(&invocation, "flektor.sql", "execute")
        .expect("same invocation must preserve its effect identity");
    assert_eq!(identity, repeated);
    assert_eq!(identity.invocation_id, invocation.invocation_id);
    assert_eq!(
        identity.effect_key,
        effect_key("", "flektor.sql", "execute", "idempotency-1")
    );

    invocation.invocation_id.clear();
    assert_eq!(
        WriteIdentity::from_invocation(&invocation, "flektor.sql", "execute")
            .expect_err("an invocation identity is required")
            .code,
        DATA_UNSUPPORTED
    );
}

#[test]
fn write_identity_is_stable_and_scoped_to_the_operation() {
    // Arrange
    let invocation = invocation();

    // Act
    let first = WriteIdentity::from_invocation(&invocation, "flektor.sql", "execute");
    let repeated = WriteIdentity::from_invocation(&invocation, "flektor.sql", "execute");
    let other = WriteIdentity::from_invocation(&invocation, "flektor.sql", "batch");

    // Assert
    let first = first.expect("valid invocation");
    assert_eq!(first, repeated.expect("same effect"));
    assert_ne!(first.effect_key, other.expect("other operation").effect_key);
    assert_eq!(first.invocation_id, "invocation-1");
}

#[test]
fn only_safe_operations_allow_automatic_retry() {
    // Arrange
    let policies = [RetryPolicy::None, RetryPolicy::Safe, RetryPolicy::Unsafe];

    // Act
    let allowed = policies.map(RetryPolicy::permits_automatic_retry);

    // Assert
    assert_eq!(allowed, [false, true, false]);
}

#[test]
fn every_data_error_class_has_a_stable_redacted_code_and_kind() {
    // Arrange
    let classes = [
        (DataErrorClass::Timeout, "DATA_TIMEOUT"),
        (DataErrorClass::Cancelled, "DATA_CANCELLED"),
        (DataErrorClass::Conflict, "DATA_CONFLICT"),
        (DataErrorClass::LimitExceeded, DATA_LIMIT_EXCEEDED),
        (DataErrorClass::Credential, DATA_CREDENTIAL),
        (DataErrorClass::Transient, "DATA_TRANSIENT"),
        (DataErrorClass::Unsupported, DATA_UNSUPPORTED),
        (DataErrorClass::Internal, "DATA_INTERNAL"),
    ];

    // Act
    let errors = classes.map(|(class, _)| class.into_operator_error());

    // Assert
    for ((_, code), error) in classes.into_iter().zip(errors) {
        assert_eq!(error.code, code);
        assert!(!error.message.contains("sentinel"));
    }
}

#[test]
fn redaction_preserves_retryable_provider_capacity_errors() {
    // Arrange
    let error = OperatorError::new(DATA_LIMIT_EXCEEDED, "SQL pool max=8 was exhausted")
        .with_kind(ConnectorErrorKind::RateLimited);

    // Act
    let redacted = DataErrorClass::redact(error);

    // Assert
    assert_eq!(redacted.code, DATA_LIMIT_EXCEEDED);
    assert_eq!(redacted.kind, ConnectorErrorKind::RateLimited);
    assert_eq!(
        redacted.message,
        "data provider capacity is temporarily exhausted"
    );
}

#[test]
fn unsafe_provider_failure_is_mapped_without_preserving_upstream_text() {
    // Arrange
    let error = OperatorError::new("UPSTREAM", "postgres://secret/sentinel")
        .with_kind(ConnectorErrorKind::Transient);

    // Act
    let mapped = DataErrorClass::redact(error);

    // Assert
    assert_eq!(mapped.code, "DATA_TRANSIENT");
    assert!(!mapped.message.contains("postgres"));
    assert!(!format!("{mapped:?}").contains("sentinel"));
}

#[test]
fn native_error_kinds_map_to_stable_data_error_classes() {
    // Arrange
    let kinds = [
        (ConnectorErrorKind::Timeout, DataErrorClass::Timeout),
        (ConnectorErrorKind::Cancelled, DataErrorClass::Cancelled),
        (ConnectorErrorKind::Conflict, DataErrorClass::Conflict),
        (
            ConnectorErrorKind::Authentication,
            DataErrorClass::Credential,
        ),
        (
            ConnectorErrorKind::Authorization,
            DataErrorClass::Credential,
        ),
        (ConnectorErrorKind::RateLimited, DataErrorClass::Transient),
        (ConnectorErrorKind::Transient, DataErrorClass::Transient),
        (ConnectorErrorKind::Validation, DataErrorClass::Unsupported),
        (ConnectorErrorKind::Policy, DataErrorClass::Unsupported),
        (ConnectorErrorKind::Configuration, DataErrorClass::Internal),
        (ConnectorErrorKind::NotFound, DataErrorClass::Internal),
        (ConnectorErrorKind::Integrity, DataErrorClass::Internal),
        (ConnectorErrorKind::Terminal, DataErrorClass::Internal),
    ];

    // Act
    let classes = kinds
        .iter()
        .map(|(kind, _)| DataErrorClass::from_error_kind(kind))
        .collect::<Vec<_>>();

    // Assert
    for ((_, expected), actual) in kinds.into_iter().zip(classes) {
        assert_eq!(actual, expected);
        assert!(!actual.code().is_empty());
    }
}

#[test]
fn redaction_preserves_known_data_error_codes() {
    // Arrange
    let classes = DataErrorClass::ALL;

    // Act
    let errors = classes.map(|class| {
        DataErrorClass::redact(
            OperatorError::new(class.code(), "SENTINEL_NATIVE_ERROR")
                .with_kind(ConnectorErrorKind::Validation),
        )
    });

    // Assert
    for (class, error) in classes.into_iter().zip(errors) {
        assert_eq!(error.code, class.code());
        assert!(!error.message.contains("SENTINEL"));
    }
}

#[test]
fn secret_handle_accepts_only_named_host_handles_and_redacts_debug() {
    // Arrange
    let handle = SecretHandle::parse("@secret.PG_URL");

    // Act
    let resolved = handle
        .as_ref()
        .expect("valid handle")
        .resolve(&MemorySecretResolver);
    let debug = format!("{:?}", handle.expect("valid handle"));
    let literal = SecretHandle::parse("postgres://user:sentinel@db");

    // Assert
    assert_eq!(resolved.expect("host resolution"), b"credential");
    assert!(!debug.contains("PG_URL"));
    assert_eq!(literal.expect_err("literal rejected").code, DATA_CREDENTIAL);
}

#[tokio::test]
async fn bounded_result_streams_rows_and_finishes_the_partial_artifact() {
    // Arrange
    let store = MemoryArtifactStore::default();
    let mut result = BoundedResult::new(DataProviderLimits {
        max_rows: 2,
        max_bytes: 8,
        max_open_cursors: 1,
        max_buffers: 1,
    })
    .expect("valid limits");
    result
        .begin_artifact(&store, Some("application/jsonl".into()))
        .await
        .expect("upload starts");

    // Act
    result.push_row(&store, b"one\n").await.expect("first row");
    result.push_row(&store, b"two\n").await.expect("second row");
    let payload = result
        .finish_artifact(&store)
        .await
        .expect("artifact finishes");

    // Assert
    assert!(matches!(
        payload,
        PayloadRef::Artifact { size_bytes: 1, .. }
    ));
    assert_eq!(
        *store.events.lock().expect("events"),
        ["begin", "write", "write", "finish"]
    );
}

#[tokio::test]
async fn bounded_result_aborts_partial_artifact_before_returning_limit_error() {
    // Arrange
    let store = MemoryArtifactStore::default();
    let mut result = BoundedResult::new(DataProviderLimits {
        max_rows: 1,
        max_bytes: 4,
        max_open_cursors: 1,
        max_buffers: 1,
    })
    .expect("valid limits");
    result
        .begin_artifact(&store, None)
        .await
        .expect("upload starts");

    // Act
    result.push_row(&store, b"one").await.expect("first row");
    let error = result
        .push_row(&store, b"two")
        .await
        .expect_err("second row exceeds row limit");

    // Assert
    assert_eq!(error.code, DATA_LIMIT_EXCEEDED);
    assert_eq!(
        *store.events.lock().expect("events"),
        ["begin", "write", "abort"]
    );
}

#[test]
fn provider_budget_bounds_and_releases_cursors_and_buffers() {
    // Arrange
    let budget = DataProviderBudget::new(DataProviderLimits {
        max_rows: 10,
        max_bytes: 128,
        max_open_cursors: 1,
        max_buffers: 1,
    })
    .expect("valid limits");

    // Act
    let cursor = budget.acquire_cursor().expect("first cursor");
    let second_cursor = budget.acquire_cursor();
    drop(cursor);
    let recovered_cursor = budget.acquire_cursor();
    let buffer = budget.acquire_buffer().expect("first buffer");
    let second_buffer = budget.acquire_buffer();
    drop(buffer);
    let recovered_buffer = budget.acquire_buffer();

    // Assert
    assert_eq!(
        second_cursor.expect_err("cursor ceiling").code,
        DATA_LIMIT_EXCEEDED
    );
    assert!(recovered_cursor.is_ok());
    assert_eq!(
        second_buffer.expect_err("buffer ceiling").code,
        DATA_LIMIT_EXCEEDED
    );
    assert!(recovered_buffer.is_ok());
}

#[tokio::test]
async fn provider_call_cancellation_drops_the_in_flight_operation() {
    // Arrange
    struct DropSignal(Arc<AtomicBool>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    let cancellation = CancellationContext::default();
    let dropped = Arc::new(AtomicBool::new(false));
    let operation_dropped = Arc::clone(&dropped);
    let operation = async move {
        let _signal = DropSignal(operation_dropped);
        pending::<Result<(), OperatorError>>().await
    };
    cancellation.cancel();

    // Act
    let result = DataProviderCall::run(&cancellation, pending(), operation).await;

    // Assert
    assert_eq!(result.expect_err("cancelled call").code, DATA_CANCELLED);
    assert!(dropped.load(Ordering::Acquire));
}

#[tokio::test]
async fn provider_call_deadline_returns_the_stable_timeout_code() {
    // Arrange
    let cancellation = CancellationContext::default();
    let operation = pending::<Result<(), OperatorError>>();

    // Act
    let result = DataProviderCall::run(&cancellation, async {}, operation).await;

    // Assert
    assert_eq!(result.expect_err("expired deadline").code, DATA_TIMEOUT);
}

#[tokio::test]
async fn mass_cancellation_releases_all_256_provider_permits() {
    // Arrange
    let cancellation = Arc::new(CancellationContext::default());
    let budget = DataProviderBudget::new(DataProviderLimits {
        max_rows: 1,
        max_bytes: 1,
        max_open_cursors: 256,
        max_buffers: 1,
    })
    .expect("valid limits");
    let started = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::with_capacity(256);
    for _ in 0..256 {
        let cancellation = Arc::clone(&cancellation);
        let budget = budget.clone();
        let started = Arc::clone(&started);
        tasks.push(tokio::spawn(async move {
            let permit = budget.acquire_cursor().expect("cursor permit");
            started.fetch_add(1, Ordering::Release);
            let result = DataProviderCall::run(
                &cancellation,
                pending(),
                pending::<Result<(), OperatorError>>(),
            )
            .await;
            drop(permit);
            result.expect_err("mass cancellation")
        }));
    }
    while started.load(Ordering::Acquire) != 256 {
        TaskYieldNow().await;
    }

    // Act
    cancellation.cancel();
    let mut errors = Vec::with_capacity(tasks.len());
    for task in tasks {
        errors.push(task.await.expect("cancellation task"));
    }
    let permits = (0..256)
        .map(|_| budget.acquire_cursor())
        .collect::<Result<Vec<_>, _>>();

    // Assert
    assert!(errors.iter().all(|error| error.code == DATA_CANCELLED));
    assert!(permits.is_ok());
}

#[test]
fn json_payload_validation_enforces_byte_ceiling() {
    // Arrange
    let value = json!({"row": "sentinel"});

    // Act
    let accepted = DataProviderLimits::validate_payload(&value, 64);
    let rejected = DataProviderLimits::validate_payload(&value, 1);

    // Assert
    assert!(accepted.is_ok());
    assert_eq!(
        rejected.expect_err("payload over limit").code,
        DATA_LIMIT_EXCEEDED
    );
    assert_eq!(value["row"], Value::String("sentinel".into()));
}
