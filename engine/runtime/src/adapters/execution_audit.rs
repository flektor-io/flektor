//! In-memory and development stdout implementations of execution audit.

use std::collections::BTreeMap;
use std::io::Write;
use std::io::stdout as IoStdout;
use std::sync::{Arc, Mutex as StdMutex, PoisonError};

use async_trait::async_trait;
use chrono::Utc;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::Mutex;

use crate::contracts::ports::NodeContext;
use crate::contracts::ports::{
    ExecutionAuditBegin, ExecutionAuditCompletion, ExecutionAuditError, ExecutionAuditIdentity,
    ExecutionAuditPort, ExecutionAuditReceipt, ExecutionRef,
};
use crate::domain::utils::CanonicalJson;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum AuditPhase {
    Begin,
    Complete,
}

impl AuditPhase {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Begin => "begin",
            Self::Complete => "complete",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct AuditKey {
    scope: String,
    execution: ExecutionRef,
    phase: AuditPhase,
}

#[derive(Default)]
struct RecordStore {
    records: Mutex<BTreeMap<AuditKey, StoredRecord>>,
}

struct StoredRecord {
    record: Vec<u8>,
    comparison: Vec<u8>,
}

impl RecordStore {
    async fn accept<T: Serialize>(
        &self,
        identity: &ExecutionAuditIdentity,
        phase: AuditPhase,
        record: &T,
    ) -> Result<(ExecutionAuditReceipt, bool), ExecutionAuditError> {
        self.accept_with_comparison(identity, phase, record, record)
            .await
    }

    async fn accept_with_comparison<T: Serialize, C: Serialize>(
        &self,
        identity: &ExecutionAuditIdentity,
        phase: AuditPhase,
        record: &T,
        comparison: &C,
    ) -> Result<(ExecutionAuditReceipt, bool), ExecutionAuditError> {
        let record_bytes = CanonicalJson::serialize(record)
            .map_err(|_| ExecutionAuditError::terminal("AUDIT_RECORD_INVALID"))?;
        let comparison_bytes = CanonicalJson::serialize(comparison)
            .map_err(|_| ExecutionAuditError::terminal("AUDIT_RECORD_INVALID"))?;
        let key = AuditKey {
            scope: identity.scope.canonical_key(),
            execution: identity.execution.clone(),
            phase,
        };
        let mut records = self.records.lock().await;
        match records.get(&key) {
            Some(existing) if existing.comparison == comparison_bytes => {
                Ok((receipt(identity, phase), false))
            }
            Some(_) => Err(ExecutionAuditError::terminal("AUDIT_CONFLICT")),
            None => {
                records.insert(
                    key,
                    StoredRecord {
                        record: record_bytes,
                        comparison: comparison_bytes,
                    },
                );
                Ok((receipt(identity, phase), true))
            }
        }
    }

    async fn rollback(
        &self,
        identity: &ExecutionAuditIdentity,
        phase: AuditPhase,
        record: &impl Serialize,
    ) {
        let Ok(bytes) = CanonicalJson::serialize(record) else {
            return;
        };
        let key = AuditKey {
            scope: identity.scope.canonical_key(),
            execution: identity.execution.clone(),
            phase,
        };
        let mut records = self.records.lock().await;
        if records
            .get(&key)
            .is_some_and(|stored| stored.record == bytes)
        {
            records.remove(&key);
        }
    }

    async fn values(&self) -> Vec<Value> {
        self.records
            .lock()
            .await
            .values()
            .filter_map(|stored| serde_json::from_slice(&stored.record).ok())
            .collect()
    }
}

fn begin_comparison_record(record: &ExecutionAuditBegin) -> ExecutionAuditBegin {
    let mut comparison = record.clone();
    comparison.started_at = chrono::DateTime::<Utc>::default();
    comparison
}

fn receipt(identity: &ExecutionAuditIdentity, phase: AuditPhase) -> ExecutionAuditReceipt {
    ExecutionAuditReceipt::accepted(format!(
        "{}:{}:{}",
        identity.scope.canonical_key(),
        identity.execution.canonical(),
        phase.as_str()
    ))
}

/// Volatile adapter for tests and local development.
#[derive(Default)]
pub struct InMemoryExecutionAudit {
    store: RecordStore,
}

impl InMemoryExecutionAudit {
    /// Creates an empty in-memory execution audit sink.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns accepted records in canonical phase and identity order.
    pub async fn records(&self) -> Vec<Value> {
        self.store.values().await
    }
}

#[async_trait]
impl ExecutionAuditPort for InMemoryExecutionAudit {
    async fn begin(
        &self,
        _context: &NodeContext,
        record: ExecutionAuditBegin,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
        let comparison = begin_comparison_record(&record);
        self.store
            .accept_with_comparison(&record.identity, AuditPhase::Begin, &record, &comparison)
            .await
            .map(|(receipt, _)| receipt)
    }

    async fn complete(
        &self,
        _context: &NodeContext,
        record: ExecutionAuditCompletion,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
        self.store
            .accept(&record.identity, AuditPhase::Complete, &record)
            .await
            .map(|(receipt, _)| receipt)
    }
}

/// Development-only JSON-lines adapter that writes accepted records to standard output.
pub struct StdoutExecutionAudit {
    store: RecordStore,
    writer_lock: Arc<StdMutex<()>>,
}

impl Default for StdoutExecutionAudit {
    fn default() -> Self {
        Self {
            store: RecordStore::default(),
            writer_lock: Arc::new(StdMutex::new(())),
        }
    }
}

impl StdoutExecutionAudit {
    /// Creates an execution audit sink that writes records to standard output.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    async fn write<T: Serialize>(
        &self,
        identity: &ExecutionAuditIdentity,
        phase: AuditPhase,
        record: &T,
        comparison: &impl Serialize,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
        let (receipt, created) = self
            .store
            .accept_with_comparison(identity, phase, record, comparison)
            .await?;
        if !created {
            return Ok(receipt);
        }
        let line = serde_json::json!({"phase": phase.as_str(), "record": record});
        let bytes = CanonicalJson::to_vec(&line)
            .map_err(|_| ExecutionAuditError::terminal("AUDIT_RECORD_INVALID"))?;
        let write_result = {
            let _guard = self
                .writer_lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let mut stdout = IoStdout().lock();
            stdout
                .write_all(&bytes)
                .and_then(|()| stdout.write_all(b"\n"))
                .and_then(|()| stdout.flush())
        };
        if write_result.is_err() {
            self.store.rollback(identity, phase, record).await;
            return Err(ExecutionAuditError::retryable("AUDIT_STDOUT_FAILED"));
        }
        Ok(receipt)
    }
}

#[async_trait]
impl ExecutionAuditPort for StdoutExecutionAudit {
    async fn begin(
        &self,
        _context: &NodeContext,
        record: ExecutionAuditBegin,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
        let comparison = begin_comparison_record(&record);
        self.write(&record.identity, AuditPhase::Begin, &record, &comparison)
            .await
    }

    async fn complete(
        &self,
        _context: &NodeContext,
        record: ExecutionAuditCompletion,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
        self.write(&record.identity, AuditPhase::Complete, &record, &record)
            .await
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use crate::contracts::ports::{
        ExecutionAuditBegin, ExecutionAuditError, ExecutionAuditIdentity, ExecutionAuditPort,
        ExecutionRef, NodeContext, ProductScope,
    };
    use crate::domain::context::Principal;

    use super::InMemoryExecutionAudit;

    fn begin_record() -> ExecutionAuditBegin {
        ExecutionAuditBegin {
            identity: ExecutionAuditIdentity {
                scope: ProductScope::default(),
                execution: ExecutionRef::new("execution-1", "run-0")
                    .expect("valid execution reference"),
            },
            workflow_id: "credit-decision".into(),
            workflow_version: "1.0.0".into(),
            definition_digest: "sha256:definition".into(),
            request_id: Some("request-1".into()),
            idempotency_key: Some("idem-1".into()),
            principal: Principal::default(),
            started_at: Utc::now(),
            input_digest: "sha256:input".into(),
            host_build_identity: "1.0.0".into(),
        }
    }

    #[tokio::test]
    async fn in_memory_audit_returns_the_original_receipt_for_an_identical_begin() {
        let audit = InMemoryExecutionAudit::new();
        let context = NodeContext::new();
        let record = begin_record();

        let first = audit
            .begin(&context, record.clone())
            .await
            .expect("first begin is accepted");
        let repeated = audit
            .begin(&context, record)
            .await
            .expect("identical begin is idempotent");

        assert_eq!(first, repeated);
        assert_eq!(audit.records().await.len(), 1);
    }

    #[tokio::test]
    async fn in_memory_audit_ignores_a_retried_begin_timestamp() {
        let audit = InMemoryExecutionAudit::new();
        let context = NodeContext::new();
        let original = begin_record();
        let mut retry = original.clone();
        retry.started_at += chrono::Duration::seconds(2);
        let original_started_at =
            serde_json::to_value(original.started_at).expect("serialize begin timestamp");

        let first = audit
            .begin(&context, original)
            .await
            .expect("first begin is accepted");
        let repeated = audit
            .begin(&context, retry)
            .await
            .expect("a caller retry preserves the accepted begin");

        assert_eq!(first, repeated);
        let records = audit.records().await;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["startedAt"], original_started_at);
    }

    #[tokio::test]
    async fn in_memory_audit_rejects_a_different_record_for_the_same_phase() {
        let audit = InMemoryExecutionAudit::new();
        let context = NodeContext::new();
        let original = begin_record();
        let mut conflicting = original.clone();
        conflicting.input_digest = "sha256:other".into();

        audit
            .begin(&context, original)
            .await
            .expect("first begin is accepted");
        let result = audit.begin(&context, conflicting).await;

        assert!(matches!(
            result,
            Err(ExecutionAuditError {
                code,
                retryable: false,
            }) if code == "AUDIT_CONFLICT"
        ));
    }
}
