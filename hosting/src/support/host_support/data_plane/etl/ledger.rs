use crate::host_support::ports::DATA_PLANE_ERRORS;
use crate::host_support::ports::{LoadReceipt, LoadRequest, LoadStatus};
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{StateKey, StateMutation, StateOperation, StateScope};
use flektor_contracts::ports::StateStorePort;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

const DURABLE_LEDGER_MAX_CAS_RETRIES: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedLoad {
    artifact_digest: String,
    schema_fingerprint: String,
    fencing_token: i64,
    receipt: Option<LoadReceipt>,
}

#[derive(Clone, Default)]
pub struct LoadLedger {
    loads: Arc<Mutex<BTreeMap<String, RecordedLoad>>>,
}

impl LoadLedger {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn begin_load(&self, request: &LoadRequest) -> Result<(), CoreError> {
        request.validate()?;
        let mut loads = self.loads.lock().map_err(|_| CoreError::Store {
            reason: "load ledger lock poisoned".into(),
        })?;
        if let Some(existing) = loads.get(&request.batch_key) {
            if existing.artifact_digest != request.artifact.digest
                || existing.schema_fingerprint != request.artifact.schema_fingerprint
            {
                return Err(DATA_PLANE_ERRORS.classified(
                    "BATCH_KEY_CONTENT_MISMATCH",
                    "batch key was previously associated with different content",
                    false,
                    true,
                ));
            }
            if request.fencing_token < existing.fencing_token {
                return Err(DATA_PLANE_ERRORS.classified(
                    "FENCING_TOKEN_STALE",
                    "load fencing token is older than the recorded generation",
                    false,
                    true,
                ));
            }
            return Ok(());
        }
        loads.insert(
            request.batch_key.clone(),
            RecordedLoad {
                artifact_digest: request.artifact.digest.clone(),
                schema_fingerprint: request.artifact.schema_fingerprint.clone(),
                fencing_token: request.fencing_token,
                receipt: None,
            },
        );
        Ok(())
    }

    pub fn commit_load(
        &self,
        request: &LoadRequest,
        rows_written: u64,
        bytes_written: u64,
    ) -> Result<LoadReceipt, CoreError> {
        self.begin_load(request)?;
        let mut loads = self.loads.lock().map_err(|_| CoreError::Store {
            reason: "load ledger lock poisoned".into(),
        })?;
        let recorded = loads
            .get_mut(&request.batch_key)
            .ok_or_else(|| CoreError::Store {
                reason: "load staging disappeared".into(),
            })?;
        if let Some(receipt) = &recorded.receipt {
            let mut receipt = receipt.clone();
            receipt.status = LoadStatus::AlreadyCommitted;
            return Ok(receipt);
        }
        if request.fencing_token < recorded.fencing_token {
            return Err(DATA_PLANE_ERRORS.classified(
                "FENCING_TOKEN_STALE",
                "load fencing token is older than the staging generation",
                false,
                true,
            ));
        }
        let receipt = LoadReceipt {
            batch_key: request.batch_key.clone(),
            status: LoadStatus::Committed,
            rows_written,
            bytes_written,
            destination: request.destination.clone(),
            schema_fingerprint: request.artifact.schema_fingerprint.clone(),
            fencing_token: request.fencing_token,
            quarantined_rows: 0,
            dead_letter_artifact: None,
        };
        recorded.receipt = Some(receipt.clone());
        Ok(receipt)
    }

    pub fn abort_load(&self, batch_key: &str) -> Result<(), CoreError> {
        let mut loads = self.loads.lock().map_err(|_| CoreError::Store {
            reason: "load ledger lock poisoned".into(),
        })?;
        if loads
            .get(batch_key)
            .and_then(|load| load.receipt.as_ref())
            .is_some()
        {
            return Err(DATA_PLANE_ERRORS.classified(
                "BATCH_ALREADY_COMMITTED",
                "a committed load cannot be aborted",
                false,
                true,
            ));
        }
        loads.remove(batch_key);
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DurableLedgerState {
    #[serde(default)]
    loads: BTreeMap<String, DurableRecordedLoad>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DurableRecordedLoad {
    artifact_digest: String,
    schema_fingerprint: String,
    fencing_token: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    receipt: Option<LoadReceipt>,
}

#[derive(Clone)]
pub struct DurableLoadLedger {
    state: Arc<dyn StateStorePort>,
    scope: StateScope,
    key: StateKey,
}

impl DurableLoadLedger {
    pub fn new(
        state: Arc<dyn StateStorePort>,
        scope: StateScope,
        key: StateKey,
    ) -> Result<Self, CoreError> {
        scope.validate()?;
        key.validate()?;
        if !key.is_external_writable() {
            return Err(CoreError::PolicyRejected {
                reason: "durable load ledger key must be externally writable".into(),
            });
        }
        Ok(Self { state, scope, key })
    }

    async fn read(&self, context: &NodeContext) -> Result<(i64, DurableLedgerState), CoreError> {
        let entry = self.state.get(context, &self.scope, &self.key).await?;
        let Some(entry) = entry else {
            return Ok((0, DurableLedgerState::default()));
        };
        let state = serde_json::from_value(entry.value).map_err(|_error| CoreError::Store {
            reason: format!(
                "durable load ledger state is invalid: {error}",
                error = "<redacted>"
            ),
        })?;
        Ok((entry.revision, state))
    }

    async fn write(
        &self,
        context: &NodeContext,
        expected_revision: i64,
        state: DurableLedgerState,
    ) -> Result<(), CoreError> {
        let value = serde_json::to_value(state).map_err(|_error| CoreError::Store {
            reason: format!(
                "serialize durable load ledger: {error}",
                error = "<redacted>"
            ),
        })?;
        self.state
            .apply(
                context,
                StateMutation {
                    scope: self.scope.clone(),
                    operations: vec![StateOperation::Set {
                        key: self.key.clone(),
                        value,
                        expected_revision: Some(expected_revision),
                    }],
                    fencing_token: None,
                },
            )
            .await
            .map(|_| ())
    }

    pub async fn lookup_load(
        &self,
        context: &NodeContext,
        request: &LoadRequest,
    ) -> Result<Option<LoadReceipt>, CoreError> {
        request.validate()?;
        let (_, state) = self.read(context).await?;
        let Some(existing) = state.loads.get(&request.batch_key) else {
            return Ok(None);
        };
        validate_existing(existing, request)?;
        Ok(existing.receipt.clone().map(|mut receipt| {
            receipt.status = LoadStatus::AlreadyCommitted;
            receipt
        }))
    }

    pub async fn revision(&self, context: &NodeContext) -> Result<i64, CoreError> {
        let (revision, _) = self.read(context).await?;
        Ok(revision)
    }

    pub async fn begin_load(
        &self,
        context: &NodeContext,
        request: &LoadRequest,
    ) -> Result<(), CoreError> {
        request.validate()?;
        for _ in 0..DURABLE_LEDGER_MAX_CAS_RETRIES {
            let (revision, mut state) = self.read(context).await?;
            if let Some(existing) = state.loads.get_mut(&request.batch_key) {
                validate_existing(existing, request)?;
                if request.fencing_token <= existing.fencing_token {
                    return Ok(());
                }
                existing.fencing_token = request.fencing_token;
            } else {
                state.loads.insert(
                    request.batch_key.clone(),
                    DurableRecordedLoad {
                        artifact_digest: request.artifact.digest.clone(),
                        schema_fingerprint: request.artifact.schema_fingerprint.clone(),
                        fencing_token: request.fencing_token,
                        receipt: None,
                    },
                );
            }
            match self.write(context, revision, state).await {
                Ok(()) => return Ok(()),
                Err(CoreError::ExecutionConflict) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(DATA_PLANE_ERRORS.classified(
            "STATE_REVISION_CONFLICT",
            "durable load ledger CAS retries were exhausted",
            true,
            false,
        ))
    }

    pub async fn commit_load(
        &self,
        context: &NodeContext,
        request: &LoadRequest,
        rows_written: u64,
        bytes_written: u64,
    ) -> Result<LoadReceipt, CoreError> {
        request.validate()?;
        for _ in 0..DURABLE_LEDGER_MAX_CAS_RETRIES {
            let (revision, mut state) = self.read(context).await?;
            if let Some(existing) = state.loads.get(&request.batch_key) {
                validate_existing(existing, request)?;
                if request.fencing_token < existing.fencing_token {
                    return Err(DATA_PLANE_ERRORS.classified(
                        "FENCING_TOKEN_STALE",
                        "load fencing token is older than the recorded generation",
                        false,
                        true,
                    ));
                }
                if let Some(receipt) = &existing.receipt {
                    let mut receipt = receipt.clone();
                    receipt.status = LoadStatus::AlreadyCommitted;
                    return Ok(receipt);
                }
            }

            let receipt = LoadReceipt {
                batch_key: request.batch_key.clone(),
                status: LoadStatus::Committed,
                rows_written,
                bytes_written,
                destination: request.destination.clone(),
                schema_fingerprint: request.artifact.schema_fingerprint.clone(),
                fencing_token: request.fencing_token,
                quarantined_rows: request.quarantined_rows,
                dead_letter_artifact: request.dead_letter_artifact.clone(),
            };
            receipt.validate()?;
            state.loads.insert(
                request.batch_key.clone(),
                DurableRecordedLoad {
                    artifact_digest: request.artifact.digest.clone(),
                    schema_fingerprint: request.artifact.schema_fingerprint.clone(),
                    fencing_token: request.fencing_token,
                    receipt: Some(receipt.clone()),
                },
            );
            match self.write(context, revision, state).await {
                Ok(()) => return Ok(receipt),
                Err(CoreError::ExecutionConflict) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(DATA_PLANE_ERRORS.classified(
            "STATE_REVISION_CONFLICT",
            "durable load ledger CAS retries were exhausted",
            true,
            false,
        ))
    }

    pub async fn abort_load(
        &self,
        context: &NodeContext,
        batch_key: &str,
    ) -> Result<(), CoreError> {
        if batch_key.trim().is_empty() {
            return Err(CoreError::Message {
                message: "batch key is required".into(),
            });
        }
        for _ in 0..DURABLE_LEDGER_MAX_CAS_RETRIES {
            let (revision, mut state) = self.read(context).await?;
            if state
                .loads
                .get(batch_key)
                .and_then(|load| load.receipt.as_ref())
                .is_some()
            {
                return Err(DATA_PLANE_ERRORS.classified(
                    "BATCH_ALREADY_COMMITTED",
                    "a committed load cannot be aborted",
                    false,
                    true,
                ));
            }
            if state.loads.remove(batch_key).is_none() {
                return Ok(());
            }
            match self.write(context, revision, state).await {
                Ok(()) => return Ok(()),
                Err(CoreError::ExecutionConflict) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(DATA_PLANE_ERRORS.classified(
            "STATE_REVISION_CONFLICT",
            "durable load ledger CAS retries were exhausted",
            true,
            false,
        ))
    }
}

fn validate_existing(
    existing: &DurableRecordedLoad,
    request: &LoadRequest,
) -> Result<(), CoreError> {
    if existing.artifact_digest != request.artifact.digest
        || existing.schema_fingerprint != request.artifact.schema_fingerprint
    {
        return Err(DATA_PLANE_ERRORS.classified(
            "BATCH_KEY_CONTENT_MISMATCH",
            "batch key was previously associated with different content",
            false,
            true,
        ));
    }
    if request.fencing_token < existing.fencing_token {
        return Err(DATA_PLANE_ERRORS.classified(
            "FENCING_TOKEN_STALE",
            "load fencing token is older than the recorded generation",
            false,
            true,
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::host_support::data_plane::etl::ledger::{DurableLoadLedger, LoadLedger};
    use crate::host_support::ports::{LoadRequest, LoadStatus};
    use async_trait::async_trait;
    use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::domain::state::{
        HydratedState, StateCommit, StateEntry, StateHydration, StateKey, StateKeyPage,
        StateLookup, StateMutation, StateOperation, StateScope,
    };
    use flektor_contracts::ports::{
        ArtifactPartitions, ArtifactRef, ArtifactScope, StateStorePort,
    };
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct MemoryStateStore {
        values: Mutex<BTreeMap<(StateScope, StateKey), StateEntry>>,
    }

    #[async_trait]
    impl StateStorePort for MemoryStateStore {
        async fn load_state(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _hydration: StateHydration,
        ) -> Result<HydratedState, CoreError> {
            Err(CoreError::Message {
                message: "unused in ledger test".into(),
            })
        }

        async fn fetch(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _key: &StateKey,
            _revision: i64,
        ) -> Result<StateLookup, CoreError> {
            Err(CoreError::Message {
                message: "unused in ledger test".into(),
            })
        }

        async fn get(
            &self,
            _context: &NodeContext,
            scope: &StateScope,
            key: &StateKey,
        ) -> Result<StateLookup, CoreError> {
            Ok(self
                .values
                .lock()
                .expect("state lock")
                .get(&(scope.clone(), key.clone()))
                .cloned())
        }

        async fn get_many(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _keys: &[StateKey],
        ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
            Err(CoreError::Message {
                message: "unused in ledger test".into(),
            })
        }

        async fn list_keys(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _after: Option<&StateKey>,
            _limit: usize,
        ) -> Result<StateKeyPage, CoreError> {
            Err(CoreError::Message {
                message: "unused in ledger test".into(),
            })
        }

        async fn apply(
            &self,
            _context: &NodeContext,
            mutation: StateMutation,
        ) -> Result<StateCommit, CoreError> {
            mutation.validate()?;
            let mut values = self.values.lock().expect("state lock");
            for operation in mutation.operations {
                let StateOperation::Set {
                    key,
                    value,
                    expected_revision,
                } = operation
                else {
                    return Err(CoreError::Message {
                        message: "only SET is needed in ledger test".into(),
                    });
                };
                let current_revision = values
                    .get(&(mutation.scope.clone(), key.clone()))
                    .map_or(0, |entry| entry.revision);
                if expected_revision.is_some_and(|expected| expected != current_revision) {
                    return Err(CoreError::ExecutionConflict);
                }
                values.insert(
                    (mutation.scope.clone(), key),
                    StateEntry {
                        value,
                        revision: current_revision + 1,
                        updated_at: chrono::Utc::now(),
                    },
                );
            }
            let entries = values
                .iter()
                .filter(|((scope, _), _)| scope == &mutation.scope)
                .map(|((_, key), entry)| (key.clone(), entry.clone()))
                .collect::<BTreeMap<_, _>>();
            Ok(StateCommit {
                scope: mutation.scope,
                revision: entries
                    .values()
                    .map(|entry| entry.revision)
                    .max()
                    .unwrap_or(0),
                entries,
            })
        }
    }

    fn request(schema_fingerprint: &str, fencing_token: i64) -> LoadRequest {
        LoadRequest {
            batch_key: "batch".into(),
            artifact: ArtifactRef {
                schema_version: 1,
                artifact_id: "art_test".into(),
                scope: ArtifactScope::new("tenant", "ns").expect("scope"),
                digest: "sha256:".to_owned() + &"a".repeat(64),
                byte_size: 1,
                content_type: "application/vnd.apache.parquet".into(),
                format: "parquet".into(),
                schema_fingerprint: schema_fingerprint.into(),
                partitions: ArtifactPartitions {
                    count: 1,
                    manifest_digest: "sha256:".to_owned() + &"a".repeat(64),
                },
                producer: Default::default(),
                retention: Default::default(),
            },
            destination: "warehouse".into(),
            fencing_token,
            quarantined_rows: 0,
            dead_letter_artifact: None,
        }
    }

    #[test]
    fn load_ledger_returns_already_committed_and_rejects_content_mismatch() {
        // Arrange
        let reference = ArtifactRef {
            schema_version: 1,
            artifact_id: "art_test".into(),
            scope: ArtifactScope::new("tenant", "ns").expect("scope"),
            digest: "sha256:".to_owned() + &"a".repeat(64),
            byte_size: 1,
            content_type: "application/vnd.apache.parquet".into(),
            format: "parquet".into(),
            schema_fingerprint: "sha256:".to_owned() + &"b".repeat(64),
            partitions: ArtifactPartitions {
                count: 1,
                manifest_digest: "sha256:".to_owned() + &"a".repeat(64),
            },
            producer: Default::default(),
            retention: Default::default(),
        };
        let request = LoadRequest {
            batch_key: "batch".into(),
            artifact: reference.clone(),
            destination: "warehouse".into(),
            fencing_token: 1,
            quarantined_rows: 0,
            dead_letter_artifact: None,
        };
        let ledger = LoadLedger::new();

        // Act
        let first = ledger.commit_load(&request, 2, 10).expect("commit");
        let retry = ledger.commit_load(&request, 2, 10).expect("retry");
        let mut changed = request;
        changed.artifact.schema_fingerprint = "sha256:".to_owned() + &"c".repeat(64);
        let mismatch = ledger.begin_load(&changed);

        // Assert
        assert_eq!(first.status, LoadStatus::Committed);
        assert_eq!(retry.status, LoadStatus::AlreadyCommitted);
        assert!(matches!(
            mismatch,
            Err(CoreError::Structured(error)) if error.code == "BATCH_KEY_CONTENT_MISMATCH"
        ));
    }

    #[tokio::test]
    async fn durable_load_ledger_survives_reconstruction_and_fences_retries() {
        // Arrange
        let state = Arc::new(MemoryStateStore::default());
        let scope =
            StateScope::Execution(ExecutionRef::new("execution", "run").expect("execution"));
        let key = StateKey::user("data-plane-load-ledger").expect("key");
        let first =
            DurableLoadLedger::new(state.clone(), scope.clone(), key.clone()).expect("ledger");
        let second = DurableLoadLedger::new(state, scope, key).expect("ledger");
        let context = NodeContext::new();
        let request = request(&("sha256:".to_owned() + &"b".repeat(64)), 7);

        // Act
        first.begin_load(&context, &request).await.expect("stage");
        let committed = first
            .commit_load(&context, &request, 98, 1024)
            .await
            .expect("commit");
        let retry = second
            .commit_load(&context, &request, 98, 1024)
            .await
            .expect("retry");

        let mut changed = request.clone();
        changed.artifact.schema_fingerprint = "sha256:".to_owned() + &"c".repeat(64);
        let mismatch = second.begin_load(&context, &changed).await;
        let mut stale = request;
        stale.fencing_token = 6;
        let fenced = second.begin_load(&context, &stale).await;

        // Assert
        assert_eq!(committed.status, LoadStatus::Committed);
        assert_eq!(retry.status, LoadStatus::AlreadyCommitted);
        assert!(matches!(
            mismatch,
            Err(CoreError::Structured(error)) if error.code == "BATCH_KEY_CONTENT_MISMATCH"
        ));
        assert!(matches!(
            fenced,
            Err(CoreError::Structured(error)) if error.code == "FENCING_TOKEN_STALE"
        ));
    }

    #[tokio::test]
    async fn durable_ledger_lookup_revision_and_abort_preserve_idempotency() {
        // Arrange
        let state = Arc::new(MemoryStateStore::default());
        let scope =
            StateScope::Execution(ExecutionRef::new("execution", "run").expect("execution"));
        let key = StateKey::user("ledger").expect("key");
        let ledger = DurableLoadLedger::new(state.clone(), scope, key).expect("ledger");
        let context = NodeContext::new();
        let request = request(&("sha256:".to_owned() + &"b".repeat(64)), 1);

        // Act
        let before = ledger
            .lookup_load(&context, &request)
            .await
            .expect("lookup");
        let initial_revision = ledger.revision(&context).await.expect("revision");
        ledger.begin_load(&context, &request).await.expect("begin");
        let staged = ledger
            .lookup_load(&context, &request)
            .await
            .expect("staged lookup");
        let staged_revision = ledger.revision(&context).await.expect("staged revision");
        let committed = ledger
            .commit_load(&context, &request, 2, 3)
            .await
            .expect("commit");
        let retry = ledger
            .lookup_load(&context, &request)
            .await
            .expect("retry lookup");
        let abort = ledger.abort_load(&context, &request.batch_key).await;
        let empty_abort = ledger.abort_load(&context, " ").await;

        // Assert
        assert!(before.is_none());
        assert_eq!(initial_revision, 0);
        assert!(staged.is_none());
        assert_eq!(staged_revision, 1);
        assert_eq!(committed.status, LoadStatus::Committed);
        assert_eq!(retry.expect("receipt").status, LoadStatus::AlreadyCommitted);
        assert_eq!(abort.expect_err("committed load").to_string(), "<redacted>");
        assert!(empty_abort.is_err());
    }

    #[tokio::test]
    async fn ledger_validation_and_recovery_paths_preserve_staged_state() {
        // Arrange
        let scope =
            StateScope::Execution(ExecutionRef::new("execution", "run").expect("execution"));
        let state = Arc::new(MemoryStateStore::default());
        let key = StateKey::user("ledger").expect("key");
        let ledger =
            DurableLoadLedger::new(state.clone(), scope.clone(), key.clone()).expect("ledger");
        let context = NodeContext::new();
        let base_request = request(&("sha256:".to_owned() + &"b".repeat(64)), 3);
        let mut newer = base_request.clone();
        newer.fencing_token = 4;
        let mut staged = base_request.clone();
        staged.batch_key = "staged".into();
        let mut fresh = base_request.clone();
        fresh.batch_key = "fresh".into();
        let mut mismatched = base_request.clone();
        mismatched.artifact.digest = "sha256:".to_owned() + &"c".repeat(64);

        // Act
        ledger
            .begin_load(&context, &base_request)
            .await
            .expect("begin");
        ledger.begin_load(&context, &newer).await.expect("renew");
        ledger.begin_load(&context, &staged).await.expect("stage");
        let staged_abort = ledger.abort_load(&context, "staged").await;
        let missing_abort = ledger.abort_load(&context, "missing").await;
        let fresh_commit = ledger
            .commit_load(&context, &fresh, 4, 5)
            .await
            .expect("fresh commit");
        let mismatched_lookup = ledger.lookup_load(&context, &mismatched).await;
        let invalid_key = DurableLoadLedger::new(
            state.clone(),
            scope.clone(),
            StateKey::engine("ledger").expect("engine key"),
        );
        let invalid_state = Arc::new(MemoryStateStore::default());
        invalid_state.values.lock().expect("state lock").insert(
            (scope.clone(), key.clone()),
            StateEntry {
                value: serde_json::json!({"loads": {"batch": {"artifactDigest": 7}}}),
                revision: 1,
                updated_at: chrono::Utc::now(),
            },
        );
        let invalid_ledger = DurableLoadLedger::new(invalid_state, scope, key).expect("ledger");
        let invalid_revision = invalid_ledger.revision(&context).await;
        let memory = LoadLedger::new();
        let memory_request = request(&("sha256:".to_owned() + &"b".repeat(64)), 5);
        memory.begin_load(&memory_request).expect("stage");
        let memory_abort = memory.abort_load(&memory_request.batch_key);
        let memory_missing_abort = memory.abort_load("missing");

        // Assert
        assert!(staged_abort.is_ok());
        assert!(missing_abort.is_ok());
        assert_eq!(fresh_commit.status, LoadStatus::Committed);
        assert!(matches!(
            mismatched_lookup,
            Err(CoreError::Structured(error)) if error.code == "BATCH_KEY_CONTENT_MISMATCH"
        ));
        assert!(matches!(invalid_key, Err(CoreError::PolicyRejected { .. })));
        assert!(invalid_revision.is_err());
        assert!(memory_abort.is_ok());
        assert!(memory_missing_abort.is_ok());
    }
}
