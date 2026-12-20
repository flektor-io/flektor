use crate::host_support::data_plane::{QualityAction, QualityGate};
use crate::host_support::ports::DATA_PLANE_ERRORS;
use crate::host_support::ports::{LoadReceipt, SqlDataPlanePort, SqlLoadRequest, SqlQueryRequest};
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{
    StateHydration, StateKey, StateMutation, StateOperation, StateScope,
};
use flektor_contracts::ports::{ArtifactRef, StateStorePort};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct EtlCoordinatorRequest {
    pub state_scope: StateScope,
    pub state_key: StateKey,
    pub expected_state_revision: i64,
    pub state_marker: serde_json::Value,
    pub query: SqlQueryRequest,
    pub load: SqlLoadRequest,
    pub quality_gate: Option<QualityGate>,
    pub invalid_rows: u64,
    pub dead_letter_artifact: Option<ArtifactRef>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EtlCoordinatorResult {
    pub receipt: LoadReceipt,
    pub quality_action: QualityAction,
    pub state_revision: i64,
}

pub struct EtlCoordinator {
    state: Arc<dyn StateStorePort>,
    sql: Arc<dyn SqlDataPlanePort>,
}

impl EtlCoordinator {
    pub fn new(state: Arc<dyn StateStorePort>, sql: Arc<dyn SqlDataPlanePort>) -> Self {
        Self { state, sql }
    }

    async fn mark_state(
        &self,
        context: &NodeContext,
        request: &EtlCoordinatorRequest,
        expected_revision: i64,
        marker: serde_json::Value,
    ) -> Result<i64, CoreError> {
        let commit = self
            .state
            .apply(
                context,
                StateMutation {
                    scope: request.state_scope.clone(),
                    operations: vec![StateOperation::Set {
                        key: request.state_key.clone(),
                        value: marker,
                        expected_revision: Some(expected_revision),
                    }],
                    fencing_token: None,
                },
            )
            .await?;
        Ok(commit.revision)
    }

    pub async fn run(
        &self,
        context: &NodeContext,
        request: EtlCoordinatorRequest,
    ) -> Result<EtlCoordinatorResult, CoreError> {
        request.query.validate()?;
        request.load.validate()?;
        request.state_scope.validate()?;
        request.state_key.validate()?;

        let quality_action = request
            .quality_gate
            .as_ref()
            .map(|gate| gate.validate(request.invalid_rows))
            .transpose()?
            .unwrap_or(QualityAction::Warn);
        if matches!(quality_action, QualityAction::Fail) {
            return Err(DATA_PLANE_ERRORS.classified(
                "QUALITY_GATE_FAILED",
                "quality gate rejected the batch",
                false,
                true,
            ));
        }
        if matches!(quality_action, QualityAction::Quarantine) && request.invalid_rows > 0 {
            request
                .dead_letter_artifact
                .as_ref()
                .ok_or_else(|| CoreError::Message {
                    message: "quarantine requires a dead-letter artifact reference".into(),
                })?
                .validate()?;
        }
        let mut load = request.load.clone();
        load.quarantined_rows = if matches!(quality_action, QualityAction::Quarantine) {
            request.invalid_rows
        } else {
            0
        };
        load.dead_letter_artifact = request.dead_letter_artifact.clone();

        let state = self
            .state
            .load_state(context, &request.state_scope, StateHydration::Eager)
            .await?;
        if state.revision() != request.expected_state_revision {
            return Err(DATA_PLANE_ERRORS.classified(
                "STATE_REVISION_CONFLICT",
                "ETL checkpoint revision is stale",
                true,
                false,
            ));
        }
        let artifact = self
            .sql
            .extract_with_context(context, request.query.clone())
            .await?;
        self.sql
            .begin_load_with_context(context, load.clone())
            .await?;
        if let Err(error) = self
            .sql
            .write_load_with_context(context, load.clone(), artifact)
            .await
        {
            let _ = self.sql.abort_load_with_context(context, load).await;
            return Err(error);
        }
        let receipt = self.sql.commit_load_with_context(context, load).await?;
        let final_revision = self
            .mark_state(
                context,
                &request,
                request.expected_state_revision,
                serde_json::json!({
                    "status": "committed",
                    "batchKey": receipt.batch_key,
                    "loadStatus": receipt.status,
                    "stateMarker": request.state_marker,
                }),
            )
            .await?;
        Ok(EtlCoordinatorResult {
            receipt,
            quality_action,
            state_revision: final_revision,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::host_support::data_plane::etl::coordinator::{
        EtlCoordinator, EtlCoordinatorRequest,
    };
    use crate::host_support::data_plane::{QualityAction, QualityGate};
    use crate::host_support::ports::{
        LoadReceipt, LoadStatus, SqlDataPlanePort, SqlLoadRequest, SqlQueryRequest,
    };
    use async_trait::async_trait;
    use flektor_contracts::domain::context::NodeContext;
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::domain::state::{
        HydratedState, NamespaceStateScope, StateCommit, StateEntry, StateHydration, StateKey,
        StateKeyPage, StateLookup, StateMutation, StateScope,
    };
    use flektor_contracts::ports::{
        ArtifactPartitions, ArtifactRef, ArtifactScope, StateStorePort,
    };
    use std::collections::BTreeMap;
    use std::sync::Arc;

    struct MemoryState {
        revision: i64,
    }

    #[async_trait]
    impl StateStorePort for MemoryState {
        async fn load_state(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _hydration: StateHydration,
        ) -> Result<HydratedState, CoreError> {
            HydratedState::from_parts(
                BTreeMap::new(),
                Default::default(),
                false,
                false,
                self.revision,
            )
        }

        async fn fetch(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _key: &StateKey,
            _revision: i64,
        ) -> Result<StateLookup, CoreError> {
            Ok(None)
        }

        async fn get(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _key: &StateKey,
        ) -> Result<StateLookup, CoreError> {
            Ok(None)
        }

        async fn get_many(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _keys: &[StateKey],
        ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
            Ok(BTreeMap::new())
        }

        async fn list_keys(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _after: Option<&StateKey>,
            _limit: usize,
        ) -> Result<StateKeyPage, CoreError> {
            Ok(StateKeyPage {
                keys: Vec::new(),
                next: None,
            })
        }

        async fn apply(
            &self,
            _context: &NodeContext,
            mutation: StateMutation,
        ) -> Result<StateCommit, CoreError> {
            let revision = 1;
            Ok(StateCommit {
                scope: mutation.scope,
                revision,
                entries: BTreeMap::new(),
            })
        }
    }

    struct MemorySql {
        fail_write: bool,
    }

    fn digest(byte: char) -> String {
        format!("sha256:{}", byte.to_string().repeat(64))
    }

    fn artifact() -> ArtifactRef {
        ArtifactRef {
            schema_version: 1,
            artifact_id: "art_extract".into(),
            scope: ArtifactScope::new("tenant", "namespace").expect("scope"),
            digest: digest('a'),
            byte_size: 1,
            content_type: "application/vnd.apache.parquet".into(),
            format: "parquet".into(),
            schema_fingerprint: digest('b'),
            partitions: ArtifactPartitions {
                count: 1,
                manifest_digest: digest('a'),
            },
            producer: Default::default(),
            retention: Default::default(),
        }
    }

    fn query() -> SqlQueryRequest {
        SqlQueryRequest {
            resource: "warehouse".into(),
            query: "select * from orders".into(),
            parameters: Vec::new(),
            max_rows: 10,
            max_bytes: 10,
            timeout_ms: 100,
            artifact: None,
        }
    }

    fn load() -> SqlLoadRequest {
        SqlLoadRequest {
            batch_key: "batch".into(),
            destination: "orders".into(),
            table: "public.orders".into(),
            fencing_token: 1,
            schema_fingerprint: digest('b'),
            quarantined_rows: 0,
            dead_letter_artifact: None,
            connection_string: None,
        }
    }

    fn request(expected_state_revision: i64) -> EtlCoordinatorRequest {
        EtlCoordinatorRequest {
            state_scope: StateScope::Namespace(NamespaceStateScope {
                namespace: "tenant".into(),
                environment: "test".into(),
                name: "etl".into(),
            }),
            state_key: StateKey::user("checkpoint").expect("key"),
            expected_state_revision,
            state_marker: serde_json::json!({"source": "orders"}),
            query: query(),
            load: load(),
            quality_gate: Some(QualityGate {
                name: "orders".into(),
                action: QualityAction::Warn,
                max_invalid_rows: Some(10),
            }),
            invalid_rows: 0,
            dead_letter_artifact: None,
        }
    }

    #[async_trait]
    impl SqlDataPlanePort for MemorySql {
        async fn query_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlQueryRequest,
        ) -> Result<serde_json::Value, CoreError> {
            Ok(serde_json::json!({"rows": 1}))
        }

        async fn extract_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlQueryRequest,
        ) -> Result<ArtifactRef, CoreError> {
            Ok(artifact())
        }

        async fn begin_load_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlLoadRequest,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn write_load_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlLoadRequest,
            _artifact: ArtifactRef,
        ) -> Result<(), CoreError> {
            if self.fail_write {
                return Err(CoreError::Message {
                    message: "write failed".into(),
                });
            }
            Ok(())
        }

        async fn commit_load_with_context(
            &self,
            _context: &NodeContext,
            request: SqlLoadRequest,
        ) -> Result<LoadReceipt, CoreError> {
            Ok(LoadReceipt {
                batch_key: request.batch_key,
                status: LoadStatus::Committed,
                rows_written: 2,
                bytes_written: 10,
                destination: request.destination,
                schema_fingerprint: request.schema_fingerprint,
                fencing_token: request.fencing_token,
                quarantined_rows: request.quarantined_rows,
                dead_letter_artifact: request.dead_letter_artifact,
            })
        }

        async fn abort_load(&self, _request: SqlLoadRequest) -> Result<(), CoreError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn runs_extract_load_commit_and_marks_the_state() {
        // Arrange
        let coordinator = EtlCoordinator::new(
            Arc::new(MemoryState { revision: 0 }),
            Arc::new(MemorySql { fail_write: false }),
        );

        // Act
        let result = coordinator
            .run(&NodeContext::new(), request(0))
            .await
            .expect("etl run");

        // Assert
        assert_eq!(result.receipt.status, LoadStatus::Committed);
        assert_eq!(result.quality_action, QualityAction::Warn);
        assert_eq!(result.state_revision, 1);
    }

    #[tokio::test]
    async fn rejects_quality_conflicts_and_aborts_failed_writes() {
        // Arrange
        let context = NodeContext::new();
        let fail = EtlCoordinator::new(
            Arc::new(MemoryState { revision: 0 }),
            Arc::new(MemorySql { fail_write: true }),
        );
        let stale = EtlCoordinator::new(
            Arc::new(MemoryState { revision: 2 }),
            Arc::new(MemorySql { fail_write: false }),
        );
        let mut quality_failure = request(0);
        quality_failure.quality_gate.as_mut().expect("gate").action = QualityAction::Fail;
        quality_failure.invalid_rows = 11;
        let mut quarantine = request(0);
        quarantine.quality_gate.as_mut().expect("gate").action = QualityAction::Quarantine;
        quarantine.invalid_rows = 11;

        // Act
        let failed_quality = fail.run(&context, quality_failure).await;
        let missing_dead_letter = fail.run(&context, quarantine).await;
        let failed_write = fail.run(&context, request(0)).await;
        let stale_result = stale.run(&context, request(0)).await;

        // Assert
        assert!(
            failed_quality
                .expect_err("quality gate")
                .to_string()
                .contains("<redacted>")
        );
        assert!(
            missing_dead_letter
                .expect_err("dead letter")
                .to_string()
                .contains("<redacted>")
        );
        assert_eq!(failed_write.expect_err("write").to_string(), "<redacted>");
        assert!(
            stale_result
                .expect_err("revision")
                .to_string()
                .contains("<redacted>")
        );
    }

    #[tokio::test]
    async fn accepts_quarantine_with_a_valid_dead_letter_artifact() {
        // Arrange
        let coordinator = EtlCoordinator::new(
            Arc::new(MemoryState { revision: 0 }),
            Arc::new(MemorySql { fail_write: false }),
        );
        let mut request = request(0);
        request.quality_gate.as_mut().expect("gate").action = QualityAction::Quarantine;
        request
            .quality_gate
            .as_mut()
            .expect("gate")
            .max_invalid_rows = Some(10);
        request.invalid_rows = 11;
        request.dead_letter_artifact = Some(artifact());

        // Act
        let result = coordinator
            .run(&NodeContext::new(), request)
            .await
            .expect("quarantine run");

        // Assert
        assert_eq!(result.quality_action, QualityAction::Quarantine);
        assert_eq!(result.receipt.quarantined_rows, 11);
        assert!(result.receipt.dead_letter_artifact.is_some());
    }
}
