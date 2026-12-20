use crate::host_support::data_plane::{ChangePosition, ConsumerLease, ConsumerLeaseStore};
use crate::host_support::ports::DATA_PLANE_ERRORS;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{
    StateHydration, StateKey, StateMutation, StateOperation, StateScope,
};
use flektor_contracts::ports::StateStorePort;
use flektor_runtime::adapters::service::cdc::{
    CdcControlAction, CdcControlRequest, CdcControlResponse,
};
use std::sync::Arc;

pub struct CdcStateCoordinator {
    state: Arc<dyn StateStorePort>,
    leases: ConsumerLeaseStore,
}

pub struct CdcStateRef<'a> {
    pub context: &'a NodeContext,
    pub scope: StateScope,
    pub key: StateKey,
    pub expected_revision: i64,
}

impl CdcStateCoordinator {
    pub fn new(state: Arc<dyn StateStorePort>, leases: ConsumerLeaseStore) -> Self {
        Self { state, leases }
    }

    pub async fn acquire(
        &self,
        state: CdcStateRef<'_>,
        pipeline_id: &str,
        shards: &[&str],
        owner: &str,
    ) -> Result<(Vec<ConsumerLease>, i64), CoreError> {
        let CdcStateRef {
            context,
            scope: state_scope,
            key: state_key,
            expected_revision: expected_state_revision,
        } = state;
        let hydrated = self
            .state
            .load_state(context, &state_scope, StateHydration::Eager)
            .await?;
        if let Some(value) = hydrated.get_loaded(&state_key).map(|entry| &entry.value) {
            let persisted = value
                .get("epochs")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|entry| {
                    Some(ConsumerLease {
                        pipeline_id: pipeline_id.to_owned(),
                        shard: entry.get("shard")?.as_str()?.to_owned(),
                        owner: entry
                            .get("owner")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or(owner)
                            .to_owned(),
                        epoch: entry.get("epoch")?.as_i64()?,
                        checkpoint: entry
                            .get("checkpoint")
                            .cloned()
                            .and_then(|value| serde_json::from_value(value).ok()),
                    })
                })
                .collect::<Vec<_>>();
            if !persisted.is_empty() {
                self.leases.restore_leases(&persisted)?;
            }
        }
        let leases = self.leases.acquire_many(pipeline_id, shards, owner)?;
        let epochs = leases
            .iter()
            .map(|lease| {
                serde_json::json!({
                    "shard": lease.shard,
                    "epoch": lease.epoch,
                    "owner": lease.owner,
                    "checkpoint": lease.checkpoint,
                })
            })
            .collect::<Vec<_>>();
        let commit = self
            .state
            .apply(
                context,
                StateMutation {
                    scope: state_scope,
                    operations: vec![StateOperation::Set {
                        key: state_key,
                        value: serde_json::json!({
                            "pipelineId": pipeline_id,
                            "owner": owner,
                            "epochs": epochs,
                        }),
                        expected_revision: Some(expected_state_revision),
                    }],
                    fencing_token: None,
                },
            )
            .await;
        match commit {
            Ok(commit) => Ok((leases, commit.revision)),
            Err(error) => {
                for lease in &leases {
                    let _ = self.leases.release(lease);
                }
                Err(error)
            }
        }
    }

    pub async fn checkpoint(
        &self,
        state: CdcStateRef<'_>,
        lease: &ConsumerLease,
        checkpoint: ChangePosition,
        sink_confirmed: bool,
    ) -> Result<i64, CoreError> {
        let CdcStateRef {
            context,
            scope: state_scope,
            key: state_key,
            expected_revision: expected_state_revision,
        } = state;
        if !sink_confirmed {
            return Err(DATA_PLANE_ERRORS.classified(
                "STAGING_NOT_FOUND",
                "CDC checkpoint requires a confirmed sink/load",
                true,
                false,
            ));
        }
        let commit = self
            .state
            .apply(
                context,
                StateMutation {
                    scope: state_scope,
                    operations: vec![StateOperation::Set {
                        key: state_key,
                        value: serde_json::json!({
                            "pipelineId": lease.pipeline_id,
                            "shard": lease.shard,
                            "epoch": lease.epoch,
                            "checkpoint": checkpoint,
                        }),
                        expected_revision: Some(expected_state_revision),
                    }],
                    fencing_token: None,
                },
            )
            .await?;
        self.leases.checkpoint(lease, checkpoint)?;
        Ok(commit.revision)
    }

    pub async fn control(
        &self,
        state: CdcStateRef<'_>,
        request: CdcControlRequest,
    ) -> Result<CdcControlResponse, CoreError> {
        request.validate().map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
        let lease = self
            .leases
            .current(&request.pipeline_id, &request.shard)
            .ok_or_else(|| {
                DATA_PLANE_ERRORS.classified(
                    "SHARD_UNASSIGNED",
                    "consumer lease is missing",
                    false,
                    true,
                )
            })?;
        if lease.epoch != request.epoch {
            return Err(DATA_PLANE_ERRORS.classified(
                "EPOCH_FENCED",
                "consumer epoch is no longer current",
                false,
                true,
            ));
        }
        if matches!(request.action, CdcControlAction::Checkpoint) {
            let checkpoint = request
                .checkpoint
                .as_ref()
                .map(ChangePosition::from_cdc)
                .transpose()?
                .ok_or_else(|| CoreError::Message {
                    message: "checkpoint is required".into(),
                })?;
            let _revision = self
                .checkpoint(state, &lease, checkpoint.clone(), true)
                .await?;
            return Ok(CdcControlResponse::accepted(
                request.epoch,
                Some(checkpoint.to_cdc()),
            ));
        }
        let lifecycle = match request.action {
            CdcControlAction::Suspend => "suspended",
            CdcControlAction::Wake | CdcControlAction::Reconnect => "active",
            CdcControlAction::Cancel => "cancelled",
            CdcControlAction::Checkpoint => unreachable!("checkpoint handled above"),
        };
        let CdcStateRef {
            context,
            scope: state_scope,
            key: state_key,
            expected_revision: expected_state_revision,
        } = state;
        self.state
            .apply(
                context,
                StateMutation {
                    scope: state_scope,
                    operations: vec![StateOperation::Set {
                        key: state_key,
                        value: serde_json::json!({
                            "pipelineId": request.pipeline_id,
                            "shard": request.shard,
                            "owner": lease.owner,
                            "epoch": lease.epoch,
                            "lifecycle": lifecycle,
                            "checkpoint": lease.checkpoint,
                        }),
                        expected_revision: Some(expected_state_revision),
                    }],
                    fencing_token: None,
                },
            )
            .await?;
        if matches!(request.action, CdcControlAction::Cancel) {
            self.leases.release(&lease)?;
        }
        Ok(CdcControlResponse::accepted(
            request.epoch,
            lease.checkpoint.as_ref().map(ChangePosition::to_cdc),
        ))
    }
}

#[cfg(test)]
pub(crate) use tests::MemoryState as TestMemoryState;

#[cfg(test)]
mod tests {
    use crate::host_support::data_plane::cdc::coordinator::{CdcStateCoordinator, CdcStateRef};
    use crate::host_support::data_plane::{ChangePosition, ConsumerLeaseStore};
    use async_trait::async_trait;
    use chrono::Utc;
    use flektor_contracts::domain::context::NodeContext;
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::domain::state::{
        HydratedState, NamespaceStateScope, StateCommit, StateEntry, StateHydration, StateKey,
        StateKeyPage, StateLookup, StateMutation, StateOperation, StateScope,
    };
    use flektor_contracts::ports::StateStorePort;
    use flektor_runtime::adapters::service::cdc::{
        CdcControlAction, CdcControlRequest, CdcPosition,
    };
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    pub(crate) struct MemoryState {
        key: Mutex<Option<StateKey>>,
        entry: Mutex<Option<StateEntry>>,
    }

    #[async_trait]
    impl StateStorePort for MemoryState {
        async fn load_state(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _hydration: StateHydration,
        ) -> Result<HydratedState, CoreError> {
            let mut values = BTreeMap::new();
            if let (Some(key), Some(entry)) = (
                self.key.lock().expect("key").clone(),
                self.entry.lock().expect("entry").clone(),
            ) {
                values.insert(key, entry);
            }
            let revision = values
                .values()
                .map(|entry| entry.revision)
                .max()
                .unwrap_or(0);
            HydratedState::from_parts(values, BTreeSet::new(), false, false, revision)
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
            Ok(self.entry.lock().expect("entry").clone())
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
            let StateOperation::Set {
                key,
                value,
                expected_revision,
            } = mutation
                .operations
                .into_iter()
                .next()
                .ok_or_else(|| CoreError::Message {
                    message: "state mutation requires an operation".into(),
                })?
            else {
                return Err(CoreError::Message {
                    message: "test store supports SET only".into(),
                });
            };
            let current_revision = self
                .entry
                .lock()
                .expect("entry")
                .as_ref()
                .map_or(0, |entry| entry.revision);
            if expected_revision.is_some_and(|expected| expected != current_revision) {
                return Err(CoreError::ExecutionConflict);
            }
            let next = StateEntry {
                value,
                revision: current_revision + 1,
                updated_at: Utc::now(),
            };
            *self.key.lock().expect("key") = Some(key.clone());
            *self.entry.lock().expect("entry") = Some(next.clone());
            Ok(StateCommit {
                scope: mutation.scope,
                revision: next.revision,
                entries: [(key, next)].into_iter().collect(),
            })
        }
    }

    fn state_ref<'a>(context: &'a NodeContext, revision: i64) -> CdcStateRef<'a> {
        CdcStateRef {
            context,
            scope: StateScope::Namespace(NamespaceStateScope {
                namespace: "tenant".into(),
                environment: "test".into(),
                name: "data-plane".into(),
            }),
            key: StateKey::user("cdc").expect("key"),
            expected_revision: revision,
        }
    }

    fn position() -> ChangePosition {
        ChangePosition {
            source_id: "orders".into(),
            shard: "0".into(),
            offset: vec![1],
            source_version: "v1".into(),
        }
    }

    fn control(
        action: CdcControlAction,
        epoch: i64,
        checkpoint: Option<CdcPosition>,
    ) -> CdcControlRequest {
        CdcControlRequest {
            subscription_id: "subscription".into(),
            pipeline_id: "orders".into(),
            shard: "0".into(),
            epoch,
            action,
            checkpoint,
        }
    }

    #[tokio::test]
    async fn coordinates_acquisition_checkpoint_lifecycle_and_restore() {
        // Arrange
        let context = NodeContext::new();
        let state = Arc::new(MemoryState::default());
        let coordinator = CdcStateCoordinator::new(state.clone(), ConsumerLeaseStore::new());
        let (leases, revision) = coordinator
            .acquire(state_ref(&context, 0), "orders", &["0"], "worker-a")
            .await
            .expect("acquire");
        let lease = leases[0].clone();

        // Act
        let staging = coordinator
            .checkpoint(state_ref(&context, revision), &lease, position(), false)
            .await;
        let revision = coordinator
            .checkpoint(state_ref(&context, revision), &lease, position(), true)
            .await
            .expect("checkpoint");
        let suspended = coordinator
            .control(
                state_ref(&context, revision),
                control(CdcControlAction::Suspend, 1, None),
            )
            .await
            .expect("suspend");
        *state.entry.lock().expect("entry") = Some(StateEntry {
            value: serde_json::json!({
                "epochs": [{"shard": "0", "epoch": 1, "owner": "worker-a", "checkpoint": position()}]
            }),
            revision: revision + 1,
            updated_at: Utc::now(),
        });
        let restored = CdcStateCoordinator::new(state.clone(), ConsumerLeaseStore::new())
            .acquire(
                state_ref(&context, revision + 1),
                "orders",
                &["0"],
                "worker-b",
            )
            .await
            .expect("restore and acquire");

        // Assert
        assert_eq!(
            staging.expect_err("sink confirmation").to_string(),
            "<redacted>"
        );
        assert_eq!(suspended.epoch, 1);
        assert_eq!(restored.0[0].epoch, 2);
        assert!(restored.0[0].checkpoint.is_some());
    }

    #[tokio::test]
    async fn controls_reconnect_checkpoint_cancel_and_fencing_errors() {
        // Arrange
        let context = NodeContext::new();
        let state = Arc::new(MemoryState::default());
        let coordinator = CdcStateCoordinator::new(state, ConsumerLeaseStore::new());
        let (leases, mut revision) = coordinator
            .acquire(state_ref(&context, 0), "orders", &["0"], "worker-a")
            .await
            .expect("acquire");
        let _lease = leases[0].clone();
        let checkpoint = position().to_cdc();

        // Act
        let reconnect = coordinator
            .control(
                state_ref(&context, revision),
                control(CdcControlAction::Reconnect, 1, None),
            )
            .await
            .expect("reconnect");
        revision += 1;
        let fenced = coordinator
            .control(
                state_ref(&context, revision),
                control(CdcControlAction::Wake, 2, None),
            )
            .await;
        let checkpoint_response = coordinator
            .control(
                state_ref(&context, revision),
                control(CdcControlAction::Checkpoint, 1, Some(checkpoint)),
            )
            .await
            .expect("checkpoint");
        revision += 1;
        let cancelled = coordinator
            .control(
                state_ref(&context, revision),
                control(CdcControlAction::Cancel, 1, None),
            )
            .await
            .expect("cancel");
        let missing = coordinator
            .control(
                state_ref(&context, revision + 1),
                control(CdcControlAction::Wake, 1, None),
            )
            .await;

        // Assert
        assert!(reconnect.accepted);
        assert!(checkpoint_response.checkpoint.is_some());
        assert!(cancelled.accepted);
        assert!(
            fenced
                .expect_err("epoch")
                .to_string()
                .contains("<redacted>")
        );
        assert!(
            missing
                .expect_err("missing lease")
                .to_string()
                .contains("<redacted>")
        );
        assert!(coordinator.leases.current("orders", "0").is_none());
    }
}
