use crate::adapters::StateStorePort;
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::{
    StateEntry, StateHydration, StateKey, StateMutation, StateNamespace, StateOperation,
    StateScope, StateTouched,
};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// Runs the state mutation contract against an adapter using isolated execution scopes.
struct StateStoreConformance<'store> {
    store: &'store dyn StateStorePort,
    context: NodeContext,
}

impl<'store> StateStoreConformance<'store> {
    fn new(store: &'store dyn StateStorePort) -> Self {
        Self {
            store,
            context: NodeContext::new(),
        }
    }

    async fn run(&self) {
        let first_scope = StateScope::Execution(
            ExecutionRef::new("state-conformance-first", "run-0").expect("valid execution"),
        );
        let second_scope = StateScope::Execution(
            ExecutionRef::new("state-conformance-second", "run-0").expect("valid execution"),
        );
        let user_key = StateKey::user("data").expect("valid user key");
        let extension_key =
            StateKey::extension("conformance", "data").expect("valid extension key");

        self.apply(
            &first_scope,
            vec![
                StateOperation::Set {
                    key: user_key.clone(),
                    value: json!({"scope": "first"}),
                    expected_revision: Some(0),
                },
                StateOperation::Set {
                    key: extension_key.clone(),
                    value: json!({"extension": true}),
                    expected_revision: Some(0),
                },
            ],
        )
        .await;
        self.apply(
            &second_scope,
            vec![StateOperation::Set {
                key: user_key.clone(),
                value: json!({"scope": "second"}),
                expected_revision: Some(0),
            }],
        )
        .await;

        let stale_set = self
            .apply_result(
                &first_scope,
                vec![StateOperation::Set {
                    key: user_key.clone(),
                    value: json!({"scope": "stale"}),
                    expected_revision: Some(0),
                }],
            )
            .await;
        assert!(matches!(stale_set, Err(CoreError::ExecutionConflict)));
        let stale_patch = self
            .apply_result(
                &first_scope,
                vec![StateOperation::Patch {
                    key: user_key.clone(),
                    patch: Map::from_iter([("stale".into(), Value::Bool(true))]),
                    expected_revision: Some(0),
                }],
            )
            .await;
        assert!(matches!(stale_patch, Err(CoreError::ExecutionConflict)));
        let stale_clear = self
            .apply_result(
                &first_scope,
                vec![StateOperation::Clear {
                    key: user_key.clone(),
                    expected_revision: Some(0),
                }],
            )
            .await;
        assert!(matches!(stale_clear, Err(CoreError::ExecutionConflict)));

        let first_atomic_key = StateKey::user("atomic-first").expect("valid first key");
        let second_atomic_key = StateKey::user("atomic-second").expect("valid second key");
        let failed_batch = self
            .apply_result(
                &first_scope,
                vec![
                    StateOperation::Set {
                        key: first_atomic_key.clone(),
                        value: json!(1),
                        expected_revision: None,
                    },
                    StateOperation::Set {
                        key: second_atomic_key,
                        value: json!(2),
                        expected_revision: Some(99),
                    },
                ],
            )
            .await;
        assert!(matches!(failed_batch, Err(CoreError::ExecutionConflict)));
        assert!(self.entry(&first_scope, &first_atomic_key).await.is_none());

        let later_key = StateKey::user("after-clear-all").expect("valid later key");
        self.apply(
            &first_scope,
            vec![
                StateOperation::ClearAll {
                    namespace: StateNamespace::User,
                },
                StateOperation::Set {
                    key: later_key.clone(),
                    value: json!({"ordered": true}),
                    expected_revision: Some(0),
                },
            ],
        )
        .await;

        assert!(self.entry(&first_scope, &user_key).await.is_none());
        assert!(self.entry(&second_scope, &user_key).await.is_some());
        assert!(self.entry(&first_scope, &extension_key).await.is_some());
        assert_eq!(
            self.entry(&first_scope, &later_key)
                .await
                .expect("later write remains")
                .value,
            json!({"ordered": true})
        );
        self.touched_contract().await;
    }

    async fn touched_contract(&self) {
        let full_scope = StateScope::Execution(
            ExecutionRef::new("state-conformance-full", "run-0").expect("valid execution"),
        );
        let touched_scope = StateScope::Execution(
            ExecutionRef::new("state-conformance-touched", "run-0").expect("valid execution"),
        );
        let first = StateKey::user("touched-first").expect("valid key");
        let second = StateKey::user("touched-second").expect("valid key");
        let extension = StateKey::extension("conformance", "touched").expect("valid key");
        let set = |key: &StateKey, value: Value| StateOperation::Set {
            key: key.clone(),
            value,
            expected_revision: None,
        };
        let history = vec![
            vec![
                set(&first, json!({"n": 1})),
                set(&second, json!({"n": 2})),
                set(&extension, json!({"n": 3})),
            ],
            vec![
                StateOperation::Patch {
                    key: first.clone(),
                    patch: Map::from_iter([("patched".into(), Value::Bool(true))]),
                    expected_revision: None,
                },
                StateOperation::Clear {
                    key: second.clone(),
                    expected_revision: None,
                },
            ],
            vec![
                StateOperation::ClearAll {
                    namespace: StateNamespace::User,
                },
                set(&second, json!({"n": 4})),
            ],
        ];

        for operations in history {
            let commit = self
                .store
                .apply(
                    &self.context,
                    StateMutation {
                        scope: full_scope.clone(),
                        operations: operations.clone(),
                        fencing_token: None,
                    },
                )
                .await
                .expect("full mutation succeeds");
            let touched = self
                .store
                .apply_touched(
                    &self.context,
                    StateMutation {
                        scope: touched_scope.clone(),
                        operations: operations.clone(),
                        fencing_token: None,
                    },
                )
                .await
                .expect("touched mutation succeeds");
            let projected = StateTouched::from_commit(&operations, commit);

            assert_eq!(touched.revision, projected.revision);
            assert_eq!(
                Self::values(&touched.written),
                Self::values(&projected.written)
            );
            assert_eq!(touched.removed, projected.removed);
            assert_eq!(touched.cleared_namespaces, projected.cleared_namespaces);
            assert_eq!(
                self.stored(&touched_scope).await,
                self.stored(&full_scope).await
            );
        }

        let stale = self
            .store
            .apply_touched(
                &self.context,
                StateMutation {
                    scope: touched_scope.clone(),
                    operations: vec![
                        set(&first, json!("unpublished")),
                        StateOperation::Set {
                            key: second.clone(),
                            value: json!("stale"),
                            expected_revision: Some(99),
                        },
                    ],
                    fencing_token: None,
                },
            )
            .await;
        assert!(matches!(stale, Err(CoreError::ExecutionConflict)));
        assert!(self.entry(&touched_scope, &first).await.is_none());
    }

    fn values(entries: &BTreeMap<StateKey, StateEntry>) -> BTreeMap<StateKey, (Value, i64)> {
        entries
            .iter()
            .map(|(key, entry)| (key.clone(), (entry.value.clone(), entry.revision)))
            .collect()
    }

    async fn stored(&self, scope: &StateScope) -> BTreeMap<StateKey, (Value, i64)> {
        let state = self
            .store
            .load_state(&self.context, scope, StateHydration::Eager)
            .await
            .expect("state conformance load succeeds");
        Self::values(state.values())
    }

    async fn apply(&self, scope: &StateScope, operations: Vec<StateOperation>) {
        self.apply_result(scope, operations)
            .await
            .expect("state conformance mutation succeeds");
    }

    async fn apply_result(
        &self,
        scope: &StateScope,
        operations: Vec<StateOperation>,
    ) -> Result<(), CoreError> {
        self.store
            .apply(
                &self.context,
                StateMutation {
                    scope: scope.clone(),
                    operations,
                    fencing_token: None,
                },
            )
            .await
            .map(|_| ())
    }

    async fn entry(&self, scope: &StateScope, key: &StateKey) -> Option<StateEntry> {
        self.store
            .get(&self.context, scope, key)
            .await
            .expect("state conformance lookup succeeds")
    }
}

/// Verifies the state mutation contract against a fresh adapter instance.
pub async fn assert_state_store_conformance(store: &dyn StateStorePort) {
    StateStoreConformance::new(store).run().await;
}

#[cfg(test)]
mod tests;
