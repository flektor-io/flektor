use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::state::{
    HydratedState, StateCommit, StateDiff, StateEntry, StateHydration, StateKey, StateKeyPage,
    StateLookup, StateMutation, StateScope, StateTouched,
};
use async_trait::async_trait;
use std::collections::BTreeMap;
#[async_trait]
/// Persistence contract for scoped workflow state with revision-aware mutations.
pub trait StateStorePort: Send + Sync {
    /// Loads state required by an execution using the requested hydration policy.
    async fn load_state(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        hydration: StateHydration,
    ) -> Result<HydratedState, CoreError>;

    /// Fetches a historical value at a specific state revision.
    async fn fetch(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        revision: i64,
    ) -> Result<StateLookup, CoreError>;

    /// Reads the current value and revision for a scoped state key.
    async fn get(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
    ) -> Result<StateLookup, CoreError>;

    /// Computes whether a candidate value differs from the current state.
    async fn diff(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        candidate: &serde_json::Value,
    ) -> Result<StateDiff, CoreError> {
        let current = self.get(ctx, scope, key).await?;
        Ok(StateDiff {
            changed: current
                .as_ref()
                .is_none_or(|entry| entry.value != *candidate),
            previous: current.as_ref().map(|entry| entry.value.clone()),
            revision: current.as_ref().map_or(0, |entry| entry.revision),
        })
    }

    /// Reads multiple keys from one state scope.
    async fn get_many(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError>;

    /// Lists a bounded page of keys after an optional cursor key.
    async fn list_keys(
        &self,
        ctx: &NodeContext,
        scope: &StateScope,
        after: Option<&StateKey>,
        limit: usize,
    ) -> Result<StateKeyPage, CoreError>;

    /// Applies a mutation atomically, preserving operation order and isolating its effects to the
    /// requested scope. A failed operation leaves the store unchanged; revision preconditions use
    /// compare-and-set semantics.
    async fn apply(
        &self,
        ctx: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateCommit, CoreError>;

    /// Applies a mutation exactly like [`apply`](Self::apply) and returns only the entries it
    /// wrote or removed. Atomicity, compare-and-set behavior, revision numbering and errors match
    /// `apply`. The default projects the full commit; stores that can skip reading the rest of
    /// the scope override it so the cost does not depend on the scope size.
    #[doc(hidden)]
    async fn apply_touched(
        &self,
        ctx: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateTouched, CoreError> {
        let operations = mutation.operations.clone();
        let commit = self.apply(ctx, mutation).await?;
        Ok(StateTouched::from_commit(&operations, commit))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use crate::ports::state::{
        BTreeMap, CoreError, HydratedState, NodeContext, StateCommit, StateEntry, StateHydration,
        StateKey, StateKeyPage, StateLookup, StateMutation, StateScope, StateStorePort,
    };
    use async_trait::async_trait;
    use std::slice::from_ref as SliceFromRef;

    struct VolatileStateStore;

    #[async_trait]
    impl StateStorePort for VolatileStateStore {
        async fn load_state(
            &self,
            _ctx: &NodeContext,
            _scope: &StateScope,
            _hydration: StateHydration,
        ) -> Result<HydratedState, CoreError> {
            Err(CoreError::Message {
                message: "load not configured".into(),
            })
        }

        async fn fetch(
            &self,
            _ctx: &NodeContext,
            _scope: &StateScope,
            _key: &StateKey,
            _revision: i64,
        ) -> Result<StateLookup, CoreError> {
            Err(CoreError::Message {
                message: "fetch not configured".into(),
            })
        }

        async fn get(
            &self,
            _ctx: &NodeContext,
            _scope: &StateScope,
            _key: &StateKey,
        ) -> Result<StateLookup, CoreError> {
            Ok(None)
        }

        async fn get_many(
            &self,
            _ctx: &NodeContext,
            _scope: &StateScope,
            _keys: &[StateKey],
        ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
            Err(CoreError::Message {
                message: "get_many not configured".into(),
            })
        }

        async fn list_keys(
            &self,
            _ctx: &NodeContext,
            _scope: &StateScope,
            _after: Option<&StateKey>,
            _limit: usize,
        ) -> Result<StateKeyPage, CoreError> {
            Err(CoreError::Message {
                message: "list not configured".into(),
            })
        }

        async fn apply(
            &self,
            _ctx: &NodeContext,
            _mutation: StateMutation,
        ) -> Result<StateCommit, CoreError> {
            Err(CoreError::Message {
                message: "apply not configured".into(),
            })
        }
    }

    #[tokio::test]
    async fn default_diff_compares_the_current_value_and_revision() {
        // Arrange
        let store = VolatileStateStore;
        let context = NodeContext::new();
        let scope =
            StateScope::Execution(ExecutionRef::new("execution", "run").expect("execution"));
        let key = StateKey::user("name").expect("key");

        // Act
        let diff = store
            .diff(&context, &scope, &key, &serde_json::json!("value"))
            .await
            .expect("diff");
        let load = store
            .load_state(&context, &scope, StateHydration::Eager)
            .await;
        let fetch = store.fetch(&context, &scope, &key, 0).await;
        let many = store.get_many(&context, &scope, SliceFromRef(&key)).await;
        let listed = store.list_keys(&context, &scope, None, 1).await;
        let applied = store
            .apply(
                &context,
                StateMutation {
                    scope: scope.clone(),
                    operations: Vec::new(),
                    fencing_token: None,
                },
            )
            .await;

        // Assert
        assert!(diff.changed);
        assert_eq!(diff.previous, None);
        assert_eq!(diff.revision, 0);
        assert!(load.is_err());
        assert!(fetch.is_err());
        assert!(many.is_err());
        assert!(listed.is_err());
        assert!(applied.is_err());
    }
}
