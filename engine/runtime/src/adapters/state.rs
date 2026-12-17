//! Public state persistence contracts and the domain values required to implement them.

pub use crate::contracts::ports::StateStorePort;
pub use crate::domain::context::{EntityRef, ExecutionRef, NodeContext};
pub use crate::domain::error::CoreError;
pub use crate::domain::state::{
    FencingToken, HydratedState, NamespaceStateScope, StateCommit, StateDiff, StateEntry,
    StateFetchRequest, StateHydration, StateKey, StateKeyPage, StateLookup, StateMutation,
    StateNamespace, StateOperation, StateScope, StateScopeSelector, WorkflowStateScope,
};
pub use crate::domain::utils::JsonMap;
pub use serde_json::Value;
