//! Cleanup step that the stateless terminal-result monitor runs after delivery or discard.
//!
//! A volatile Host routes the step through its [`VolatileExecutionCleanup`] coordinator, which
//! releases every exclusive in-memory index of the execution. A Host whose stores were replaced
//! (for example by a remote port bridge) has no coordinator and purges through its
//! `ExecutionStore` port only.

use std::sync::Arc;

use crate::contracts::ports::{ExecutionStore, PurgeReport, PurgeScope};
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::internal::VolatileExecutionCleanup;
use crate::domain::context::{ExecutionContext, NodeContext};
use crate::domain::error::CoreError;
use crate::engine_core::internal::{
    ControlScope, ExecutionRef as CoreExecutionRef, FlektorRuntimeReadHandle,
};

pub(super) enum TerminalCleanup {
    #[cfg(any(test, feature = "testing", feature = "protocol"))]
    Volatile(Arc<VolatileExecutionCleanup>),
    Store(Arc<dyn ExecutionStore>),
}

impl TerminalCleanup {
    /// Selects the cleanup path offered by the runtime behind `handle`.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::AdapterNotConfigured`] when the runtime has no execution store.
    pub(super) fn resolve(handle: &FlektorRuntimeReadHandle) -> Result<Self, CoreError> {
        #[cfg(any(test, feature = "testing", feature = "protocol"))]
        if let Some(cleanup) = handle.volatile_cleanup() {
            return Ok(Self::Volatile(cleanup));
        }
        handle
            .execution_store()
            .map(Self::Store)
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "stateless execution cleanup store".into(),
            })
    }

    /// Releases the terminal execution and returns the purge summary with retained obligations.
    ///
    /// # Errors
    ///
    /// Returns the store, state, promise, or scheduler error of the failing release step.
    pub(super) async fn run(
        &self,
        scope: &ControlScope,
        execution: &CoreExecutionRef,
    ) -> Result<PurgeReport, CoreError> {
        let metadata = ExecutionContext {
            namespace: scope.namespace.clone(),
            environment: scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let context =
            NodeContext::new().with_execution(execution, "ephemeral-terminal-cleanup", &metadata);
        match self {
            #[cfg(any(test, feature = "testing", feature = "protocol"))]
            Self::Volatile(cleanup) => cleanup
                .cleanup_execution(&context, scope, execution)
                .await
                .map(|report| report.purge),
            Self::Store(store) => {
                store
                    .purge_execution(&context, execution, PurgeScope::Everything)
                    .await
            }
        }
    }
}
