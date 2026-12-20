//! Replay reads and restart preview/creation operations.

use crate::contracts::ports::{
    ExecutionEvent, ExecutionEventPage, ExecutionStore, MAX_REPLAY_PAGE_SIZE,
};
use crate::core_runtime::internal::{
    ControlScope, RestartAsNewSelector, RestartPreview, RestartReceipt,
};
use crate::domain::context::{ExecutionContext, ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::utils::Version;
use crate::domain::workflow::WorkflowDocument;
use crate::engine_core::host::product::FlektorRuntime;
use std::sync::Arc;

pub(crate) struct RuntimeReplayReadHandle {
    store: Option<Arc<dyn ExecutionStore>>,
}

impl RuntimeReplayReadHandle {
    pub(crate) async fn replay_execution(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<ExecutionEvent>, CoreError> {
        replay_execution_from_store(self.store.as_ref(), execution).await
    }
}

async fn replay_execution_from_store(
    store: Option<&Arc<dyn ExecutionStore>>,
    execution: &ExecutionRef,
) -> Result<Vec<ExecutionEvent>, CoreError> {
    let context = NodeContext::new().with_execution(execution, "", &ExecutionContext::default());
    let Some(store) = store else {
        return Ok(Vec::new());
    };
    store.replay_events(&context, execution).await
}

impl FlektorRuntime {
    pub(crate) fn replay_read_handle(&self) -> RuntimeReplayReadHandle {
        RuntimeReplayReadHandle {
            store: self.host.store().cloned(),
        }
    }

    /// Reads all retained execution events in sequence order.
    pub async fn replay_execution(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<ExecutionEvent>, CoreError> {
        replay_execution_from_store(self.host.store(), execution).await
    }

    /// Reads a bounded page of retained events after the optional sequence cursor.
    pub async fn replay_execution_page(
        &self,
        scope: &ControlScope,
        execution: &ExecutionRef,
        after_sequence: Option<u64>,
        limit: usize,
    ) -> Result<ExecutionEventPage, CoreError> {
        let metadata = ExecutionContext {
            namespace: scope.namespace.clone(),
            environment: scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let context = NodeContext::new().with_execution(execution, "", &metadata);
        let Some(store) = self.host().store() else {
            return Ok(ExecutionEventPage {
                events: Vec::new(),
                next_sequence: None,
                available_from: None,
            });
        };
        store
            .replay_events_page(
                &context,
                execution,
                after_sequence,
                limit.clamp(1, MAX_REPLAY_PAGE_SIZE),
            )
            .await
    }

    /// Previews restarting an execution at a selected event sequence.
    pub async fn preview_restart(
        &self,
        scope: &ControlScope,
        execution: &ExecutionRef,
        up_to_sequence: u64,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
    ) -> Result<RestartPreview, CoreError> {
        let metadata = ExecutionContext {
            namespace: scope.namespace.clone(),
            environment: scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let context = NodeContext::new().with_execution(execution, "", &metadata);
        let worker = self
            .worker
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?;
        worker
            .preview_restart(
                &context,
                execution,
                up_to_sequence,
                target_definition,
                target_version,
                None,
            )
            .await
    }

    /// Starts a new execution from a selected point in the prior execution.
    pub async fn restart_as_new(
        &self,
        scope: &ControlScope,
        execution: &ExecutionRef,
        selector: RestartAsNewSelector,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
        reason: impl Into<String>,
    ) -> Result<RestartReceipt, CoreError> {
        let metadata = ExecutionContext {
            namespace: scope.namespace.clone(),
            environment: scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let context = NodeContext::new().with_execution(execution, "", &metadata);
        let worker = self
            .worker
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?;
        worker
            .restart_as_new(
                &context,
                execution,
                selector,
                target_definition,
                target_version,
                reason,
            )
            .await
    }
}
