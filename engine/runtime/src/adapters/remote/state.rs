//! Remote state and flow-control port implementations.

use crate::adapters::remote::RemoteFlowControlStore;
use crate::adapters::remote::wire::{
    decode_state_entries, decode_state_lookup, from_value, hydration_wire, invoke, invoke_unit,
    mutation_wire, scope_wire, serialize_error,
};

use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{
    FlowControlAdmission, FlowControlAdmissionRequest, FlowControlLease, FlowControlStorePort,
    StateStorePort,
};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::{
    HydratedState, StateCommit, StateDiff, StateEntry, StateHydration, StateKey, StateKeyPage,
    StateLookup, StateMutation, StateScope,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

pub struct RemoteStateStore {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteStateStore {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl StateStorePort for RemoteStateStore {
    async fn load_state(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        hydration: StateHydration,
    ) -> Result<HydratedState, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "stateStore",
            "loadState",
            json!([scope_wire(scope), hydration_wire(hydration)]),
        )
        .await?;
        let entries = decode_state_entries(
            &value.get("entries").cloned().unwrap_or(Value::Null),
            context,
        )?;
        let values = entries.into_iter().collect::<BTreeMap<_, _>>();
        let keys = values.keys().cloned().collect();
        HydratedState::from_parts(
            values,
            keys,
            false,
            false,
            value
                .get("revision")
                .and_then(Value::as_i64)
                .unwrap_or_default(),
        )
    }

    async fn fetch(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        revision: i64,
    ) -> Result<StateLookup, CoreError> {
        invoke(
            &self.transport,
            context,
            "stateStore",
            "fetch",
            json!([scope_wire(scope), key.to_string(), revision]),
        )
        .await
        .and_then(|value| decode_state_lookup(&value, context))
    }

    async fn get(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
    ) -> Result<StateLookup, CoreError> {
        invoke(
            &self.transport,
            context,
            "stateStore",
            "get",
            json!([scope_wire(scope), key.to_string()]),
        )
        .await
        .and_then(|value| decode_state_lookup(&value, context))
    }

    async fn diff(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        candidate: &Value,
    ) -> Result<StateDiff, CoreError> {
        invoke(
            &self.transport,
            context,
            "stateStore",
            "diff",
            json!([scope_wire(scope), key.to_string(), candidate]),
        )
        .await
        .and_then(from_value)
    }

    async fn get_many(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        let values = invoke(
            &self.transport,
            context,
            "stateStore",
            "getMany",
            json!([
                scope_wire(scope),
                keys.iter().map(ToString::to_string).collect::<Vec<_>>()
            ]),
        )
        .await?;
        Ok(decode_state_entries(&values, context)?
            .into_iter()
            .collect())
    }

    async fn list_keys(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        after: Option<&StateKey>,
        limit: usize,
    ) -> Result<StateKeyPage, CoreError> {
        invoke(
            &self.transport,
            context,
            "stateStore",
            "listKeys",
            json!([scope_wire(scope), after.map(ToString::to_string), limit]),
        )
        .await
        .and_then(from_value)
    }

    async fn apply(
        &self,
        context: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateCommit, CoreError> {
        let scope = mutation.scope.clone();
        invoke_unit(
            &self.transport,
            context,
            "stateStore",
            "apply",
            json!([mutation_wire(&mutation)]),
        )
        .await?;
        let state = self
            .load_state(context, &scope, StateHydration::Eager)
            .await?;
        Ok(StateCommit {
            scope,
            revision: state.revision(),
            entries: state.values().clone(),
        })
    }
}

#[async_trait]
impl FlowControlStorePort for RemoteFlowControlStore {
    async fn admit(
        &self,
        context: &NodeContext,
        request: FlowControlAdmissionRequest,
    ) -> Result<FlowControlAdmission, CoreError> {
        invoke(
            &self.transport,
            context,
            "flowControlStore",
            "admit",
            serde_json::to_value(request).map_err(serialize_error)?,
        )
        .await
        .and_then(from_value)
    }

    async fn release(
        &self,
        context: &NodeContext,
        lease: FlowControlLease,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "flowControlStore",
            "release",
            serde_json::to_value(lease).map_err(serialize_error)?,
        )
        .await
    }

    async fn confirm(
        &self,
        context: &NodeContext,
        lease: FlowControlLease,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "flowControlStore",
            "confirm",
            serde_json::to_value(lease).map_err(serialize_error)?,
        )
        .await
    }

    async fn release_execution(
        &self,
        context: &NodeContext,
        execution: ExecutionRef,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "flowControlStore",
            "releaseExecution",
            serde_json::to_value(execution).map_err(serialize_error)?,
        )
        .await
    }

    async fn flush_debounce(
        &self,
        context: &NodeContext,
        token: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<FlowControlAdmission>, CoreError> {
        invoke(
            &self.transport,
            context,
            "flowControlStore",
            "flushDebounce",
            json!({"token": token, "now": now}),
        )
        .await
        .and_then(from_value)
    }
}
