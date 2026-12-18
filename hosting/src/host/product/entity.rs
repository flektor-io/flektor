//! Entity registration, invocation, and command operations on the facade.

use crate::contracts::entity::CommandReceipt;
use crate::contracts::ports::{EntityDefinitionRegistryPort, EntityHandlerPort};
use crate::core_runtime::internal::{EntityInvocationResult, EntityInvoker};
use crate::domain::context::{
    EntityRef, ExecutionRef, InvocationTarget, NodeContext, ProductScope,
};
use crate::domain::entity::{EntityRegistration, EntityRegistrationDecision, EntityRegistryError};
use crate::domain::error::CoreError;
use crate::domain::utils::Version;
use crate::engine_core::host::host_state::HostLifecycleState;
use crate::engine_core::host::product::{
    FlektorRuntime, install_local_entity_invocation, update_local_entity_invoker,
};
use serde_json::Value;
use std::sync::Arc;

impl FlektorRuntime {
    /// Returns the optional entity definition registry configured for this runtime.
    pub fn entity_registry(&self) -> Option<Arc<dyn EntityDefinitionRegistryPort>> {
        self.entity_registry
            .as_ref()
            .map(|registry| Arc::clone(registry) as Arc<dyn EntityDefinitionRegistryPort>)
    }

    /// Registers a validated entity definition in the configured registry.
    pub async fn register_entity(
        &mut self,
        registration: EntityRegistration,
    ) -> Result<EntityRegistrationDecision, EntityRegistryError> {
        let registry = self
            .entity_registry
            .as_ref()
            .ok_or_else(|| EntityRegistryError::Persistence("ExecutionStore is required".into()))?
            .clone();
        registry.register(registration).await
    }

    /// Looks up an entity definition by scope, identifier, and version.
    pub async fn lookup_entity(
        &mut self,
        scope: &ProductScope,
        entity_id: &str,
        version: &str,
    ) -> Result<Option<EntityRegistration>, EntityRegistryError> {
        let version = version
            .parse::<Version>()
            .map_err(|error| EntityRegistryError::Persistence(error.to_string()))?;
        let registry = self
            .entity_registry
            .as_ref()
            .ok_or_else(|| EntityRegistryError::Persistence("ExecutionStore is required".into()))?
            .clone();
        registry.lookup(scope, entity_id, &version).await
    }

    /// Invokes an entity handler with the supplied execution context and target.
    pub async fn invoke_entity(
        &self,
        context: &NodeContext,
        target: &InvocationTarget,
        input: Value,
        execution: ExecutionRef,
        invocation_id: String,
    ) -> Result<EntityInvocationResult, CoreError> {
        let ports = self.host.ports();
        let invoker = EntityInvoker {
            store: ports.entity_store.as_ref().cloned().ok_or_else(|| {
                CoreError::AdapterNotConfigured {
                    adapter: "EntityStore".into(),
                }
            })?,
            inbox: ports.entity_inbox.as_ref().cloned().ok_or_else(|| {
                CoreError::AdapterNotConfigured {
                    adapter: "EntityInbox".into(),
                }
            })?,
            handler: ports.entity_handler.as_ref().cloned().ok_or_else(|| {
                CoreError::AdapterNotConfigured {
                    adapter: "EntityHandler".into(),
                }
            })?,
        };
        invoker
            .invoke(context, target, input, execution, invocation_id)
            .await
    }

    /// Drains a bounded batch of commands queued for an entity.
    pub async fn drain_entity_commands(
        &self,
        context: &NodeContext,
        entity: &EntityRef,
        worker_id: &str,
        limit: usize,
    ) -> Result<Vec<EntityInvocationResult>, CoreError> {
        let ports = self.host.ports();
        let invoker = EntityInvoker {
            store: ports.entity_store.as_ref().cloned().ok_or_else(|| {
                CoreError::AdapterNotConfigured {
                    adapter: "EntityStore".into(),
                }
            })?,
            inbox: ports.entity_inbox.as_ref().cloned().ok_or_else(|| {
                CoreError::AdapterNotConfigured {
                    adapter: "EntityInbox".into(),
                }
            })?,
            handler: ports.entity_handler.as_ref().cloned().ok_or_else(|| {
                CoreError::AdapterNotConfigured {
                    adapter: "EntityHandler".into(),
                }
            })?,
        };
        invoker
            .command_runner()
            .drain(context, entity, worker_id, limit)
            .await
    }

    /// Reads the receipt for a previously submitted entity command.
    pub async fn entity_command_status(
        &self,
        context: &NodeContext,
        entity: &EntityRef,
        command_id: &str,
    ) -> Result<Option<CommandReceipt>, CoreError> {
        self.host
            .ports()
            .entity_inbox
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "EntityInbox".into(),
            })?
            .lookup(context, entity, command_id)
            .await
    }

    /// Installs an entity handler before this runtime starts serving.
    pub fn set_entity_handler(
        &mut self,
        handler: Arc<dyn EntityHandlerPort>,
    ) -> Result<(), CoreError> {
        if self.host.lifecycle_state() != HostLifecycleState::Built {
            return Err(CoreError::InvalidCommand {
                reason: "entity handlers must be configured before the runtime starts".into(),
            });
        }
        self.host.install_entity_handler_port(handler);
        install_local_entity_invocation(&mut self.host);
        update_local_entity_invoker(&self.host, &self.entity_invoker)?;
        Ok(())
    }
}
