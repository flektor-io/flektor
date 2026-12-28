//! Operator metadata, permissions, and invocation facade.

mod sealed {
    pub trait DynOperatorSealed {}
    pub trait FlektorRuntimeOperatorsSealed {}
}

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use flektor_contracts::host::HostLifecycleState;
use flektor_host::host::FlektorRuntime;
#[cfg(feature = "plugins")]
use flektor_sdk::plugins::api;
#[cfg(feature = "plugins")]
use flektor_sdk::plugins::api::{
    BackendDescriptor, ConnectorOperatorDefinition, ConnectorPackage, ConnectorPackageManifest,
    StaticConnectorPackage,
};
use futures::future::BoxFuture;
use sealed::{DynOperatorSealed, FlektorRuntimeOperatorsSealed};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use sha2::{Digest, Sha256};

use flektor_contracts::ports::{EffectDeclaration, EffectVariant};
use flektor_runtime::composition::internal::{
    CoreError, Error, JsonMap, NodeContext, NodeDefinition, NodeFactory, NodeOperator, NodeRuntime,
    Operation, OperatorDescriptor, OperatorRegistration, ResolvedInput, RunOutcome,
    RuntimeCapabilitySet, RuntimePortSet,
};

include!("permissions.rs");
include!("manifest.rs");
include!("descriptor.rs");

#[cfg(test)]
mod tests;
