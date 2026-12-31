//! Built-in workflow operators, schemas, and executor registration.
//!
//! Operator definitions and validation metadata live here; execution is
//! dispatched through application- and runtime-owned registries.

mod catalog;
mod config;
mod descriptors;
mod dsl_schema;
mod executors;
pub mod helpers;
mod registry;
pub mod schema;

pub use catalog::OperatorCatalog;
pub use config::{
    AssertConfig, DelayConfig, EndConfig, MappingConfig, PatchConfig, SetConfig, WaitEventConfig,
    WorkflowCallConfig,
};
pub use descriptors::DescriptorBuilder;
pub use executors::{
    Assert, Custom, CustomRunFn, CustomValidateFn, Delay, End, EntityCall, Log, Mapping, Patch,
    Set, State, WaitEvent, WorkflowCall,
};
pub use helpers::OperatorInput;
pub use registry::BuiltinOperators;
pub use schema::OperatorSchemaBuilder;
