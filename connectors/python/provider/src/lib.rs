#![allow(unexpected_cfgs)]

extern crate self as provider_python;

pub use flektor_python::{config, contract, definition};

mod provider;
mod registry;
pub mod wasm;

pub use config::PythonConfig;
pub use contract::{PythonInfrastructure, PythonInvocationContext, PythonRequest, PythonResponse};
pub use definition::{CAPABILITY, KIND, OWNER, PythonConnector};
pub use provider::PythonProvider;
pub use registry::{
    FunctionLimits, FunctionRegistration, PythonFunctionRegistry, PythonProviderProfile,
    RegisteredFunction,
};
pub use wasm::{ModuleCache, WasmError, WasmInstancePool, WasmLimits};
