//! Runtime coordination for validated plugin packages.
//!
//! [`PackageRuntime`] binds manifest operators to an invocation runner, applies the configured
//! host ceiling and each operator's payload bound, then routes health and
//! shutdown calls to the selected in-process, sidecar, or Wasm runner. This crate does not select
//! a transport implementation or own package trust; those are supplied by the host and manager.

pub(crate) mod runtime;

pub use runtime::{
    InProcessRunner, InvocationRunner, PackageRuntime, RuntimeError, SidecarRunner,
    SidecarTransport, WasmExecutor, WasmRunner,
};
