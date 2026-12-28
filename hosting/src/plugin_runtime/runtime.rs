use async_trait::async_trait;
use flektor_plugin_sdk::{
    ConnectorError, ConnectorPackage, Invocation, OpaqueBackend, OperatorError, OperatorHandler,
    OperatorOutput, PayloadBounds,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("operator `<redacted>` is not registered")]
    OperatorNotRegistered(String),
    #[error("operator package is invalid: <redacted>")]
    InvalidPackage(#[from] ConnectorError),
    #[error("operator invocation failed: <redacted>")]
    Operator(#[from] OperatorError),
    #[error("invocation payload exceeds the configured limit")]
    PayloadLimit,
}

#[async_trait]
pub trait InvocationRunner: Send + Sync {
    async fn execute(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError>;

    async fn health(&self) -> Result<(), OperatorError> {
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), OperatorError> {
        Ok(())
    }
}

pub struct InProcessRunner {
    handler: Arc<dyn OperatorHandler>,
}

impl InProcessRunner {
    pub fn new(handler: Arc<dyn OperatorHandler>) -> Self {
        Self { handler }
    }
}

#[async_trait]
impl InvocationRunner for InProcessRunner {
    async fn execute(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        self.handler.invoke(invocation).await
    }
}

#[async_trait]
pub trait SidecarTransport: Send + Sync {
    async fn execute(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError>;

    async fn health(&self) -> Result<(), OperatorError> {
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), OperatorError> {
        Ok(())
    }
}

pub struct SidecarRunner<T> {
    transport: Arc<T>,
}

impl<T> SidecarRunner<T> {
    pub fn new(transport: Arc<T>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl<T> InvocationRunner for SidecarRunner<T>
where
    T: SidecarTransport + 'static,
{
    async fn execute(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        self.transport.execute(invocation).await
    }

    async fn health(&self) -> Result<(), OperatorError> {
        self.transport.health().await
    }

    async fn shutdown(&self) -> Result<(), OperatorError> {
        self.transport.shutdown().await
    }
}

#[async_trait]
pub trait WasmExecutor: Send + Sync {
    async fn execute(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError>;
}

pub struct WasmRunner<T> {
    executor: Arc<T>,
}

struct DispatchRunner {
    operators: BTreeMap<String, Arc<dyn OperatorHandler>>,
}

#[async_trait]
impl InvocationRunner for DispatchRunner {
    async fn execute(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        let kind = invocation.operation_kind.to_ascii_uppercase();
        let handler = self.operators.get(&kind).ok_or_else(|| {
            OperatorError::new(
                "OPERATOR_UNAVAILABLE",
                format!("operator `{kind}` is not registered"),
            )
        })?;
        handler.invoke(invocation).await
    }
}

impl<T> WasmRunner<T> {
    pub fn new(executor: Arc<T>) -> Self {
        Self { executor }
    }
}

#[async_trait]
impl<T> InvocationRunner for WasmRunner<T>
where
    T: WasmExecutor + 'static,
{
    async fn execute(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        self.executor.execute(invocation).await
    }
}

pub struct PackageRuntime {
    operators: BTreeMap<String, Arc<dyn OperatorHandler>>,
    payload_bounds: BTreeMap<String, PayloadBounds>,
    runner: Arc<dyn InvocationRunner>,
    max_payload_bytes: usize,
    host_context: Option<OpaqueBackend>,
}

impl PackageRuntime {
    pub fn in_process<P>(package: &P) -> Result<Self, RuntimeError>
    where
        P: ConnectorPackage,
    {
        package.validate()?;
        let mut operators = BTreeMap::new();
        let mut payload_bounds = BTreeMap::new();
        for definition in package.operators() {
            let handler = definition.in_process.clone().ok_or_else(|| {
                RuntimeError::OperatorNotRegistered(definition.descriptor.kind.clone())
            })?;
            let kind = definition.descriptor.kind.clone();
            payload_bounds.insert(kind.clone(), definition.descriptor.payload_bounds.clone());
            operators.insert(kind, handler);
        }
        if operators.is_empty() {
            return Err(RuntimeError::OperatorNotRegistered(
                "<empty package>".into(),
            ));
        }
        Ok(Self {
            runner: Arc::new(DispatchRunner {
                operators: operators.clone(),
            }),
            operators,
            payload_bounds,
            max_payload_bytes: 8 * 1024 * 1024,
            host_context: None,
        })
    }

    pub fn with_runner<P>(
        package: &P,
        runner: Arc<dyn InvocationRunner>,
        max_payload_bytes: usize,
    ) -> Result<Self, RuntimeError>
    where
        P: ConnectorPackage,
    {
        package.validate()?;
        let mut payload_bounds = BTreeMap::new();
        for definition in package.operators() {
            payload_bounds.insert(
                definition.descriptor.kind.clone(),
                definition.descriptor.payload_bounds.clone(),
            );
        }
        let operators = package
            .operators()
            .iter()
            .map(|definition| {
                (
                    definition.descriptor.kind.clone(),
                    definition
                        .in_process
                        .clone()
                        .unwrap_or_else(|| Arc::new(MissingHandler)),
                )
            })
            .collect();
        Ok(Self {
            operators,
            payload_bounds,
            runner,
            max_payload_bytes,
            host_context: None,
        })
    }

    pub fn with_host_context(mut self, context: OpaqueBackend) -> Self {
        self.host_context = Some(context);
        self
    }

    /// Dispatches an invocation after enforcing the operator's payload contract.
    ///
    /// Input is bounded by the smaller of the runtime's configured maximum and
    /// [`PayloadBounds::inline_max_bytes`]. Serialized output is checked against the corresponding
    /// total-output bound before it is returned. Artifact upload and download limits are enforced
    /// by the invocation's [`flektor_plugin_sdk::StreamingArtifactStore`].
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::OperatorNotRegistered`] when the operation is absent,
    /// [`RuntimeError::PayloadLimit`] when input or output exceeds its effective limit, and
    /// [`RuntimeError::Operator`] when invocation or output serialization fails.
    ///
    /// # Panics
    ///
    /// This method does not panic for an invalid invocation.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use flektor_sdk::plugins::api::Invocation;
    /// use flektor_sdk::plugin_runtime::{PackageRuntime, RuntimeError};
    ///
    /// async fn invoke(
    ///     runtime: &PackageRuntime,
    ///     request: Invocation,
    /// ) -> Result<(), RuntimeError> {
    ///     let output = runtime.execute(request).await?;
    ///     println!("{}", output.output);
    ///     Ok(())
    /// }
    /// ```
    pub async fn execute(
        &self,
        mut invocation: Invocation,
    ) -> Result<OperatorOutput, RuntimeError> {
        let kind = invocation.operation_kind.trim().to_ascii_uppercase();
        if !self.operators.contains_key(&kind) {
            return Err(RuntimeError::OperatorNotRegistered(kind));
        }
        let payload = serde_json::to_vec(&invocation.input)
            .map_err(|error| RuntimeError::Operator(OperatorError::invalid(error.to_string())))?;
        let bounds = self.payload_bounds.get(&kind).ok_or_else(|| {
            RuntimeError::OperatorNotRegistered(format!("{kind} (payload bounds missing)"))
        })?;
        let inline_limit = self
            .max_payload_bytes
            .min(usize::try_from(bounds.inline_max_bytes).unwrap_or(usize::MAX));
        if payload.len() > inline_limit {
            return Err(RuntimeError::PayloadLimit);
        }
        invocation.operation_kind = kind;
        if invocation.services.host_context.is_none() {
            invocation.services.host_context = self.host_context.clone();
        }
        let output = self
            .runner
            .execute(invocation)
            .await
            .map_err(RuntimeError::from)?;
        let serialized_output = serde_json::to_vec(&output)
            .map_err(|error| RuntimeError::Operator(OperatorError::invalid(error.to_string())))?;
        let output_limit = usize::try_from(bounds.total_output_max_bytes)
            .unwrap_or(usize::MAX)
            .min(self.max_payload_bytes);
        if serialized_output.len() > output_limit {
            return Err(RuntimeError::PayloadLimit);
        }
        Ok(output)
    }

    pub async fn health(&self) -> Result<(), RuntimeError> {
        self.runner.health().await.map_err(RuntimeError::from)
    }

    pub async fn shutdown(&self) -> Result<(), RuntimeError> {
        self.runner.shutdown().await.map_err(RuntimeError::from)
    }

    pub fn default_operator_kind(&self) -> Option<&str> {
        self.operators.keys().next().map(String::as_str)
    }
}

struct MissingHandler;

#[async_trait]
impl OperatorHandler for MissingHandler {
    async fn invoke(&self, _invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        Err(OperatorError::new(
            "OPERATOR_UNAVAILABLE",
            "operator has no executable backend",
        ))
    }
}

#[cfg(test)]
mod tests;
