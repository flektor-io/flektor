use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use flektor_contracts::domain::state::ExpressionFunctionMemoEntry;
use flektor_contracts::domain::workflow::WorkflowFunction;

/// Stable identity for one function invocation.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CallKey(String);

impl CallKey {
    /// Computes the SHA-256 key of the canonical function identity and arguments.
    pub fn new(name: &str, version: &str, args: &[Value]) -> Self {
        #[expect(
            clippy::expect_used,
            reason = "serde_json::Value is always serializable to canonical JSON bytes"
        )]
        let bytes = serde_json::to_vec(&(name, version, args))
            .expect("JSON function call values are serializable");
        let digest = Sha256::digest(bytes);
        Self(format!("sha256:{}", hex::encode(digest)))
    }

    /// Returns the stable serialized digest.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// An owned, bounded application function invocation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FunctionCall {
    /// Qualified application-owned function name.
    pub name: String,
    /// Application-selected implementation version.
    pub version: String,
    /// Positional JSON arguments.
    pub args: Vec<Value>,
    /// Stable identity used for memoization and replay.
    pub key: CallKey,
}

impl FunctionCall {
    /// Builds a function call and its memoization key.
    pub fn new(name: impl Into<String>, version: impl Into<String>, args: Vec<Value>) -> Self {
        let name = name.into();
        let version = version.into();
        let key = CallKey::new(&name, &version, &args);
        Self {
            name,
            version,
            args,
            key,
        }
    }
}

/// Stable application-owned failure returned by a registered function.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FunctionFailure {
    /// Optional application-stable failure code.
    pub code: Option<String>,
}

impl FunctionFailure {
    /// Creates a failure carrying the application's stable code.
    pub fn new(code: impl Into<String>) -> Self {
        Self {
            code: Some(code.into()),
        }
    }

    /// Creates the stable failure used when no implementation is registered.
    pub fn unregistered() -> Self {
        Self::new("FUNCTION_UNREGISTERED")
    }
}

/// Answer returned by the synchronous evaluator's function resolver.
#[derive(Clone, Debug, PartialEq)]
pub enum FunctionAnswer {
    /// The function result is available now.
    Ready(Value),
    /// The function failed with a stable application code.
    Failed(FunctionFailure),
    /// The Host must resolve this call asynchronously and evaluate again.
    Missing,
}

/// Synchronous seam used by the expression evaluator to resolve application functions.
pub trait FunctionResolver: Send + Sync {
    /// Resolves one function call without performing asynchronous I/O.
    fn resolve(&self, call: &FunctionCall) -> FunctionAnswer;

    /// Reports whether this resolver contains a matching implementation.
    fn supports(&self, _function: &WorkflowFunction) -> bool {
        false
    }

    /// Returns successful calls resolved during the current evaluation scope.
    fn recorded_results(&self) -> Vec<ExpressionFunctionMemoEntry> {
        Vec::new()
    }
}

type FunctionHandler = dyn Fn(&[Value]) -> Result<Value, FunctionFailure> + Send + Sync;

#[derive(Clone)]
struct RegisteredFunction {
    declaration: WorkflowFunction,
    handler: Arc<FunctionHandler>,
}

/// Immutable registry of synchronous application functions.
#[derive(Clone)]
pub struct FunctionRegistry {
    functions: BTreeMap<(String, String), RegisteredFunction>,
    call_timeout: Option<Duration>,
}

impl Default for FunctionRegistry {
    fn default() -> Self {
        Self {
            functions: BTreeMap::new(),
            call_timeout: Some(Duration::from_millis(100)),
        }
    }
}

impl fmt::Debug for FunctionRegistry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FunctionRegistry")
            .field("declarations", &self.declarations())
            .field("call_timeout", &self.call_timeout)
            .finish()
    }
}

impl FunctionRegistry {
    /// Sets the duration above which a synchronous call is returned as a timeout failure.
    pub fn with_call_timeout(mut self, timeout: Duration) -> Self {
        self.call_timeout = Some(timeout);
        self
    }

    /// Disables elapsed-time checks for callers that cannot interrupt synchronous functions.
    pub fn without_call_timeout(mut self) -> Self {
        self.call_timeout = None;
        self
    }

    /// Registers a function declaration and its synchronous implementation.
    pub fn register(
        &mut self,
        declaration: WorkflowFunction,
        handler: impl Fn(&[Value]) -> Result<Value, FunctionFailure> + Send + Sync + 'static,
    ) -> Result<(), &'static str> {
        declaration.validate()?;
        let key = (declaration.name.clone(), declaration.version.clone());
        if self.functions.contains_key(&key) {
            return Err("function name and version are already registered");
        }
        self.functions.insert(
            key,
            RegisteredFunction {
                declaration,
                handler: Arc::new(handler),
            },
        );
        Ok(())
    }

    /// Returns declarations for every registered implementation.
    pub fn declarations(&self) -> Vec<WorkflowFunction> {
        self.functions
            .values()
            .map(|registered| registered.declaration.clone())
            .collect()
    }
}

impl FunctionResolver for FunctionRegistry {
    fn resolve(&self, call: &FunctionCall) -> FunctionAnswer {
        let Some(registered) = self
            .functions
            .get(&(call.name.clone(), call.version.clone()))
        else {
            return FunctionAnswer::Failed(FunctionFailure::unregistered());
        };
        if usize::from(registered.declaration.args) != call.args.len() {
            return FunctionAnswer::Failed(FunctionFailure::unregistered());
        }
        let deadline = self.call_timeout.map(|timeout| (Instant::now(), timeout));
        let result = (registered.handler)(&call.args);
        if deadline.is_some_and(|(started, timeout)| started.elapsed() > timeout) {
            return FunctionAnswer::Failed(FunctionFailure::new("FUNCTION_TIMEOUT"));
        }
        match result {
            Ok(value) => FunctionAnswer::Ready(value),
            Err(failure) => FunctionAnswer::Failed(failure),
        }
    }

    fn supports(&self, function: &WorkflowFunction) -> bool {
        self.functions
            .get(&(function.name.clone(), function.version.clone()))
            .is_some_and(|registered| registered.declaration.args == function.args)
    }
}

/// Resolver installed when an evaluation has no application function registry.
#[derive(Clone, Copy, Debug, Default)]
pub struct UnregisteredFunctionResolver;

impl FunctionResolver for UnregisteredFunctionResolver {
    fn resolve(&self, _call: &FunctionCall) -> FunctionAnswer {
        FunctionAnswer::Failed(FunctionFailure::unregistered())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CallKey, FunctionAnswer, FunctionCall, FunctionFailure, FunctionRegistry, FunctionResolver,
    };
    use flektor_contracts::domain::workflow::WorkflowFunction;
    use serde_json::{Value, json};
    use std::time::{Duration, Instant};

    struct Ready;

    impl FunctionResolver for Ready {
        fn resolve(&self, call: &FunctionCall) -> FunctionAnswer {
            FunctionAnswer::Ready(json!({"name": call.name, "args": call.args}))
        }
    }

    #[test]
    fn call_keys_are_stable_and_include_version_and_arguments() {
        let args = vec![json!({"b": 2, "a": 1})];
        let first = CallKey::new("app.add", "1", &args);
        let same = CallKey::new("app.add", "1", &args);
        let new_version = CallKey::new("app.add", "2", &args);
        let new_args = CallKey::new("app.add", "1", &[json!(3)]);
        assert_eq!(first, same);
        assert_ne!(first, new_version);
        assert_ne!(first, new_args);
        assert!(first.as_str().starts_with("sha256:"));
    }

    #[test]
    fn resolver_receives_owned_call_metadata() {
        let call = FunctionCall::new("app.echo", "1", vec![Value::String("ok".into())]);
        assert!(matches!(Ready.resolve(&call), FunctionAnswer::Ready(_)));
        assert_eq!(
            FunctionFailure::unregistered().code.as_deref(),
            Some("FUNCTION_UNREGISTERED")
        );
    }

    #[test]
    fn registry_without_a_call_timeout_accepts_a_slow_handler() {
        // Arrange
        let declaration = WorkflowFunction {
            name: "app.slow".into(),
            version: "1".into(),
            args: 0,
            args_schema: None,
            result_schema: None,
        };
        let mut registry = FunctionRegistry::default().without_call_timeout();
        registry
            .register(declaration, |_| {
                let started = Instant::now();
                while started.elapsed() < Duration::from_millis(5) {}
                Ok(json!(1))
            })
            .expect("register function");

        // Act
        let answer = registry.resolve(&FunctionCall::new("app.slow", "1", vec![]));

        // Assert
        assert_eq!(answer, FunctionAnswer::Ready(json!(1)));
    }

    #[test]
    fn registry_resolves_only_the_declared_version_and_arity() {
        let declaration = WorkflowFunction {
            name: "app.double".into(),
            version: "1".into(),
            args: 1,
            args_schema: None,
            result_schema: None,
        };
        let mut registry = FunctionRegistry::default();
        registry
            .register(declaration.clone(), |args| {
                Ok(json!(args[0].as_i64().expect("integer") * 2))
            })
            .expect("register function");

        assert!(registry.supports(&declaration));
        assert_eq!(
            registry.resolve(&FunctionCall::new("app.double", "1", vec![json!(21)])),
            FunctionAnswer::Ready(json!(42))
        );
        assert_eq!(
            registry.resolve(&FunctionCall::new("app.double", "2", vec![json!(21)])),
            FunctionAnswer::Failed(FunctionFailure::unregistered())
        );
        assert_eq!(
            registry.resolve(&FunctionCall::new("app.double", "1", vec![])),
            FunctionAnswer::Failed(FunctionFailure::unregistered())
        );
    }
}
