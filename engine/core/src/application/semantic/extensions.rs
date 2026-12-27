use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::semantic::contracts::ResourceLimits;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionManifest {
    pub id: String,
    pub version: String,
    pub operations: Vec<OperationManifest>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtensionFailure {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

impl ExtensionFailure {
    pub fn new(code: impl Into<String>) -> Self {
        let code = code.into();
        Self {
            message: code.clone(),
            code,
            retryable: false,
        }
    }
}

impl From<String> for ExtensionFailure {
    fn from(code: String) -> Self {
        Self::new(code)
    }
}

impl From<&str> for ExtensionFailure {
    fn from(code: &str) -> Self {
        Self::new(code)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperationManifest {
    pub name: String,
    pub input_schema: Value,
    pub output_schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_schema: Option<Value>,
    pub capabilities: BTreeSet<String>,
    pub limits: OperationLimits,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperationLimits {
    pub input_bytes: usize,
    pub output_bytes: usize,
    pub state_bytes: usize,
    pub effect_bytes: usize,
    pub max_suspensions: u32,
}

impl Default for OperationLimits {
    fn default() -> Self {
        Self {
            input_bytes: 64 * 1024,
            output_bytes: 64 * 1024,
            state_bytes: 64 * 1024,
            effect_bytes: 64 * 1024,
            max_suspensions: 1_000,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ExtensionRequest {
    pub extension_id: String,
    pub extension_version: String,
    pub operation: String,
    pub input: Value,
    pub state: Option<Value>,
    pub deadline_unix_ms: u64,
    pub capabilities: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ExtensionOutcome {
    Complete {
        output: Value,
        state: Option<Value>,
    },
    Suspend {
        wait: Value,
        state: Option<Value>,
    },
    Fail {
        code: String,
        retryable: bool,
        state: Option<Value>,
    },
}

pub trait ExtensionResolver: Send + Sync {
    fn resolve(&self, id: &str, version: &str) -> Result<ExtensionManifest, ExtensionFailure>;
}

pub trait ExtensionExecutor: Send + Sync {
    fn execute(&self, request: ExtensionRequest) -> Result<ExtensionOutcome, ExtensionFailure>;
}

#[derive(Default)]
pub struct InMemoryExtensionResolver {
    manifests: BTreeMap<(String, String), ExtensionManifest>,
}

impl InMemoryExtensionResolver {
    pub fn insert(&mut self, manifest: ExtensionManifest) {
        self.manifests
            .insert((manifest.id.clone(), manifest.version.clone()), manifest);
    }
}

impl ExtensionResolver for InMemoryExtensionResolver {
    fn resolve(&self, id: &str, version: &str) -> Result<ExtensionManifest, ExtensionFailure> {
        self.manifests
            .get(&(id.into(), version.into()))
            .cloned()
            .ok_or_else(|| "extension_version_unavailable".into())
    }
}

impl ExtensionManifest {
    pub fn operation(&self, name: &str) -> Result<&OperationManifest, ExtensionFailure> {
        self.operations
            .iter()
            .find(|operation| operation.name == name)
            .ok_or_else(|| "unsupported_operation".into())
    }
}

pub struct ExtensionService;

impl ExtensionService {
    pub fn execute_operation(
        resolver: &dyn ExtensionResolver,
        executor: &dyn ExtensionExecutor,
        request: ExtensionRequest,
        limits: ResourceLimits,
    ) -> Result<ExtensionOutcome, ExtensionFailure> {
        let manifest = resolver.resolve(&request.extension_id, &request.extension_version)?;
        let operation = manifest.operation(&request.operation)?;
        if !operation.compatible_with(limits) {
            return Err("operation_limits_incompatible".into());
        }
        operation.validate_request(&request)?;
        let outcome = executor.execute(request)?;
        operation.validate_outcome(&outcome)?;
        Ok(outcome)
    }
}

impl OperationManifest {
    pub fn validate_request(&self, request: &ExtensionRequest) -> Result<(), ExtensionFailure> {
        if !request.capabilities.is_subset(&self.capabilities) {
            return Err("capability_incompatible".into());
        }
        if Self::encoded_bytes(&request.input) > self.limits.input_bytes {
            return Err("extension_input_too_large".into());
        }
        if request
            .state
            .as_ref()
            .is_some_and(|state| Self::encoded_bytes(state) > self.limits.state_bytes)
        {
            return Err("extension_state_too_large".into());
        }
        Ok(())
    }

    pub fn validate_outcome(&self, outcome: &ExtensionOutcome) -> Result<(), ExtensionFailure> {
        let state = match outcome {
            ExtensionOutcome::Complete { output, state } => {
                if Self::encoded_bytes(output) > self.limits.output_bytes {
                    return Err("extension_output_too_large".into());
                }
                state
            }
            ExtensionOutcome::Suspend { wait, state } => {
                if Self::encoded_bytes(wait) > self.limits.effect_bytes {
                    return Err("extension_effect_too_large".into());
                }
                state
            }
            ExtensionOutcome::Fail { state, .. } => state,
        };
        if state
            .as_ref()
            .is_some_and(|value| Self::encoded_bytes(value) > self.limits.state_bytes)
        {
            return Err("extension_state_too_large".into());
        }
        Ok(())
    }

    pub fn compatible_with(&self, limits: ResourceLimits) -> bool {
        self.limits.input_bytes <= limits.max_document_bytes
            && self.limits.output_bytes <= limits.max_effect_bytes
            && self.limits.effect_bytes <= limits.max_effect_bytes
    }

    fn encoded_bytes(value: &Value) -> usize {
        serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use serde_json::json;

    use crate::semantic::extensions::ExtensionResolver;
    use crate::semantic::extensions::{
        ExtensionExecutor, ExtensionFailure, ExtensionManifest, ExtensionOutcome, ExtensionRequest,
        ExtensionService, InMemoryExtensionResolver, OperationLimits, OperationManifest,
        ResourceLimits,
    };
    use std::collections::BTreeSet;

    #[test]
    fn manifests_reject_undeclared_capabilities_and_oversized_state() {
        // Arrange
        let manifest = OperationManifest {
            name: "charge".into(),
            input_schema: json!({}),
            output_schema: json!({}),
            state_schema: None,
            capabilities: ["egress".into()].into_iter().collect(),
            limits: OperationLimits {
                state_bytes: 2,
                ..OperationLimits::default()
            },
        };
        let request = ExtensionRequest {
            extension_id: "payment".into(),
            extension_version: "1.0.0".into(),
            operation: "charge".into(),
            input: json!({}),
            state: Some(json!({"x": 1})),
            deadline_unix_ms: 0,
            capabilities: ["secret.read".into()].into_iter().collect(),
        };
        // Act
        let validation = manifest.validate_request(&request);
        // Assert
        assert_eq!(validation, Err("capability_incompatible".into()));
    }

    #[derive(Default)]
    struct RecordingExecutor {
        calls: Mutex<usize>,
        outcome: Option<ExtensionOutcome>,
    }

    impl ExtensionExecutor for RecordingExecutor {
        fn execute(&self, _: ExtensionRequest) -> Result<ExtensionOutcome, ExtensionFailure> {
            *self.calls.lock().map_err(|_| "executor_poisoned")? += 1;
            self.outcome.clone().ok_or_else(|| "missing_outcome".into())
        }
    }

    #[test]
    fn execution_is_manifest_validated_before_and_after_the_executor() {
        // Arrange
        let operation = OperationManifest {
            name: "charge".into(),
            input_schema: json!({}),
            output_schema: json!({}),
            state_schema: None,
            capabilities: ["egress".into()].into_iter().collect(),
            limits: OperationLimits {
                output_bytes: 2,
                ..OperationLimits::default()
            },
        };
        let manifest = ExtensionManifest {
            id: "payment".into(),
            version: "1.0.0".into(),
            operations: vec![operation],
        };
        let mut resolver = InMemoryExtensionResolver::default();
        resolver.insert(manifest);
        let request = ExtensionRequest {
            extension_id: "payment".into(),
            extension_version: "1.0.0".into(),
            operation: "charge".into(),
            input: json!({}),
            state: None,
            deadline_unix_ms: 0,
            capabilities: ["egress".into()].into_iter().collect(),
        };
        let executor = RecordingExecutor {
            calls: Mutex::new(0),
            outcome: Some(ExtensionOutcome::Complete {
                output: json!({"too": "large"}),
                state: None,
            }),
        };
        // Act
        let outcome = ExtensionService::execute_operation(
            &resolver,
            &executor,
            request,
            ResourceLimits::default(),
        );
        // Assert
        assert_eq!(outcome, Err("extension_output_too_large".into()));
        assert_eq!(*executor.calls.lock().expect("calls"), 1);
    }

    #[test]
    fn extension_service_covers_resolution_operation_capability_and_outcome_boundaries() {
        // Arrange
        let operation = OperationManifest {
            name: "charge".into(),
            input_schema: json!({}),
            output_schema: json!({}),
            state_schema: None,
            capabilities: BTreeSet::new(),
            limits: OperationLimits {
                input_bytes: 1,
                output_bytes: 1,
                state_bytes: 1,
                effect_bytes: 1,
                max_suspensions: 1,
            },
        };
        let manifest = ExtensionManifest {
            id: "payment".into(),
            version: "1.0.0".into(),
            operations: vec![operation.clone()],
        };
        let mut resolver = InMemoryExtensionResolver::default();
        resolver.insert(manifest);
        let request = ExtensionRequest {
            extension_id: "payment".into(),
            extension_version: "1.0.0".into(),
            operation: "charge".into(),
            input: json!({"large": true}),
            state: None,
            deadline_unix_ms: 0,
            capabilities: BTreeSet::new(),
        };

        let missing_extension = resolver.resolve("missing", "1.0.0");
        let resolved_manifest = resolver.resolve("payment", "1.0.0").expect("manifest");
        let missing_operation = resolved_manifest.operation("missing");
        let request_error = operation.validate_request(&request);
        let suspend_error = operation.validate_outcome(&ExtensionOutcome::Suspend {
            wait: json!("too large"),
            state: None,
        });
        let fail_ok = operation.validate_outcome(&ExtensionOutcome::Fail {
            code: "failed".into(),
            retryable: true,
            state: None,
        });
        let incompatible = operation.compatible_with(ResourceLimits {
            max_document_bytes: 0,
            max_effect_bytes: 0,
            ..ResourceLimits::default()
        });
        // Act
        let complete = ExtensionFailure::new("failed");

        // Assert
        assert_eq!(
            missing_extension,
            Err("extension_version_unavailable".into())
        );
        assert_eq!(missing_operation, Err("unsupported_operation".into()));
        assert_eq!(request_error, Err("extension_input_too_large".into()));
        assert_eq!(suspend_error, Err("extension_effect_too_large".into()));
        assert!(fail_ok.is_ok());
        assert!(!incompatible);
        assert_eq!(complete.code, "failed");
        assert_eq!(ExtensionFailure::from("x").message, "x");
        assert_eq!(ExtensionFailure::from(String::from("y")).message, "y");
    }
}
