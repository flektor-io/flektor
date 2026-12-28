use std::sync::Arc;

use flektor_plugin_sdk::{CapabilityInvoker, CapabilityRequirement, OperatorError};

/// Binds a named connector capability to an invocation provider.
pub struct CapabilityBinding {
    capability: String,
    requirement: CapabilityRequirement,
    provider: Arc<dyn CapabilityInvoker>,
}

#[doc(hidden)]
pub trait CapabilityBindingInternal {
    fn validate(&self) -> Result<(), OperatorError>;
    fn provider(&self) -> Arc<dyn CapabilityInvoker>;
}

impl CapabilityBinding {
    /// Creates a binding using the standard request and response schemas.
    pub fn new(
        capability: impl Into<String>,
        provider: Arc<dyn CapabilityInvoker>,
    ) -> Result<Self, OperatorError> {
        let capability = capability.into();
        let requirement = CapabilityRequirement::standard(&capability)?;
        Ok(Self {
            capability,
            requirement,
            provider,
        })
    }

    /// Creates a binding constrained to explicit request and response schema digests.
    pub fn with_schema_digests(
        capability: impl Into<String>,
        request_schema_digest: impl Into<String>,
        response_schema_digest: impl Into<String>,
        provider: Arc<dyn CapabilityInvoker>,
    ) -> Result<Self, OperatorError> {
        let capability = capability.into();
        let requirement = CapabilityRequirement::new(
            capability.clone(),
            request_schema_digest,
            response_schema_digest,
        );
        requirement
            .validate()
            .map_err(|error| OperatorError::new("FLEKTOR.CAPABILITY.INVALID", error.to_string()))?;
        Ok(Self {
            capability,
            requirement,
            provider,
        })
    }

    /// Returns the capability identifier bound by this value.
    pub fn capability(&self) -> &str {
        &self.capability
    }

    /// Returns the schema requirement enforced for capability invocation.
    pub fn requirement(&self) -> &CapabilityRequirement {
        &self.requirement
    }
}

impl CapabilityBindingInternal for CapabilityBinding {
    fn validate(&self) -> Result<(), OperatorError> {
        self.requirement.validate_catalog_digest()
    }

    fn provider(&self) -> Arc<dyn CapabilityInvoker> {
        Arc::clone(&self.provider)
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use flektor_plugin_sdk::{CAPABILITY_REQUEST_SCHEMA_DIGEST, CAPABILITY_RESPONSE_SCHEMA_DIGEST};
    use serde_json::Value;

    use super::*;

    struct NoopInvoker;

    #[async_trait]
    impl CapabilityInvoker for NoopInvoker {
        async fn invoke(&self, _: &str, _: Value) -> Result<Value, OperatorError> {
            Ok(Value::Null)
        }
    }

    fn invoker() -> Arc<dyn CapabilityInvoker> {
        Arc::new(NoopInvoker)
    }

    #[test]
    fn validates_catalog_backed_requirements() {
        let binding = CapabilityBinding::new("flektor.http.request.v1", invoker())
            .expect("catalog capability");

        assert!(binding.validate().is_ok());
    }

    #[test]
    fn rejects_catalog_schema_mismatches() {
        let binding = CapabilityBinding::with_schema_digests(
            "flektor.http.request.v1",
            CAPABILITY_REQUEST_SCHEMA_DIGEST,
            CAPABILITY_RESPONSE_SCHEMA_DIGEST,
            invoker(),
        )
        .expect("structurally valid requirement");

        assert!(binding.validate().is_err());
    }
}
