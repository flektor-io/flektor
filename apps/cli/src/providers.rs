use std::sync::Arc;

use async_trait::async_trait;
use flektor_host::host_support::capability_bridge::CapabilityBridge;
use flektor_host::plugin_host::HostCapabilityProvider;
use flektor_host::plugin_host::grpc::{CapabilityError, CapabilityInvocation, CapabilityResult};
use flektor_host::secrets::env::EnvSecretHandles;
use flektor_plugin_sdk::{
    CapabilityInvocationContext, CapabilityInvocationRequest, CapabilityInvoker,
    CapabilityRequirement, HTTP_GRAPHQL_CAPABILITY, HTTP_REQUEST_CAPABILITY, OperatorError,
    S3_TRANSFER_CAPABILITY, SecretHandleResolver,
};
use flektor_provider_aws_s3::AwsS3Provider;
use flektor_provider_http::HttpProvider;
use serde_json::Value;

struct FirstPartyCapabilityBridge;

impl FirstPartyCapabilityBridge {
    fn with_environment_secrets() -> Result<CapabilityBridge, OperatorError> {
        Self::with_secrets(Arc::new(EnvSecretHandles::default()))
    }

    fn with_secrets(
        secrets: Arc<dyn SecretHandleResolver>,
    ) -> Result<CapabilityBridge, OperatorError> {
        let http: Arc<dyn CapabilityInvoker> = Arc::new(
            HttpProvider::new([HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY])?
                .with_secrets(Arc::clone(&secrets)),
        );
        let s3: Arc<dyn CapabilityInvoker> =
            Arc::new(AwsS3Provider::new([S3_TRANSFER_CAPABILITY])?.with_secrets(secrets));
        let bridge = CapabilityBridge::new()
            .try_register(HTTP_REQUEST_CAPABILITY, http.clone())?
            .try_register(HTTP_GRAPHQL_CAPABILITY, http)?
            .try_register(S3_TRANSFER_CAPABILITY, s3)?;
        bridge.authorize();
        bridge.mark_ready();
        Ok(bridge)
    }
}

pub struct FirstPartyHostCapabilityProvider {
    bridge: CapabilityBridge,
}

impl FirstPartyHostCapabilityProvider {
    pub fn try_new() -> Result<Self, OperatorError> {
        Ok(Self {
            bridge: FirstPartyCapabilityBridge::with_environment_secrets()?,
        })
    }
}

#[async_trait]
impl HostCapabilityProvider for FirstPartyHostCapabilityProvider {
    async fn invoke(
        &self,
        request: CapabilityInvocation,
    ) -> Result<CapabilityResult, tonic::Status> {
        let input: Value = serde_json::from_slice(&request.payload)
            .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
        let requirement = CapabilityRequirement::new(
            request.capability.clone(),
            request.request_schema_digest.clone(),
            request.response_schema_digest.clone(),
        );
        let invocation_context = CapabilityInvocationContext {
            request_id: request.invocation_id.clone(),
            invocation_id: request.invocation_id.clone(),
            attempt: 1,
            idempotency_key: request.idempotency_key.clone(),
            traceparent: request.traceparent.clone(),
            tracestate: request.tracestate.clone(),
            baggage: request.baggage.clone(),
            hermetic: request.hermetic,
            egress_policy_json: request.egress_policy_json.clone(),
            ..Default::default()
        };
        let invocation = CapabilityInvocationRequest {
            capability: request.capability.clone(),
            operation: request.operation.clone(),
            descriptor_digest: String::new(),
            request_schema_digest: request.request_schema_digest,
            response_schema_digest: request.response_schema_digest,
            input,
            context: invocation_context,
        };
        match self
            .bridge
            .invoke_required_with_context(&requirement, invocation)
            .await
        {
            Ok(value) => Ok(CapabilityResult {
                content_type: request.content_type,
                payload: serde_json::to_vec(&value).unwrap_or_default(),
                error: None,
            }),
            Err(error) => {
                let retryable = error.retryable();
                Ok(CapabilityResult {
                    content_type: request.content_type,
                    payload: Vec::new(),
                    error: Some(CapabilityError {
                        code: error.code,
                        message: error.message,
                        retryable,
                        terminal: !retryable,
                    }),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::providers::FirstPartyHostCapabilityProvider;
    use flektor_host::plugin_host::HostCapabilityProvider;
    use flektor_host::plugin_host::grpc::CapabilityInvocation;
    use flektor_hosting_testkit::{FixtureS3Server, S3FixtureCredentials};
    use flektor_plugin_sdk::{
        CAPABILITY_MISSING, CAPABILITY_REQUEST_SCHEMA_DIGEST, CAPABILITY_RESPONSE_SCHEMA_DIGEST,
        CAPABILITY_SCHEMA_INCOMPATIBLE, CAPABILITY_UNAUTHORIZED, CapabilityInvocationContext,
        CapabilityInvocationRequest, CapabilityInvoker, CapabilityRequirement,
        HTTP_REQUEST_CAPABILITY, HTTP_REQUEST_REQUEST_SCHEMA_DIGEST,
        HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST, OperatorError, S3_TRANSFER_CAPABILITY,
        SecretHandleResolver,
    };
    use flektor_provider_aws_s3::AwsS3Provider;
    use serde_json::json;

    use super::FirstPartyCapabilityBridge;

    const FIXTURE_ORGANIZATION: &str = "cli-fixture-org";

    struct FixtureSecrets;

    impl SecretHandleResolver for FixtureSecrets {
        fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
            Err(OperatorError::capability_unauthorized("secret handle"))
        }

        fn resolve_for_organization(
            &self,
            organization: &str,
            handle: &str,
        ) -> Result<Vec<u8>, OperatorError> {
            if organization != FIXTURE_ORGANIZATION {
                return Err(OperatorError::capability_unauthorized("secret handle"));
            }
            let value = match handle {
                "access-key" => "cli-fixture-access-key",
                "secret-key" => "cli-fixture-secret-key",
                _ => return Err(OperatorError::capability_unauthorized("secret handle")),
            };
            Ok(value.as_bytes().to_vec())
        }
    }

    fn scoped_request(
        requirement: &CapabilityRequirement,
        input: serde_json::Value,
        organization: &str,
    ) -> CapabilityInvocationRequest {
        let mut context = CapabilityInvocationContext::default();
        context
            .metadata
            .insert("organizationId".into(), json!(organization));
        CapabilityInvocationRequest {
            capability: requirement.name.clone(),
            operation: "invoke".into(),
            descriptor_digest: String::new(),
            request_schema_digest: requirement.request_schema_digest.clone(),
            response_schema_digest: requirement.response_schema_digest.clone(),
            input,
            context,
        }
    }

    fn invocation(
        capability: &str,
        request_digest: &str,
        response_digest: &str,
    ) -> CapabilityInvocation {
        CapabilityInvocation {
            auth_token: "token".into(),
            plugin_id: "plugin".into(),
            invocation_id: "invocation".into(),
            capability: capability.into(),
            operation: "invoke".into(),
            deadline_ms: 1_000,
            idempotency_key: "fx:v1:host".into(),
            content_type: "application/json".into(),
            payload: b"{}".to_vec(),
            invocation_token: "invocation-token".into(),
            traceparent: String::new(),
            tracestate: String::new(),
            baggage: String::new(),
            hermetic: false,
            egress_policy_json: Vec::new(),
            request_schema_digest: request_digest.into(),
            response_schema_digest: response_digest.into(),
        }
    }

    #[tokio::test]
    async fn missing_and_schema_errors_stay_distinct() {
        // Arrange
        let provider = FirstPartyHostCapabilityProvider::try_new().expect("providers");

        // Act
        let missing = provider
            .invoke(invocation(
                "flektor.missing.capability.v1",
                CAPABILITY_REQUEST_SCHEMA_DIGEST,
                CAPABILITY_RESPONSE_SCHEMA_DIGEST,
            ))
            .await
            .expect("missing");
        let incompatible = provider
            .invoke(invocation(
                HTTP_REQUEST_CAPABILITY,
                CAPABILITY_REQUEST_SCHEMA_DIGEST,
                CAPABILITY_RESPONSE_SCHEMA_DIGEST,
            ))
            .await
            .expect("schema");
        let catalog = provider
            .invoke(invocation(
                HTTP_REQUEST_CAPABILITY,
                HTTP_REQUEST_REQUEST_SCHEMA_DIGEST,
                HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST,
            ))
            .await
            .expect("catalog");

        // Assert
        assert_eq!(
            missing.error.expect("missing code").code,
            CAPABILITY_MISSING
        );
        assert_eq!(
            incompatible.error.expect("schema code").code,
            CAPABILITY_SCHEMA_INCOMPATIBLE
        );
        assert!(catalog.error.is_some());
    }

    #[tokio::test]
    async fn cli_providers_resolve_secret_handles_only_for_the_invocation_organization() {
        // Arrange
        let credentials =
            S3FixtureCredentials::new("cli-fixture-access-key", "cli-fixture-secret-key")
                .expect("fixture credentials");
        let server = FixtureS3Server::start(credentials)
            .await
            .expect("S3 fixture");
        let bridge = FirstPartyCapabilityBridge::with_secrets(Arc::new(FixtureSecrets))
            .expect("first-party bridge");
        let denied =
            AwsS3Provider::new([S3_TRANSFER_CAPABILITY]).expect("S3 provider without resolver");
        let requirement =
            CapabilityRequirement::standard(S3_TRANSFER_CAPABILITY).expect("S3 requirement");
        let input = json!({
            "bucket": "bucket",
            "key": "object.txt",
            "endpoint": server.endpoint(),
            "accessKeyId": "@secret.access-key",
            "secretAccessKey": "@secret.secret-key",
            "body": "payload",
            "timeoutMs": 500,
            "maxBytes": 32
        });

        // Act
        let result = bridge
            .invoke_required_with_context(
                &requirement,
                scoped_request(&requirement, input.clone(), FIXTURE_ORGANIZATION),
            )
            .await
            .expect("CLI resolver allows fixture credentials for the scoped organization");
        let unscoped_result = bridge
            .invoke_required(&requirement, input.clone())
            .await
            .expect_err("an invocation without an organization fails closed");
        let other_organization_result = bridge
            .invoke_required_with_context(
                &requirement,
                scoped_request(&requirement, input.clone(), "other-org"),
            )
            .await
            .expect_err("another organization cannot resolve the fixture handles");
        let denied_result = denied
            .invoke_with_context(scoped_request(&requirement, input, FIXTURE_ORGANIZATION))
            .await
            .expect_err("missing resolver denies the request");

        // Assert
        assert_eq!(result["bytes"], 7);
        assert_eq!(
            server.objects().get("/bucket/object.txt"),
            Some(&b"payload".to_vec())
        );
        assert_eq!(unscoped_result.code, CAPABILITY_UNAUTHORIZED);
        assert_eq!(other_organization_result.code, CAPABILITY_UNAUTHORIZED);
        assert_eq!(denied_result.code, CAPABILITY_UNAUTHORIZED);
        assert_eq!(server.requests().len(), 1);
        server.shutdown().await.expect("shutdown");
    }
}
