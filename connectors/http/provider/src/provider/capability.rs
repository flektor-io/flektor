use flektor_contracts::PinnedAddresses;
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_FAILED, CAPABILITY_PROVIDER_PROTOCOL,
    CAPABILITY_UNAUTHORIZED, CapabilityProviderCatalog, CapabilityProviderIdentity,
    ConnectorErrorKind, HTTP_GRAPHQL_CAPABILITY, HTTP_REQUEST_CAPABILITY, OperatorError,
};
use serde_json::Value;

use crate::provider_http::provider::HttpProvider;
use crate::provider_http::provider::contract::{
    GraphqlRequest, HttpInvocationContext, HttpRequest,
};

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: HTTP capability catalog is valid JSON; HTTP capability catalog has capabilities; HTTP capability descriptor is valid."
)]
pub(super) fn capability_catalog() -> CapabilityProviderCatalog {
    let document: Value = serde_json::from_str(include_str!(
        "../../../../../contracts/1.0.0/capability-descriptors.json"
    ))
    .expect("HTTP capability catalog is valid JSON");
    let capabilities = document["capabilities"]
        .as_array()
        .expect("HTTP capability catalog has capabilities")
        .iter()
        .filter(|descriptor| {
            descriptor
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| {
                    name == HTTP_REQUEST_CAPABILITY || name == HTTP_GRAPHQL_CAPABILITY
                })
        })
        .cloned()
        .map(|descriptor| {
            serde_json::from_value(descriptor).expect("HTTP capability descriptor is valid")
        })
        .collect();
    CapabilityProviderCatalog {
        protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
        contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        provider: CapabilityProviderIdentity {
            id: "flektor-provider-http".into(),
            version: env!("CARGO_PKG_VERSION").into(),
        },
        capabilities,
    }
}

pub(super) async fn invoke_typed(
    provider: &HttpProvider,
    capability: &str,
    context: HttpInvocationContext,
    pinned_addresses: PinnedAddresses,
    input: Value,
    organization: Option<&str>,
) -> Result<Value, OperatorError> {
    match capability {
        HTTP_REQUEST_CAPABILITY => {
            let request = HttpRequest::from_value(input).map_err(|error| {
                OperatorError::new(CAPABILITY_UNAUTHORIZED, error.message)
                    .with_kind(ConnectorErrorKind::Validation)
            })?;
            let response = provider
                .request_with_context(context, request, &pinned_addresses, organization)
                .await?;
            serde_json::to_value(response)
                .map_err(|error| OperatorError::new(CAPABILITY_PROVIDER_FAILED, error.to_string()))
        }
        HTTP_GRAPHQL_CAPABILITY => {
            let request = GraphqlRequest::from_value(input).map_err(|error| {
                OperatorError::new(CAPABILITY_UNAUTHORIZED, error.message)
                    .with_kind(ConnectorErrorKind::Validation)
            })?;
            provider
                .graphql_with_context(context, request, &pinned_addresses, organization)
                .await
        }
        _ => Err(OperatorError::capability_missing(capability)),
    }
}
