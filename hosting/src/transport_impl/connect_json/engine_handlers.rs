//! Connect-JSON handlers for engine negotiation, capabilities, and health.

use super::proto_json::{decode_request, decode_request_with_defaults};
use crate::transport_impl::connect_json::engine;
use crate::transport_impl::connect_json::{ConnectJsonState, call_engine};
use crate::transport_impl::{CONTRACT_DIGEST, CONTRACT_VERSION};
use axum::http::StatusCode;
use serde_json::{Value, json};

pub(super) async fn negotiate(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = negotiate_request(&value)?;
    let response = call_engine(
        state,
        authorization,
        |mut client, request| async move { client.negotiate(request).await },
        request,
    )
    .await?
    .into_inner();
    Ok(json!({
        "version": response.version,
        "capabilities": response.capabilities,
        "protocol": response.protocol,
        "contractDigest": response.contract_digest,
        "productVersion": response.product_version,
        "errorContractVersion": response.error_contract_version,
        "featureDecisionCatalogDigest": response.feature_decision_catalog_digest,
        "featureDecisions": response.feature_decisions.into_iter().map(|item| json!({
            "key": item.key,
            "valueType": item.value_type,
        })).collect::<Vec<_>>(),
    }))
}

fn negotiate_request(value: &Value) -> Result<engine::NegotiateRequest, (StatusCode, String)> {
    let mut request = decode_request_with_defaults::<engine::NegotiateRequest>(
        value,
        &[],
        &[
            ("contractDigest", CONTRACT_DIGEST),
            ("productVersion", CONTRACT_VERSION),
            ("errorContractVersion", "1.0.0"),
        ],
    )?;
    request.client_min_version = if request.client_min_version == 0 {
        1
    } else {
        request.client_min_version
    };
    request.client_max_version = if request.client_max_version == 0 {
        1
    } else {
        request.client_max_version
    };
    request.handshake = true;
    Ok(request)
}

pub(super) async fn capabilities(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let response = call_engine(
        state,
        authorization,
        |mut client, request| async move { client.capabilities(request).await },
        decode_request::<engine::CapabilitiesRequest>(&value)?,
    )
    .await?
    .into_inner();
    Ok(json!({
        "protocol": response.protocol,
        "version": response.version,
        "capabilities": response.features,
        "features": response.features,
        "operators": response.operators,
        "operations": response.operations,
        "ports": response.ports,
        "modules": response.modules,
    }))
}

pub(super) async fn health(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let response = call_engine(
        state,
        authorization,
        |mut client, request| async move { client.health(request).await },
        decode_request::<engine::HealthRequest>(&value)?,
    )
    .await?
    .into_inner();
    Ok(json!({
        "status": response.status,
        "version": response.version,
        "message": response.message,
    }))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::negotiate_request;
    use crate::transport_impl::CONTRACT_DIGEST;
    use crate::transport_impl::CONTRACT_VERSION;

    #[test]
    fn negotiate_decodes_generated_proto_fields_and_preserves_defaults() {
        let request = negotiate_request(&json!({
            "clientMinVersion": 2,
            "clientMaxVersion": 3,
            "capabilities": ["control"],
            "handshake": false
        }))
        .expect("canonical negotiate request");
        assert_eq!(request.client_min_version, 2);
        assert_eq!(request.client_max_version, 3);
        assert_eq!(request.capabilities, ["control"]);
        assert!(request.handshake);

        let defaults = negotiate_request(&json!({})).expect("default negotiate request");
        assert_eq!(defaults.client_min_version, 1);
        assert_eq!(defaults.client_max_version, 1);
        assert_eq!(defaults.contract_digest, CONTRACT_DIGEST);
        assert_eq!(defaults.product_version, CONTRACT_VERSION);
        assert_eq!(defaults.error_contract_version, "1.0.0");
    }
}
