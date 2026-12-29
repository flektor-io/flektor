//! Validation and translation of the versioned loopback host configuration.

#[cfg(feature = "service")]
use crate::bundled_connectors::BundledConnector;
use crate::profile_startup_error;
use crate::{LoopbackOptions, MAX_STARTUP_TIMEOUT_MS, STATUS_INVALID_ARGUMENT};
use flektor_contracts::domain::error::CoreError;
use flektor_host::protocol_impl::ResultReservationWindow;
use flektor_runtime::operational_limits::CloseTimeout;
use flektor_sdk::ResponseLimits;
use flektor_sdk::host::{
    HostConfigEnvelope, HostConfigInputs, HostConfigNormalizer, NormalizedHostConfig,
    PortBridgeProtocol,
};
use serde_json::{Value, json};

impl LoopbackOptions {
    pub(super) fn validate(&self) -> Result<(), (i32, String)> {
        if self
            .startup_timeout_ms
            .is_some_and(|timeout| timeout == 0 || timeout > MAX_STARTUP_TIMEOUT_MS)
        {
            return Err((
                STATUS_INVALID_ARGUMENT,
                format!("startupTimeoutMs must be between 1 and {MAX_STARTUP_TIMEOUT_MS}"),
            ));
        }
        CloseTimeout::from_optional_millis(self.close_timeout_ms)
            .map_err(|error| (STATUS_INVALID_ARGUMENT, error.to_string()))?;
        ResultReservationWindow::from_optional_millis(self.result_reservation_ms)
            .map_err(|error| (STATUS_INVALID_ARGUMENT, profile_startup_error(error)))?;
        ResponseLimits::new(
            self.response_max_bytes
                .unwrap_or(ResponseLimits::DEFAULT_NORMAL as u64),
            self.error_response_max_bytes
                .unwrap_or(ResponseLimits::DEFAULT_ERROR as u64),
        )
        .map_err(|error| {
            let message = serde_json::to_string(&error.to_envelope())
                .unwrap_or_else(|_| "invalid response limit configuration".into());
            (STATUS_INVALID_ARGUMENT, message)
        })?;
        if let Some(id) = self.startup_id.as_deref()
            && (id.is_empty()
                || id.len() > 128
                || !id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')))
        {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "startupId must contain 1 to 128 ASCII letters, digits, '-' or '_'".into(),
            ));
        }
        if let Some(token) = self.token.as_deref()
            && !token.is_empty()
            && token.len() < 64
        {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "loopback token must contain at least 64 bytes".into(),
            ));
        }
        self.bootstrap
            .normalize_project()
            .map_err(|error| (STATUS_INVALID_ARGUMENT, error.to_string()))?;
        let normalized = self.normalized_host_config()?;
        let listener = &normalized.listener;
        let admin_is_non_loopback = normalized
            .admin
            .as_ref()
            .is_some_and(|admin| !admin.listen.ip().is_loopback());
        if listener.allow_non_loopback
            || !listener.grpc_bind.ip().is_loopback()
            || !listener.http_bind.ip().is_loopback()
            || admin_is_non_loopback
        {
            return Err((
                STATUS_INVALID_ARGUMENT,
                "native loopback bridge requires loopback listener addresses".into(),
            ));
        }
        Ok(())
    }

    fn bundled_connector_config(&self, host_config: &Value) -> Result<Option<Value>, CoreError> {
        if self.bundled_connectors.is_empty() {
            return Ok(None);
        }
        if host_config
            .get("connectorProfile")
            .is_some_and(|profile| !profile.is_null())
        {
            return Err(CoreError::InvalidCommand {
                reason: "select connectors by name or with connectorProfile, not with both".into(),
            });
        }
        #[cfg(feature = "service")]
        {
            let mut host_config = host_config.clone();
            host_config["connectorProfile"] =
                json!(BundledConnector::profile(&self.bundled_connectors)?);
            Ok(Some(host_config))
        }
        #[cfg(not(feature = "service"))]
        Err(CoreError::CapabilityUnavailable {
            capability: "service profile".into(),
        })
    }

    pub(super) fn normalized_host_config(&self) -> Result<NormalizedHostConfig, (i32, String)> {
        let empty_config = json!({});
        let value = self.host_config.as_ref().unwrap_or(&empty_config);
        let with_bundled_connectors = self
            .bundled_connector_config(value)
            .map_err(|error| (STATUS_INVALID_ARGUMENT, profile_startup_error(error)))?;
        let value = with_bundled_connectors.as_ref().unwrap_or(value);
        let envelope = HostConfigEnvelope::parse_managed(value).map_err(|error| {
            (
                STATUS_INVALID_ARGUMENT,
                profile_startup_error(error.to_core_error()),
            )
        })?;
        let protocol = self
            .port_bridge_protocol
            .as_deref()
            .map(PortBridgeProtocol::parse)
            .transpose()
            .map_err(|error| {
                (
                    STATUS_INVALID_ARGUMENT,
                    profile_startup_error(error.to_core_error()),
                )
            })?;
        HostConfigNormalizer::normalize(envelope, {
            let mut inputs = HostConfigInputs::default();
            inputs.egress_origins.clone_from(&self.egress_origins);
            inputs.allow_private_networks = self.allow_private_networks;
            inputs
                .port_bridge_endpoint
                .clone_from(&self.port_bridge_endpoint);
            inputs.port_bridge_token.clone_from(&self.port_bridge_token);
            inputs.port_bridge_protocol = protocol;
            inputs.result_reservation_ms = self.result_reservation_ms;
            inputs.managed_otlp = cfg!(feature = "service");
            inputs.redis_tls_egress = cfg!(feature = "service");
            inputs
        })
        .map_err(|error| {
            (
                STATUS_INVALID_ARGUMENT,
                profile_startup_error(error.to_core_error()),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::super::LoopbackOptions;
    use crate::STATUS_INVALID_ARGUMENT;

    fn options_with_host_config(host_config: Value) -> LoopbackOptions {
        LoopbackOptions {
            host_config: Some(host_config),
            ..LoopbackOptions::default()
        }
    }

    #[test]
    fn managed_bridge_uses_a_default_retained_payload_limit_and_accepts_an_override() {
        let defaulted = LoopbackOptions::default()
            .normalized_host_config()
            .expect("managed bridge defaults normalize");
        let explicit = options_with_host_config(json!({
            "limits": { "retainedPayloadBytes": 4096 }
        }))
        .normalized_host_config()
        .expect("managed bridge override normalizes");

        assert!(
            defaulted
                .engine_runtime
                .limits
                .retained_payload_bytes
                .is_some_and(|limit| limit > 0)
        );
        assert_eq!(
            explicit.engine_runtime.limits.retained_payload_bytes,
            Some(4096)
        );
    }

    #[test]
    fn native_loopback_rejects_non_loopback_engine_listeners_before_bind() {
        let cases = [
            json!({
                "listener": {"grpcBind": "0.0.0.0:4317"}
            }),
            json!({
                "listener": {"httpBind": "0.0.0.0:4318"}
            }),
            json!({
                "listener": {"allowNonLoopback": true}
            }),
        ];

        for host_config in cases {
            let error = options_with_host_config(host_config)
                .validate()
                .expect_err("native loopback listeners must stay private");
            assert_eq!(error.0, STATUS_INVALID_ARGUMENT);
            assert!(error.1.contains("requires loopback listener addresses"));
        }
    }

    #[test]
    fn native_loopback_rejects_a_non_loopback_admin_listener_before_bind() {
        let options = options_with_host_config(json!({
            "admin": {
                "enabled": true,
                "listen": "0.0.0.0:4319",
                "policy": {
                    "token": "a".repeat(64),
                    "roles": {"host": "host_administrator"}
                }
            }
        }));

        let error = options
            .validate()
            .expect_err("native admin listener must stay private");

        assert_eq!(error.0, STATUS_INVALID_ARGUMENT);
        assert!(error.1.contains("requires loopback listener addresses"));
    }

    #[test]
    fn native_loopback_accepts_loopback_listener_addresses() {
        let options = options_with_host_config(json!({
            "listener": {
                "grpcBind": "127.0.0.1:4317",
                "httpBind": "[::1]:4318",
                "allowNonLoopback": false
            }
        }));

        assert!(options.validate().is_ok());
    }
}
