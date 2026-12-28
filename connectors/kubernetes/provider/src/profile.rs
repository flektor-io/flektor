use std::collections::{BTreeMap, BTreeSet};

use flektor_kubernetes::KubernetesConfig;
use flektor_plugin_sdk::{ConnectorErrorKind, OperatorError};
use serde::Deserialize;
use serde_json::Value;
use url::Url;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ProfileDocument {
    allowed_api_servers: BTreeSet<String>,
    allowed_namespaces: BTreeMap<String, BTreeSet<String>>,
    kubeconfig_secret_handles: BTreeSet<String>,
    max_cpu_millicores: u32,
    max_memory_bytes: u64,
    #[serde(default)]
    allowed_secret_names: BTreeSet<String>,
    #[serde(default)]
    automount_service_account_token: bool,
    #[serde(default = "default_max_concurrent")]
    max_concurrent: u32,
}

const fn default_max_concurrent() -> u32 {
    1
}

#[derive(Clone, Debug)]
pub(crate) struct KubernetesProviderProfile {
    allowed_api_servers: BTreeSet<String>,
    allowed_namespaces: BTreeMap<String, BTreeSet<String>>,
    kubeconfig_secret_handles: BTreeSet<String>,
    max_cpu_millicores: u32,
    max_memory_bytes: u64,
    allowed_secret_names: BTreeSet<String>,
    automount_service_account_token: bool,
    max_concurrent: u32,
}

impl KubernetesProviderProfile {
    pub(crate) fn parse(value: Value) -> Result<Self, OperatorError> {
        let document: ProfileDocument =
            serde_json::from_value(value).map_err(|_| Self::denied())?;
        if document.allowed_api_servers.is_empty()
            || document.allowed_api_servers.len() > 32
            || document.allowed_namespaces.is_empty()
            || document.allowed_namespaces.len() > 64
            || document.kubeconfig_secret_handles.is_empty()
            || document.kubeconfig_secret_handles.len() > 32
            || document.max_cpu_millicores == 0
            || document.max_cpu_millicores > 64_000
            || document.max_memory_bytes == 0
            || document.max_memory_bytes > 68_719_476_736
            || document.allowed_secret_names.len() > 128
            || document.max_concurrent == 0
            || document.max_concurrent > 256
        {
            return Err(Self::denied());
        }

        let allowed_api_servers = document
            .allowed_api_servers
            .iter()
            .map(|server| Self::validate_api_server(server))
            .collect::<Result<BTreeSet<_>, _>>()?;
        if allowed_api_servers.len() != document.allowed_api_servers.len()
            || document
                .allowed_namespaces
                .iter()
                .any(|(namespace, accounts)| {
                    !Self::valid_dns_name(namespace, 63)
                        || accounts.is_empty()
                        || accounts.len() > 64
                        || accounts
                            .iter()
                            .any(|account| !Self::valid_dns_name(account, 63))
                })
            || document
                .kubeconfig_secret_handles
                .iter()
                .any(|handle| !Self::valid_secret_handle(handle))
            || document
                .allowed_secret_names
                .iter()
                .any(|name| !Self::valid_dns_name(name, 253))
        {
            return Err(Self::denied());
        }

        Ok(Self {
            allowed_api_servers,
            allowed_namespaces: document.allowed_namespaces,
            kubeconfig_secret_handles: document.kubeconfig_secret_handles,
            max_cpu_millicores: document.max_cpu_millicores,
            max_memory_bytes: document.max_memory_bytes,
            allowed_secret_names: document.allowed_secret_names,
            automount_service_account_token: document.automount_service_account_token,
            max_concurrent: document.max_concurrent,
        })
    }

    pub(crate) fn validate_config(
        &self,
        config: &KubernetesConfig,
        hermetic: bool,
    ) -> Result<String, OperatorError> {
        config.validate()?;
        if hermetic
            || !self
                .allowed_namespaces
                .get(&config.namespace)
                .is_some_and(|accounts| accounts.contains(&config.service_account_name))
        {
            return Err(Self::denied());
        }
        if config
            .secret_names
            .iter()
            .any(|name| !self.allowed_secret_names.contains(name))
        {
            return Err(Self::denied());
        }
        let handle = config
            .kubeconfig
            .as_deref()
            .and_then(|reference| reference.strip_prefix("@secret."))
            .filter(|handle| self.kubeconfig_secret_handles.contains(*handle))
            .ok_or_else(Self::denied)?;
        Ok(handle.to_owned())
    }

    pub(crate) fn allows_api_server(&self, url: &Url) -> bool {
        self.allowed_api_servers
            .contains(url.origin().ascii_serialization().as_str())
    }

    pub(crate) const fn max_cpu_millicores(&self) -> u32 {
        self.max_cpu_millicores
    }

    pub(crate) const fn max_memory_bytes(&self) -> u64 {
        self.max_memory_bytes
    }

    pub(crate) fn allows_secret(&self, name: &str) -> bool {
        self.allowed_secret_names.contains(name)
    }

    pub(crate) const fn automount_service_account_token(&self) -> bool {
        self.automount_service_account_token
    }

    pub(crate) const fn max_concurrent(&self) -> u32 {
        self.max_concurrent
    }

    fn validate_api_server(value: &str) -> Result<String, OperatorError> {
        let url = Url::parse(value).map_err(|_| Self::denied())?;
        if url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(Self::denied());
        }
        Ok(url.origin().ascii_serialization())
    }

    fn valid_secret_handle(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    }

    fn valid_dns_name(value: &str, maximum: usize) -> bool {
        value.len() <= maximum
            && !value.is_empty()
            && value.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && label.bytes().all(|byte| {
                        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'
                    })
                    && label
                        .as_bytes()
                        .first()
                        .is_some_and(u8::is_ascii_alphanumeric)
                    && label
                        .as_bytes()
                        .last()
                        .is_some_and(u8::is_ascii_alphanumeric)
            })
    }

    fn denied() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_POLICY_DENIED",
            "Kubernetes provider profile denied the request",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }
}

#[cfg(test)]
mod tests {
    use crate::provider_kubernetes::profile::KubernetesProviderProfile;
    use flektor_kubernetes::KubernetesConfig;
    use serde_json::json;

    fn settings() -> serde_json::Value {
        json!({
            "allowedApiServers": ["https://kube.example:6443"],
            "allowedNamespaces": {"jobs": ["flektor-worker"]},
            "kubeconfigSecretHandles": ["KUBECONFIG"],
            "maxCpuMillicores": 2000,
            "maxMemoryBytes": 1073741824
        })
    }

    fn config() -> KubernetesConfig {
        KubernetesConfig {
            image: "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            namespace: "jobs".into(),
            job_name: "batch".into(),
            service_account_name: "flektor-worker".into(),
            command: Vec::new(),
            args: Vec::new(),
            secret_names: Vec::new(),
            kubeconfig: Some("@secret.KUBECONFIG".into()),
            timeout_ms: 1_000,
            max_log_bytes: 64,
        }
    }

    #[test]
    fn profile_accepts_bounded_api_server_and_resource_ceilings() {
        // Arrange
        let value = settings();

        // Act
        let result = KubernetesProviderProfile::parse(value);

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn profile_rejects_unbounded_resources_or_non_tls_servers() {
        // Arrange
        let mut value = settings();
        value["maxMemoryBytes"] = json!(0);

        // Act
        let result = KubernetesProviderProfile::parse(value);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn profile_allows_only_configured_namespace_service_account_and_secret_handle() {
        // Arrange
        let profile = KubernetesProviderProfile::parse(settings()).expect("valid profile");

        // Act
        let result = profile.validate_config(&config(), false);

        // Assert
        assert!(matches!(result.as_deref(), Ok("KUBECONFIG")));
    }

    #[test]
    fn profile_denies_unlisted_service_account_and_hermetic_invocations() {
        // Arrange
        let profile = KubernetesProviderProfile::parse(settings()).expect("valid profile");
        let mut config = config();
        config.service_account_name = "default".into();

        // Act
        let service_account = profile.validate_config(&config, false);
        config.service_account_name = "flektor-worker".into();
        let hermetic = profile.validate_config(&config, true);

        // Assert
        assert_eq!(
            service_account.expect_err("service account denied").code,
            "EXTERNAL_POLICY_DENIED"
        );
        assert_eq!(
            hermetic.expect_err("hermetic execution denied").code,
            "EXTERNAL_POLICY_DENIED"
        );
    }
}
