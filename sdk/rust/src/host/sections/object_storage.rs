use std::net::IpAddr;
#[cfg(feature = "s3")]
use std::time::Duration;

use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{DEFAULT_BLOB_MAX_BYTES, SecretRef};
use flektor_host::host::AdapterBundle;
#[cfg(feature = "s3")]
use flektor_host::objects_s3::{S3AddressingStyle, S3Options, S3ServerSideEncryption};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::host::HostConfigError;
use crate::host::sections::SectionContext;

#[cfg(all(feature = "s3", not(target_arch = "wasm32")))]
mod s3;

/// The object storage backend.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase")]
#[non_exhaustive]
pub enum HostObjectStorageOptions {
    /// The `s3` provider.
    S3(Box<HostS3ObjectStorageOptions>),
}

/// A part of the Host that keeps its data in the object store.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum HostObjectStorageComponent {
    /// Payloads that workflows move out of their state.
    Blobs,
    /// Artifacts and their manifests.
    Artifacts,
    /// Workflow configuration, schemas, assets, and runtime profiles.
    Catalogs,
}

/// How the bucket is addressed in request URLs.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum HostS3Addressing {
    /// The bucket is the first segment of the path.
    #[default]
    Path,
    /// The bucket is a subdomain of the endpoint.
    VirtualHosted,
}

/// The server-side encryption that every object is written with.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub enum HostS3Encryption {
    /// SSE-S3.
    #[serde(rename = "AES256")]
    Aes256,
    /// SSE-KMS.
    #[serde(rename = "aws:kms")]
    AwsKms,
}

/// The settings of S3-compatible storage.
///
/// With `accessKey` and `secretKey`, requests are signed with those keys. Without them, the Host
/// uses the identity of its workload: the web identity token of IAM roles for service accounts, or
/// the credential agent of EKS Pod Identity and ECS.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostS3ObjectStorageOptions {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    /// Prefix of every object key. Defaults to `flektor/v1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub addressing: Option<HostS3Addressing>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key: Option<SecretRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_key: Option<SecretRef>,
    /// The session token of a temporary access key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token: Option<SecretRef>,
    /// The token service of the workload identity. Defaults to the regional AWS STS endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sts_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_side_encryption: Option<HostS3Encryption>,
    /// The key of SSE-KMS. Without it, S3 uses the AWS managed key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kms_key_id: Option<String>,
    /// The parts of the Host that use the store. Defaults to all of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub components: Option<Vec<HostObjectStorageComponent>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub part_size_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_blob_bytes: Option<usize>,
}

impl HostS3ObjectStorageOptions {
    /// Creates the settings of a bucket with the default limits.
    pub fn new(
        endpoint: impl Into<String>,
        region: impl Into<String>,
        bucket: impl Into<String>,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            region: region.into(),
            bucket: bucket.into(),
            prefix: None,
            addressing: None,
            access_key: None,
            secret_key: None,
            session_token: None,
            sts_endpoint: None,
            server_side_encryption: None,
            kms_key_id: None,
            components: None,
            timeout_ms: None,
            max_retries: None,
            part_size_bytes: None,
            max_blob_bytes: None,
        }
    }

    /// Sets the prefix used for every object key.
    #[must_use]
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    /// Sets how the bucket is addressed in request URLs.
    #[must_use]
    pub fn with_addressing(mut self, addressing: HostS3Addressing) -> Self {
        self.addressing = Some(addressing);
        self
    }

    /// Sets the access-key secret reference.
    #[must_use]
    pub fn with_access_key(mut self, access_key: SecretRef) -> Self {
        self.access_key = Some(access_key);
        self
    }

    /// Sets the secret-key secret reference.
    #[must_use]
    pub fn with_secret_key(mut self, secret_key: SecretRef) -> Self {
        self.secret_key = Some(secret_key);
        self
    }

    /// Sets the temporary session-token secret reference.
    #[must_use]
    pub fn with_session_token(mut self, session_token: SecretRef) -> Self {
        self.session_token = Some(session_token);
        self
    }

    /// Sets the workload-identity token service endpoint.
    #[must_use]
    pub fn with_sts_endpoint(mut self, sts_endpoint: impl Into<String>) -> Self {
        self.sts_endpoint = Some(sts_endpoint.into());
        self
    }

    /// Sets server-side encryption for every object.
    #[must_use]
    pub fn with_server_side_encryption(mut self, encryption: HostS3Encryption) -> Self {
        self.server_side_encryption = Some(encryption);
        self
    }

    /// Sets the key used by SSE-KMS.
    #[must_use]
    pub fn with_kms_key_id(mut self, kms_key_id: impl Into<String>) -> Self {
        self.kms_key_id = Some(kms_key_id.into());
        self
    }

    /// Selects the parts of the Host that use this store.
    #[must_use]
    pub fn with_components(mut self, components: Vec<HostObjectStorageComponent>) -> Self {
        self.components = Some(components);
        self
    }

    /// Sets the request timeout in milliseconds.
    #[must_use]
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }

    /// Sets the maximum number of request retries.
    #[must_use]
    pub fn with_max_retries(mut self, max_retries: u8) -> Self {
        self.max_retries = Some(max_retries);
        self
    }

    /// Sets the multipart upload part size in bytes.
    #[must_use]
    pub fn with_part_size_bytes(mut self, part_size_bytes: usize) -> Self {
        self.part_size_bytes = Some(part_size_bytes);
        self
    }

    /// Sets the largest blob accepted by this store.
    #[must_use]
    pub fn with_max_blob_bytes(mut self, max_blob_bytes: usize) -> Self {
        self.max_blob_bytes = Some(max_blob_bytes);
        self
    }

    pub(crate) fn validate(&self) -> Result<(), HostConfigError> {
        let endpoint = Url::parse(&self.endpoint)
            .map_err(|_| HostConfigError::invalid("hostConfig.objectStorage.endpoint"))?;
        let endpoint_is_secure = is_secure_service_url(&endpoint);
        #[cfg(feature = "s3")]
        let provider_options_valid = {
            let mut client =
                S3Options::new(endpoint.clone(), self.region.clone(), self.bucket.clone());
            if let Some(prefix) = &self.prefix {
                client.prefix.clone_from(prefix);
            }
            if self.addressing == Some(HostS3Addressing::VirtualHosted) {
                client.addressing = S3AddressingStyle::VirtualHosted;
            }
            client.server_side_encryption =
                self.server_side_encryption
                    .map(|encryption| match encryption {
                        HostS3Encryption::Aes256 => S3ServerSideEncryption::Aes256,
                        HostS3Encryption::AwsKms => S3ServerSideEncryption::AwsKms,
                    });
            client.kms_key_id.clone_from(&self.kms_key_id);
            if let Some(timeout) = self.timeout_ms {
                client.timeout = Duration::from_millis(timeout);
            }
            if let Some(max_retries) = self.max_retries {
                client.max_retries = max_retries;
            }
            if let Some(part_size) = self.part_size_bytes {
                client.part_size = part_size;
            }
            if let Some(max_blob_bytes) = self.max_blob_bytes {
                client.max_blob_bytes = max_blob_bytes;
            }
            client.validate().is_ok()
        };
        #[cfg(not(feature = "s3"))]
        let provider_options_valid = true;
        let valid_prefix = self.prefix.as_ref().is_none_or(|prefix| {
            !prefix.starts_with('/') && !prefix.split('/').any(|part| matches!(part, "." | ".."))
        });
        let secret_refs = [
            self.access_key.as_ref(),
            self.secret_key.as_ref(),
            self.session_token.as_ref(),
        ];
        let unique_components = self.components.as_ref().is_none_or(|components| {
            components
                .iter()
                .enumerate()
                .all(|(index, component)| !components[..index].contains(component))
        });
        if !endpoint_is_secure
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || self.region.trim().is_empty()
            || self.bucket.trim().is_empty()
            || self.bucket.contains('/')
            || !valid_prefix
            || self.access_key.is_some() != self.secret_key.is_some()
            || self.session_token.is_some() && self.access_key.is_none()
            || secret_refs.into_iter().flatten().any(|secret| {
                secret.r#type != "secret_ref"
                    || secret.reference.trim().is_empty()
                    || secret.reference.chars().any(char::is_control)
            })
            || self.sts_endpoint.as_ref().is_some_and(|endpoint| {
                !Url::parse(endpoint).is_ok_and(|url| is_secure_service_url(&url))
            })
            || self.server_side_encryption != Some(HostS3Encryption::AwsKms)
                && self.kms_key_id.is_some()
            || self.kms_key_id.as_ref().is_some_and(|key| {
                key.is_empty()
                    || key.len() > 2_048
                    || !key.bytes().all(|byte| byte.is_ascii_graphic())
            })
            || !unique_components
            || self
                .addressing
                .is_some_and(|value| value == HostS3Addressing::VirtualHosted)
                && endpoint
                    .host_str()
                    .is_some_and(|host| host.trim_matches(['[', ']']).parse::<IpAddr>().is_ok())
            || self
                .timeout_ms
                .is_some_and(|value| value == 0 || value > 3_600_000)
            || self.max_retries.is_some_and(|value| value > 5)
            || self
                .part_size_bytes
                .is_some_and(|value| !(5 * 1024 * 1024..=64 * 1024 * 1024).contains(&value))
            || self
                .max_blob_bytes
                .is_some_and(|value| value == 0 || value > DEFAULT_BLOB_MAX_BYTES)
            || !provider_options_valid
        {
            return Err(HostConfigError::invalid("hostConfig.objectStorage"));
        }
        Ok(())
    }

    /// Reports whether the component keeps its data in this store.
    #[must_use]
    pub fn uses(&self, component: HostObjectStorageComponent) -> bool {
        self.components
            .as_ref()
            .is_none_or(|components| components.contains(&component))
    }
}

fn is_secure_service_url(url: &Url) -> bool {
    let loopback = url.host_str().is_some_and(|host| {
        let host = host.trim_matches(['[', ']']);
        host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
    });
    url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
        && (url.scheme() == "https" || url.scheme() == "http" && loopback)
}

impl HostObjectStorageOptions {
    /// Selects the S3-compatible object store.
    #[must_use]
    pub fn s3(options: HostS3ObjectStorageOptions) -> Self {
        Self::S3(Box::new(options))
    }

    pub(crate) fn validate(&self) -> Result<(), HostConfigError> {
        match self {
            Self::S3(options) => options.validate(),
        }
    }

    pub(crate) fn uses(&self, component: HostObjectStorageComponent) -> bool {
        match self {
            Self::S3(options) => options.uses(component),
        }
    }
}

impl HostObjectStorageOptions {
    /// Adds the provider to the adapters of the Host.
    pub(crate) async fn compose(
        &self,
        adapters: AdapterBundle,
        context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        match self {
            #[cfg(all(feature = "s3", not(target_arch = "wasm32")))]
            Self::S3(options) => s3::S3Composition::compose(options, adapters, context).await,
            #[cfg(not(all(feature = "s3", not(target_arch = "wasm32"))))]
            Self::S3(_) => {
                let _ = (adapters, context);
                Err(CoreError::CapabilityUnavailable {
                    capability: "s3 object storage".into(),
                })
            }
        }
    }
}

impl HostObjectStorageOptions {
    /// Stops a Host that cannot read what its database refers to.
    pub(super) async fn require_stored_references_are_readable(
        options: Option<&HostObjectStorageOptions>,
        context: &SectionContext<'_>,
    ) -> Result<(), CoreError> {
        #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
        if let Some(storage) = &context.storage {
            let stored =
                storage
                    .stored_object_references()
                    .await
                    .map_err(|_| CoreError::Store {
                        reason: "durable storage initialization failed".into(),
                    })?;
            let selected = |component| match options {
                Some(HostObjectStorageOptions::S3(options)) => options.uses(component),
                None => false,
            };
            let unreadable = [
                (stored.blobs, HostObjectStorageComponent::Blobs),
                (stored.artifacts, HostObjectStorageComponent::Artifacts),
                (stored.catalogs, HostObjectStorageComponent::Catalogs),
            ]
            .into_iter()
            .any(|(has_data, component)| has_data && !selected(component));
            if unreadable {
                return Err(CoreError::CapabilityUnavailable {
                    capability: "object storage for the references that the database holds".into(),
                });
            }
        }
        #[cfg(not(all(feature = "postgres", not(target_arch = "wasm32"))))]
        let _ = (options, context);
        Ok(())
    }
}
