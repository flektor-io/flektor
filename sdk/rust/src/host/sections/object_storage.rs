use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::SecretRef;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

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

    /// Reports whether the component keeps its data in this store.
    #[must_use]
    pub fn uses(&self, component: HostObjectStorageComponent) -> bool {
        self.components
            .as_ref()
            .is_none_or(|components| components.contains(&component))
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
