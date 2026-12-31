use std::env;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{
    ArtifactStorePort, AssetResolverPort, BlobStorePort, ConfigProvider, RuntimeProfilePort,
    SchemaResolverPort, SecretRef,
};
#[cfg(feature = "audit")]
use flektor_host::HostArchive;
#[cfg(feature = "audit")]
use flektor_host::business_audit::BusinessAudit;
use flektor_host::host::AdapterBundle;
use flektor_host::objects_s3::{
    BlobUploadRelay, PostgresAssetRegistry, PostgresCatalogStore, PostgresConfigProvider,
    PostgresRuntimeProfileStore, PostgresSchemaRegistry, S3AddressingStyle, S3ArtifactCleanupRelay,
    S3ArtifactStore, S3BlobStore, S3Client, S3CredentialHandles, S3CredentialProvider,
    S3MaintenanceResource, S3Options, S3SecretHandleCredentials, S3ServerSideEncryption,
    S3WorkloadIdentityCredentials,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBlobReferenceRegistry, PostgresModule, PostgresStorage, PostgresStorageError,
};
use url::Url;

use crate::host::sections::SectionContext;
use crate::host::{
    HostObjectStorageComponent, HostS3Addressing, HostS3Encryption, HostS3ObjectStorageOptions,
};

const RELAY_BATCH: usize = 64;
/// Multipart uploads without a part for this long belong to a writer that is gone.
const STALE_UPLOAD_AGE: Duration = Duration::from_secs(60 * 60);

/// Builds the S3 provider from its settings.
pub(super) struct S3Composition;

impl S3Composition {
    pub(super) async fn compose(
        options: &HostS3ObjectStorageOptions,
        mut adapters: AdapterBundle,
        context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        let storage = context
            .storage
            .as_ref()
            .ok_or_else(|| CoreError::CapabilityUnavailable {
                capability: "PostgreSQL durability".into(),
            })?;
        Self::require_artifacts_module(storage)?;
        let client = S3Client::with_credentials(
            Self::client_options(options)?,
            Self::credentials(options, context)?,
        )?;
        let mut uploads = None;
        let mut cleanup = None;
        if options.uses(HostObjectStorageComponent::Blobs) {
            let references =
                PostgresBlobReferenceRegistry::new(storage.clone()).map_err(Self::storage_error)?;
            let blobs = S3BlobStore::new(client.clone(), references);
            uploads = Some(BlobUploadRelay::with_unique_consumer(
                blobs.clone(),
                RELAY_BATCH,
            )?);
            let blobs: Arc<dyn BlobStorePort> = Arc::new(blobs);
            adapters = adapters.port("blob_store", blobs);
        }
        if options.uses(HostObjectStorageComponent::Artifacts) {
            let artifacts = S3ArtifactStore::new(client.clone(), storage.clone())
                .map_err(Self::storage_error)?;
            cleanup = Some(S3ArtifactCleanupRelay::new(
                artifacts.clone(),
                STALE_UPLOAD_AGE,
                RELAY_BATCH,
            )?);
            adapters = Self::compose_archive(adapters, storage, &artifacts, context)?;
            let artifacts: Arc<dyn ArtifactStorePort> = Arc::new(artifacts);
            adapters = adapters.port("artifact_store", artifacts);
        }
        if options.uses(HostObjectStorageComponent::Catalogs) {
            let catalog = PostgresCatalogStore::new(storage.clone(), client.clone())
                .map_err(Self::storage_error)?;
            let config: Arc<dyn ConfigProvider> =
                Arc::new(PostgresConfigProvider::new(catalog.clone()));
            let schemas: Arc<dyn SchemaResolverPort> =
                Arc::new(PostgresSchemaRegistry::new(catalog.clone()));
            let assets: Arc<dyn AssetResolverPort> =
                Arc::new(PostgresAssetRegistry::new(catalog.clone()));
            let profiles: Arc<dyn RuntimeProfilePort> =
                Arc::new(PostgresRuntimeProfileStore::new(catalog, None));
            adapters = adapters
                .port("config", config)
                .port("schema_registry", schemas)
                .port("asset_registry", assets)
                .port("runtime_profiles", profiles);
        }
        let maintenance = S3MaintenanceResource::new(client, uploads, cleanup);
        maintenance.verify().await?;
        Ok(adapters.resource(Arc::new(maintenance)))
    }

    /// The `retention` module and the business audit make the artifacts an execution archive.
    #[cfg(feature = "audit")]
    fn compose_archive(
        adapters: AdapterBundle,
        storage: &PostgresStorage,
        artifacts: &S3ArtifactStore,
        context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        if !storage
            .options()
            .modules()
            .contains(PostgresModule::Retention)
        {
            return Ok(adapters);
        }
        let Some(audit) = adapters
            .configured_business_audit()
            .map(BusinessAudit::store)
        else {
            return Ok(adapters);
        };
        HostArchive::compose(
            adapters,
            storage.clone(),
            artifacts.clone(),
            audit,
            context.retention.clone(),
        )
    }

    #[cfg(not(feature = "audit"))]
    fn compose_archive(
        adapters: AdapterBundle,
        _storage: &PostgresStorage,
        _artifacts: &S3ArtifactStore,
        _context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        Ok(adapters)
    }

    fn require_artifacts_module(storage: &PostgresStorage) -> Result<(), CoreError> {
        if storage
            .options()
            .modules()
            .contains(PostgresModule::Artifacts)
        {
            return Ok(());
        }
        Err(Self::storage_error(PostgresStorageError::MissingModule {
            module: PostgresModule::Artifacts,
        }))
    }

    fn storage_error(error: PostgresStorageError) -> CoreError {
        error.into()
    }

    fn invalid(reason: &'static str) -> CoreError {
        CoreError::InvalidCommand {
            reason: reason.into(),
        }
    }

    fn client_options(options: &HostS3ObjectStorageOptions) -> Result<S3Options, CoreError> {
        let endpoint = Url::parse(&options.endpoint)
            .map_err(|_| Self::invalid("objectStorage.endpoint is invalid"))?;
        let mut client = S3Options::new(endpoint, options.region.clone(), options.bucket.clone());
        if let Some(prefix) = &options.prefix {
            client.prefix.clone_from(prefix);
        }
        if options.addressing == Some(HostS3Addressing::VirtualHosted) {
            client.addressing = S3AddressingStyle::VirtualHosted;
        }
        client.server_side_encryption =
            options
                .server_side_encryption
                .map(|encryption| match encryption {
                    HostS3Encryption::Aes256 => S3ServerSideEncryption::Aes256,
                    HostS3Encryption::AwsKms => S3ServerSideEncryption::AwsKms,
                });
        client.kms_key_id.clone_from(&options.kms_key_id);
        if let Some(timeout) = options.timeout_ms {
            client.timeout = Duration::from_millis(timeout);
        }
        if let Some(max_retries) = options.max_retries {
            client.max_retries = max_retries;
        }
        if let Some(part_size) = options.part_size_bytes {
            client.part_size = part_size;
        }
        if let Some(max_blob_bytes) = options.max_blob_bytes {
            client.max_blob_bytes = max_blob_bytes;
        }
        Ok(client)
    }

    fn credentials(
        options: &HostS3ObjectStorageOptions,
        context: &SectionContext<'_>,
    ) -> Result<Arc<dyn S3CredentialProvider>, CoreError> {
        match (&options.access_key, &options.secret_key) {
            (Some(access_key), Some(secret_key)) => {
                let handle = |secret: &SecretRef| {
                    if secret.r#type != "secret_ref" {
                        return Err(Self::invalid(
                            "objectStorage credentials must be secret references",
                        ));
                    }
                    Ok(secret.reference.clone())
                };
                let mut provider = S3SecretHandleCredentials::new(
                    S3CredentialHandles {
                        access_key: handle(access_key)?,
                        secret_key: handle(secret_key)?,
                    },
                    Arc::clone(&context.secrets),
                );
                if let Some(token) = &options.session_token {
                    provider = provider.with_session_token(handle(token)?);
                }
                Ok(Arc::new(provider))
            }
            (None, None) if options.session_token.is_none() => Self::workload_identity(options),
            _ => Err(Self::invalid(
                "objectStorage needs both accessKey and secretKey, or neither",
            )),
        }
    }

    /// Reads the variables that EKS and ECS set on a workload that has an identity.
    #[expect(
        clippy::disallowed_methods,
        reason = "The adapter composition root captures the identity that the platform projects."
    )]
    fn workload_identity(
        options: &HostS3ObjectStorageOptions,
    ) -> Result<Arc<dyn S3CredentialProvider>, CoreError> {
        let variable = |name: &str| env::var(name).ok().filter(|value| !value.is_empty());
        let parse = |value: &str| {
            Url::parse(value).map_err(|_| Self::invalid("credential endpoint is invalid"))
        };
        if let (Some(role), Some(token_file)) = (
            variable("AWS_ROLE_ARN"),
            variable("AWS_WEB_IDENTITY_TOKEN_FILE"),
        ) {
            let endpoint = match &options.sts_endpoint {
                Some(endpoint) => parse(endpoint)?,
                None => parse(&format!("https://sts.{}.amazonaws.com/", options.region))?,
            };
            let session =
                variable("AWS_ROLE_SESSION_NAME").unwrap_or_else(|| "flektor-host".into());
            return Ok(Arc::new(S3WorkloadIdentityCredentials::web_identity(
                endpoint, role, session, token_file,
            )?));
        }
        let endpoint = variable("AWS_CONTAINER_CREDENTIALS_FULL_URI").or_else(|| {
            variable("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
                .map(|path| format!("http://169.254.170.2{path}"))
        });
        let Some(endpoint) = endpoint else {
            return Err(Self::invalid(
                "objectStorage has no accessKey and the workload has no identity",
            ));
        };
        Ok(Arc::new(S3WorkloadIdentityCredentials::container(
            parse(&endpoint)?,
            variable("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE").map(PathBuf::from),
        )?))
    }
}
