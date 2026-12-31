//! S3-compatible object storage and PostgreSQL-backed blob references for Host infrastructure.

mod artifact;
mod blob;
mod catalog;
mod client;
mod credentials;
mod maintenance;
mod snapshot;

pub use artifact::{S3ArtifactCleanupRelay, S3ArtifactStore};
pub use blob::{BlobUploadRelay, S3BlobStore};
pub use catalog::{
    CatalogOptions, DEFAULT_CATALOG_PAYLOAD_BYTES, MAX_CATALOG_PAYLOAD_BYTES,
    PostgresAssetRegistry, PostgresCatalogStore, PostgresConfigProvider,
    PostgresRuntimeProfileStore, PostgresSchemaRegistry, RuntimeProfileSecretResolver,
};
pub use client::{
    DEFAULT_S3_MAX_RETRIES, DEFAULT_S3_MAX_RETRY_AFTER, DEFAULT_S3_PART_SIZE, DEFAULT_S3_TIMEOUT,
    MAX_S3_MAX_RETRIES, MAX_S3_PART_SIZE, MAX_S3_TIMEOUT, MIN_S3_PART_SIZE, MIN_S3_TIMEOUT,
    S3AddressingStyle, S3Client, S3CredentialHandles, S3ObjectPage, S3Options,
    S3ServerSideEncryption, S3UploadedPart,
};
pub use credentials::{
    S3CredentialProvider, S3Credentials, S3SecretHandleCredentials, S3WorkloadIdentityCredentials,
};
pub use maintenance::S3MaintenanceResource;
pub use snapshot::S3SnapshotStore;
