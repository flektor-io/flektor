use std::{collections::BTreeSet, sync::Arc};

use crate::storage_postgres_implementation::{
    PostgresModule, PostgresStorage, PostgresStorageError,
};
use async_trait::async_trait;
use bytes::Bytes;
use flektor_contracts::configuration::ResolvedSecret;
use flektor_contracts::domain::context::RuntimeProfileRef;
use flektor_contracts::domain::{
    context::{NodeContext, ProfileVersionSelector, RuntimeProfileBinding},
    error::CoreError,
    state::AssetRef,
    utils::{CanonicalJson, Component, JsonMap},
};
use flektor_contracts::ports::{
    AssetResolverPort, BlobRef, ConfigProvider, ProfileResolution, ResolvedAsset, ResolvedSchema,
    RuntimeProfilePort, SchemaRef, SchemaResolverPort,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::Row;

use crate::objects_s3::S3Client;

pub const MAX_CATALOG_PAYLOAD_BYTES: usize = 1024 * 1024;
pub const DEFAULT_CATALOG_PAYLOAD_BYTES: usize = MAX_CATALOG_PAYLOAD_BYTES;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CatalogOptions {
    pub max_payload_bytes: usize,
}

impl CatalogOptions {
    pub fn validate(self) -> Result<(), CoreError> {
        if self.max_payload_bytes == 0 || self.max_payload_bytes > MAX_CATALOG_PAYLOAD_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "catalog payload limit is outside supported bounds".into(),
            });
        }
        Ok(())
    }
}

impl Default for CatalogOptions {
    fn default() -> Self {
        Self {
            max_payload_bytes: DEFAULT_CATALOG_PAYLOAD_BYTES,
        }
    }
}

#[derive(Clone, Copy)]
struct CatalogLookup<'a> {
    kind: &'a str,
    scope_key: &'a str,
    namespace: &'a str,
    workflow_id: &'a str,
    object_id: &'a str,
}

#[derive(Clone, Copy)]
struct CatalogIdentity<'a> {
    lookup: CatalogLookup<'a>,
    version: u64,
}

#[derive(Clone)]
pub struct PostgresCatalogStore {
    storage: PostgresStorage,
    objects: S3Client,
    options: CatalogOptions,
}

impl PostgresCatalogStore {
    /// Creates a catalog store. It requires the `artifacts` module.
    pub fn new(storage: PostgresStorage, objects: S3Client) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Artifacts)?;
        Ok(Self {
            storage,
            objects,
            options: CatalogOptions::default(),
        })
    }

    pub fn with_options(
        storage: PostgresStorage,
        objects: S3Client,
        options: CatalogOptions,
    ) -> Result<Self, CoreError> {
        storage.require_module(PostgresModule::Artifacts)?;
        options.validate()?;
        Ok(Self {
            storage,
            objects,
            options,
        })
    }

    pub async fn publish_config(
        &self,
        context: &NodeContext,
        workflow_id: &str,
        config: JsonMap,
    ) -> Result<(), CoreError> {
        let namespace = context.execution.namespace.as_str();
        let scope_key = context.execution.scope.canonical_key();
        let identity = CatalogIdentity {
            lookup: CatalogLookup {
                kind: "config",
                scope_key: &scope_key,
                namespace,
                workflow_id: "",
                object_id: workflow_id,
            },
            version: 1,
        };
        self.publish(context, identity, Value::Object(config), true)
            .await
    }

    pub async fn publish_schema(
        &self,
        context: &NodeContext,
        reference: &SchemaRef,
        schema: JsonMap,
    ) -> Result<(), CoreError> {
        reference.validate()?;
        let value = Value::Object(schema);
        let digest = Self::canonical_digest(&value)?;
        if reference.digest.as_deref() != Some(digest.as_str()) {
            return Err(CoreError::InvalidCommand {
                reason: "schema payload digest does not match its reference".into(),
            });
        }
        let namespace = context.execution.namespace.as_str();
        let scope_key = context.execution.scope.canonical_key();
        self.publish(
            context,
            CatalogIdentity {
                lookup: CatalogLookup {
                    kind: "schema",
                    scope_key: &scope_key,
                    namespace,
                    workflow_id: "",
                    object_id: &reference.id,
                },
                version: reference.version,
            },
            value,
            false,
        )
        .await
    }

    pub async fn publish_asset(
        &self,
        context: &NodeContext,
        reference: &AssetRef,
        payload: Value,
    ) -> Result<(), CoreError> {
        reference.validate()?;
        let digest = Self::canonical_digest(&payload)?;
        if reference.digest.as_deref() != Some(digest.as_str()) {
            return Err(CoreError::InvalidCommand {
                reason: "asset payload digest does not match its reference".into(),
            });
        }
        let namespace = context.execution.namespace.as_str();
        let scope_key = context.execution.scope.canonical_key();
        self.publish(
            context,
            CatalogIdentity {
                lookup: CatalogLookup {
                    kind: "asset",
                    scope_key: &scope_key,
                    namespace,
                    workflow_id: "",
                    object_id: &reference.id,
                },
                version: reference.version,
            },
            payload,
            false,
        )
        .await
    }

    pub async fn publish_profile(
        &self,
        context: &NodeContext,
        resolution: &ProfileResolution,
        mut binding: RuntimeProfileBinding,
        config: JsonMap,
    ) -> Result<(), CoreError> {
        let version = binding.effective.version;
        if !resolution.selector.version.accepts(version)
            || resolution.selector.profile_id != binding.effective.profile_id
            || resolution.tenant != binding.effective.scope.tenant
            || binding
                .effective
                .scope
                .namespace
                .as_ref()
                .is_some_and(|namespace| namespace != &resolution.namespace)
            || Component::fingerprint(&config)? != binding.config_fingerprint
        {
            return Err(CoreError::InvalidCommand {
                reason: "runtime profile binding does not match its pinned configuration".into(),
            });
        }
        binding.requested = resolution.selector.clone();
        let namespace = resolution.namespace.as_str();
        let profile_identity = CatalogIdentity {
            lookup: CatalogLookup {
                kind: "profile",
                scope_key: &resolution.tenant,
                namespace,
                workflow_id: &resolution.workflow_id,
                object_id: &resolution.selector.profile_id,
            },
            version,
        };
        let binding_value = serde_json::to_value(&binding).map_err(|_| CoreError::Store {
            reason: "runtime profile binding could not be encoded".into(),
        })?;
        self.publish(context, profile_identity, binding_value, false)
            .await?;
        let config_id = Self::profile_config_id(&binding.effective);
        let config_namespace = binding
            .effective
            .scope
            .namespace
            .as_deref()
            .unwrap_or_default();
        self.publish(
            context,
            CatalogIdentity {
                lookup: CatalogLookup {
                    kind: "profile_config",
                    scope_key: &binding.effective.scope.tenant,
                    namespace: config_namespace,
                    workflow_id: "",
                    object_id: &config_id,
                },
                version,
            },
            Value::Object(config),
            false,
        )
        .await
    }

    async fn publish(
        &self,
        context: &NodeContext,
        identity: CatalogIdentity<'_>,
        value: Value,
        replace: bool,
    ) -> Result<(), CoreError> {
        let CatalogLookup {
            kind,
            scope_key,
            namespace,
            workflow_id,
            object_id,
        } = identity.lookup;
        let version = identity.version;
        if kind.is_empty()
            || scope_key.trim().is_empty()
            || object_id.trim().is_empty()
            || version == 0
            || object_id.len() > 256
            || scope_key.len() > 512
            || namespace.len() > 256
            || workflow_id.len() > 256
        {
            return Err(CoreError::InvalidCommand {
                reason: "catalog identity is invalid or exceeds its limit".into(),
            });
        }
        let canonical = CanonicalJson::canonicalize(&value);
        let payload = serde_json::to_vec(&canonical).map_err(|_| CoreError::Store {
            reason: "catalog payload could not be encoded".into(),
        })?;
        if payload.len() > self.options.max_payload_bytes {
            return Err(CoreError::InvalidCommand {
                reason: "catalog payload exceeds the configured limit".into(),
            });
        }
        let digest = BlobRef::content_hash(&payload);
        let key = self
            .objects
            .object_key(&Self::catalog_key(identity, &digest))?;
        self.objects
            .put_object(context, &key, Bytes::from(payload), "application/json")
            .await?;
        let now = context.authority_now();
        let version = i64::try_from(version).map_err(|_| CoreError::InvalidCommand {
            reason: "catalog version is out of range".into(),
        })?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| CoreError::Store {
                reason: "catalog metadata transaction failed".into(),
            })?;
        let insert = if replace {
            "INSERT INTO flektor_object_catalog_entries
             (kind, scope_key, namespace, workflow_id, object_id, object_version,
              object_key, payload_digest, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)
             ON CONFLICT (kind, scope_key, namespace, workflow_id, object_id, object_version)
             DO UPDATE SET object_key = EXCLUDED.object_key,
                           payload_digest = EXCLUDED.payload_digest,
                           updated_at = EXCLUDED.updated_at"
        } else {
            "INSERT INTO flektor_object_catalog_entries
             (kind, scope_key, namespace, workflow_id, object_id, object_version,
              object_key, payload_digest, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)
             ON CONFLICT (kind, scope_key, namespace, workflow_id, object_id, object_version)
             DO NOTHING"
        };
        sqlx::query(insert)
            .bind(kind)
            .bind(scope_key)
            .bind(namespace)
            .bind(workflow_id)
            .bind(object_id)
            .bind(version)
            .bind(&key)
            .bind(&digest)
            .bind(now)
            .execute(&mut *transaction)
            .await
            .map_err(|_| CoreError::Store {
                reason: "catalog metadata could not be saved".into(),
            })?;
        let stored_digest: String = sqlx::query_scalar(
            "SELECT payload_digest FROM flektor_object_catalog_entries
             WHERE kind = $1 AND scope_key = $2 AND namespace = $3 AND workflow_id = $4
               AND object_id = $5 AND object_version = $6 FOR UPDATE",
        )
        .bind(kind)
        .bind(scope_key)
        .bind(namespace)
        .bind(workflow_id)
        .bind(object_id)
        .bind(version)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| CoreError::Store {
            reason: "catalog metadata could not be read".into(),
        })?;
        if stored_digest != digest {
            return Err(CoreError::Store {
                reason: "catalog versions are immutable once published".into(),
            });
        }
        transaction.commit().await.map_err(|_| CoreError::Store {
            reason: "catalog metadata transaction failed".into(),
        })
    }

    async fn load_exact(
        &self,
        context: &NodeContext,
        identity: CatalogIdentity<'_>,
    ) -> Result<Option<Value>, CoreError> {
        let version = i64::try_from(identity.version).map_err(|_| CoreError::InvalidCommand {
            reason: "catalog version is out of range".into(),
        })?;
        let CatalogLookup {
            kind,
            scope_key,
            namespace,
            workflow_id,
            object_id,
        } = identity.lookup;
        let row = sqlx::query(
            "SELECT object_key, payload_digest FROM flektor_object_catalog_entries
             WHERE kind = $1 AND scope_key = $2 AND namespace = $3 AND workflow_id = $4
               AND object_id = $5 AND object_version = $6",
        )
        .bind(kind)
        .bind(scope_key)
        .bind(namespace)
        .bind(workflow_id)
        .bind(object_id)
        .bind(version)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| CoreError::Store {
            reason: "catalog metadata lookup failed".into(),
        })?;
        let Some(row) = row else {
            return Ok(None);
        };
        self.read_payload(
            context,
            row.try_get("object_key").map_err(|_| CoreError::Store {
                reason: "catalog metadata is invalid".into(),
            })?,
            row.try_get("payload_digest")
                .map_err(|_| CoreError::Store {
                    reason: "catalog metadata is invalid".into(),
                })?,
        )
        .await
        .map(Some)
    }

    async fn load_latest(
        &self,
        context: &NodeContext,
        lookup: CatalogLookup<'_>,
    ) -> Result<Option<(u64, Value)>, CoreError> {
        let CatalogLookup {
            kind,
            scope_key,
            namespace,
            workflow_id,
            object_id,
        } = lookup;
        let row = sqlx::query(
            "SELECT object_version, object_key, payload_digest
             FROM flektor_object_catalog_entries
             WHERE kind = $1 AND scope_key = $2 AND namespace = $3 AND workflow_id = $4
               AND object_id = $5
             ORDER BY object_version DESC LIMIT 1",
        )
        .bind(kind)
        .bind(scope_key)
        .bind(namespace)
        .bind(workflow_id)
        .bind(object_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| CoreError::Store {
            reason: "catalog metadata lookup failed".into(),
        })?;
        let Some(row) = row else {
            return Ok(None);
        };
        let version = u64::try_from(row.try_get::<i64, _>("object_version").map_err(|_| {
            CoreError::Store {
                reason: "catalog metadata is invalid".into(),
            }
        })?)
        .map_err(|_| CoreError::Store {
            reason: "catalog version is invalid".into(),
        })?;
        let value = self
            .read_payload(
                context,
                row.try_get("object_key").map_err(|_| CoreError::Store {
                    reason: "catalog metadata is invalid".into(),
                })?,
                row.try_get("payload_digest")
                    .map_err(|_| CoreError::Store {
                        reason: "catalog metadata is invalid".into(),
                    })?,
            )
            .await?;
        Ok(Some((version, value)))
    }

    async fn read_payload(
        &self,
        context: &NodeContext,
        key: String,
        expected_digest: String,
    ) -> Result<Value, CoreError> {
        let bytes = self
            .objects
            .get_object(context, &key, self.options.max_payload_bytes)
            .await?;
        if BlobRef::content_hash(&bytes) != expected_digest {
            return Err(CoreError::Store {
                reason: "catalog payload failed integrity verification".into(),
            });
        }
        serde_json::from_slice(&bytes).map_err(|_| CoreError::Store {
            reason: "catalog payload is invalid".into(),
        })
    }

    fn catalog_key(identity: CatalogIdentity<'_>, payload_digest: &str) -> String {
        let CatalogLookup {
            kind,
            scope_key,
            namespace,
            workflow_id,
            object_id,
        } = identity.lookup;
        let identity = format!(
            "{kind}\n{scope_key}\n{namespace}\n{workflow_id}\n{object_id}\n{}\n{payload_digest}",
            identity.version
        );
        let digest = hex::encode(Sha256::digest(identity.as_bytes()));
        format!("catalogs/{kind}/{digest}")
    }

    fn canonical_digest(value: &Value) -> Result<String, CoreError> {
        let canonical = CanonicalJson::canonicalize(value);
        let bytes = serde_json::to_vec(&canonical).map_err(|_| CoreError::Store {
            reason: "catalog payload could not be encoded".into(),
        })?;
        Ok(BlobRef::content_hash(&bytes))
    }

    fn profile_config_id(effective: &RuntimeProfileRef) -> String {
        format!("{}#{}", effective.profile_id, effective.fingerprint)
    }
}

#[derive(Clone)]
pub struct PostgresConfigProvider {
    catalog: PostgresCatalogStore,
}

impl PostgresConfigProvider {
    #[must_use]
    pub fn new(catalog: PostgresCatalogStore) -> Self {
        Self { catalog }
    }
}

#[async_trait]
impl ConfigProvider for PostgresConfigProvider {
    async fn load(&self, context: &NodeContext, workflow_id: &str) -> Result<JsonMap, CoreError> {
        let namespace = context.execution.namespace.as_str();
        let scope_key = context.execution.scope.canonical_key();
        let value = self
            .catalog
            .load_exact(
                context,
                CatalogIdentity {
                    lookup: CatalogLookup {
                        kind: "config",
                        scope_key: &scope_key,
                        namespace,
                        workflow_id: "",
                        object_id: workflow_id,
                    },
                    version: 1,
                },
            )
            .await?
            .ok_or_else(|| CoreError::Store {
                reason: "workflow config was not found".into(),
            })?;
        value.as_object().cloned().ok_or_else(|| CoreError::Store {
            reason: "workflow config is invalid".into(),
        })
    }
}

#[derive(Clone)]
pub struct PostgresSchemaRegistry {
    catalog: PostgresCatalogStore,
}

impl PostgresSchemaRegistry {
    #[must_use]
    pub fn new(catalog: PostgresCatalogStore) -> Self {
        Self { catalog }
    }
}

#[async_trait]
impl SchemaResolverPort for PostgresSchemaRegistry {
    async fn resolve(
        &self,
        context: &NodeContext,
        reference: &SchemaRef,
    ) -> Result<ResolvedSchema, CoreError> {
        reference.validate()?;
        let namespace = context.execution.namespace.as_str();
        let scope_key = context.execution.scope.canonical_key();
        let value = self
            .catalog
            .load_exact(
                context,
                CatalogIdentity {
                    lookup: CatalogLookup {
                        kind: "schema",
                        scope_key: &scope_key,
                        namespace,
                        workflow_id: "",
                        object_id: &reference.id,
                    },
                    version: reference.version,
                },
            )
            .await?
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "schema version was not found".into(),
            })?;
        let schema = value
            .as_object()
            .cloned()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "stored schema is invalid".into(),
            })?;
        let resolved = ResolvedSchema {
            reference: SchemaRef {
                id: reference.id.clone(),
                version: reference.version,
                digest: Some(Self::catalog_digest(&value)?),
            },
            schema,
        };
        resolved.verify(reference)?;
        Ok(resolved)
    }
}

impl PostgresSchemaRegistry {
    fn catalog_digest(value: &Value) -> Result<String, CoreError> {
        PostgresCatalogStore::canonical_digest(value)
    }
}

#[derive(Clone)]
pub struct PostgresAssetRegistry {
    catalog: PostgresCatalogStore,
}

impl PostgresAssetRegistry {
    #[must_use]
    pub fn new(catalog: PostgresCatalogStore) -> Self {
        Self { catalog }
    }
}

#[async_trait]
impl AssetResolverPort for PostgresAssetRegistry {
    async fn resolve(
        &self,
        context: &NodeContext,
        reference: &AssetRef,
    ) -> Result<ResolvedAsset, CoreError> {
        reference.validate()?;
        let namespace = context.execution.namespace.as_str();
        let scope_key = context.execution.scope.canonical_key();
        let payload = self
            .catalog
            .load_exact(
                context,
                CatalogIdentity {
                    lookup: CatalogLookup {
                        kind: "asset",
                        scope_key: &scope_key,
                        namespace,
                        workflow_id: "",
                        object_id: &reference.id,
                    },
                    version: reference.version,
                },
            )
            .await?
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "asset version was not found".into(),
            })?;
        let resolved = ResolvedAsset {
            reference: AssetRef {
                id: reference.id.clone(),
                version: reference.version,
                digest: Some(ResolvedAsset::payload_digest(&payload)?),
            },
            payload,
        };
        resolved.verify(reference)?;
        Ok(resolved)
    }
}

#[async_trait]
pub trait RuntimeProfileSecretResolver: Send + Sync {
    async fn resolve(
        &self,
        context: &NodeContext,
        binding: &RuntimeProfileBinding,
    ) -> Result<Vec<ResolvedSecret>, CoreError>;
}

#[derive(Clone)]
pub struct PostgresRuntimeProfileStore {
    catalog: PostgresCatalogStore,
    secrets: Option<Arc<dyn RuntimeProfileSecretResolver>>,
}

impl PostgresRuntimeProfileStore {
    #[must_use]
    pub fn new(
        catalog: PostgresCatalogStore,
        secrets: Option<Arc<dyn RuntimeProfileSecretResolver>>,
    ) -> Self {
        Self { catalog, secrets }
    }

    fn profile_config_id(effective: &RuntimeProfileRef) -> String {
        format!("{}#{}", effective.profile_id, effective.fingerprint)
    }

    async fn load_binding(
        &self,
        context: &NodeContext,
        request: &ProfileResolution,
    ) -> Result<Option<RuntimeProfileBinding>, CoreError> {
        let profile_id = request.selector.profile_id.as_str();
        let loaded = match &request.selector.version {
            ProfileVersionSelector::Pinned(version) => self
                .catalog
                .load_exact(
                    context,
                    CatalogIdentity {
                        lookup: CatalogLookup {
                            kind: "profile",
                            scope_key: &request.tenant,
                            namespace: &request.namespace,
                            workflow_id: &request.workflow_id,
                            object_id: profile_id,
                        },
                        version: *version,
                    },
                )
                .await?
                .map(|value| (*version, value)),
            ProfileVersionSelector::LatestAtAdmission => {
                self.catalog
                    .load_latest(
                        context,
                        CatalogLookup {
                            kind: "profile",
                            scope_key: &request.tenant,
                            namespace: &request.namespace,
                            workflow_id: &request.workflow_id,
                            object_id: profile_id,
                        },
                    )
                    .await?
            }
        };
        loaded
            .map(|(_, value)| {
                serde_json::from_value(value).map_err(|_| CoreError::Store {
                    reason: "runtime profile binding is invalid".into(),
                })
            })
            .transpose()
    }
}

#[async_trait]
impl RuntimeProfilePort for PostgresRuntimeProfileStore {
    async fn resolve(
        &self,
        context: &NodeContext,
        request: ProfileResolution,
    ) -> Result<RuntimeProfileBinding, CoreError> {
        request.selector.validate()?;
        let mut binding =
            self.load_binding(context, &request)
                .await?
                .ok_or_else(|| CoreError::Store {
                    reason: "runtime profile was not found".into(),
                })?;
        if binding.effective.profile_id != request.selector.profile_id
            || !request.selector.version.accepts(binding.effective.version)
            || binding.effective.scope.tenant != request.tenant
            || binding
                .effective
                .scope
                .namespace
                .as_ref()
                .is_some_and(|namespace| namespace != &request.namespace)
        {
            return Err(CoreError::Store {
                reason: "runtime profile binding does not match its catalog identity".into(),
            });
        }
        binding.requested = request.selector;
        Ok(binding)
    }

    async fn config(
        &self,
        context: &NodeContext,
        effective: &RuntimeProfileRef,
    ) -> Result<JsonMap, CoreError> {
        let namespace = effective.scope.namespace.as_deref().unwrap_or_default();
        let profile_config_id = Self::profile_config_id(effective);
        let value = self
            .catalog
            .load_exact(
                context,
                CatalogIdentity {
                    lookup: CatalogLookup {
                        kind: "profile_config",
                        scope_key: &effective.scope.tenant,
                        namespace,
                        workflow_id: "",
                        object_id: &profile_config_id,
                    },
                    version: effective.version,
                },
            )
            .await?
            .ok_or_else(|| CoreError::Store {
                reason: "runtime profile config was not found".into(),
            })?;
        value.as_object().cloned().ok_or_else(|| CoreError::Store {
            reason: "runtime profile config is invalid".into(),
        })
    }

    async fn open_secrets(
        &self,
        context: &NodeContext,
        binding: &RuntimeProfileBinding,
    ) -> Result<Vec<ResolvedSecret>, CoreError> {
        if binding.secret_refs.is_empty() {
            return Ok(Vec::new());
        }
        let resolved = self
            .secrets
            .as_ref()
            .ok_or_else(|| CoreError::Store {
                reason: "runtime profile secret resolver is unavailable".into(),
            })?
            .resolve(context, binding)
            .await?;
        let mut targets = BTreeSet::new();
        for secret in &resolved {
            if binding.secret_for_target(&secret.target_name).is_none()
                || !targets.insert(secret.target_name.as_str())
            {
                return Err(CoreError::SecretReferenceNotFound {
                    secret: secret.target_name.clone(),
                });
            }
        }
        if let Some(missing) = binding.secret_refs.iter().find(|reference| {
            reference.required && !targets.contains(reference.target_name.as_str())
        }) {
            return Err(CoreError::SecretReferenceNotFound {
                secret: missing.target_name.clone(),
            });
        }
        Ok(resolved)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CatalogIdentity, CatalogLookup, CatalogOptions, MAX_CATALOG_PAYLOAD_BYTES,
        PostgresCatalogStore,
    };

    #[test]
    fn catalog_payload_limit_accepts_supported_bounds() {
        // Arrange
        let default = CatalogOptions::default();
        let minimum = CatalogOptions {
            max_payload_bytes: 1,
        };

        // Act
        let default_result = default.validate();
        let minimum_result = minimum.validate();

        // Assert
        assert!(default_result.is_ok() && minimum_result.is_ok());
    }

    #[test]
    fn catalog_payload_limit_rejects_values_above_the_provider_maximum() {
        // Arrange
        let options = CatalogOptions {
            max_payload_bytes: MAX_CATALOG_PAYLOAD_BYTES + 1,
        };

        // Act
        let result = options.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn catalog_object_keys_hide_scope_and_object_identifiers() {
        // Arrange
        let scope = "customer-private";
        let object_id = "workflow-private";

        // Act
        let identity = CatalogIdentity {
            lookup: CatalogLookup {
                kind: "asset",
                scope_key: scope,
                namespace: "production",
                workflow_id: object_id,
                object_id: "asset-private",
            },
            version: 7,
        };
        let key = PostgresCatalogStore::catalog_key(identity, "sha256:abc");

        // Assert
        assert!(!key.contains(scope) && !key.contains(object_id));
    }
}
