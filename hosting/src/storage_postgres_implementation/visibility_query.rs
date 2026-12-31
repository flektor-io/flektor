use crate::storage_postgres_implementation::PostgresModule;
use crate::storage_postgres_implementation::PostgresStorageError;
use std::iter::once as IterOnce;
use std::sync::Arc;
use zeroize::Zeroizing;

use chrono::{DateTime, Duration, Utc};
use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
use flektor_contracts::ports::{
    ExecutionVisibilityQueryPort, IndexedExecutionSummary, VISIBILITY_COUNT_CAP,
    VisibilityAttributeOperator, VisibilityAttributeValue, VisibilityConsistency, VisibilityCount,
    VisibilityFilter, VisibilityOrder, VisibilityOrderDirection, VisibilityOrderKey,
    VisibilityQuery, VisibilityQueryError, VisibilityQueryPage, VisibilityTimeRange,
};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Postgres, QueryBuilder, Row, types::Json};

use crate::storage_postgres_implementation::PostgresStorage;
use crate::storage_postgres_implementation::query_keys::BindKeys;

type HmacSha256 = Hmac<Sha256>;
const CURSOR_LIFETIME: Duration = Duration::minutes(15);

#[derive(Clone)]
pub struct VisibilityCursorKeys {
    current: [u8; 32],
    previous: Option<[u8; 32]>,
}

impl VisibilityCursorKeys {
    /// Reads keys of 64 hexadecimal characters.
    pub fn from_hex(
        current: Vec<u8>,
        previous: Option<Vec<u8>>,
    ) -> Result<Self, PostgresStorageError> {
        let decode = |encoded: Vec<u8>| {
            let encoded = Zeroizing::new(encoded);
            let mut key = [0_u8; 32];
            hex::decode_to_slice(encoded.as_slice(), &mut key).map_err(|_| {
                PostgresStorageError::InvalidOption {
                    name: "visibility cursor key",
                }
            })?;
            Ok::<_, PostgresStorageError>(key)
        };
        Ok(Self::new(
            decode(current)?,
            previous.map(decode).transpose()?,
        ))
    }

    #[must_use]
    pub fn new(current: [u8; 32], previous: Option<[u8; 32]>) -> Self {
        Self { current, previous }
    }
}

#[derive(Clone)]
pub struct PostgresVisibilityQuery {
    storage: PostgresStorage,
    keys: Arc<VisibilityCursorKeys>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CursorClaims {
    scope_digest: String,
    filter_digest: String,
    order: VisibilityOrder,
    schema_revision: i64,
    expires_at: DateTime<Utc>,
    last_value: DateTime<Utc>,
    execution_id: String,
    run_id: String,
}

impl CursorClaims {
    fn encode(&self, key: &[u8; 32]) -> Result<String, VisibilityQueryError> {
        let payload = serde_json::to_vec(self).map_err(|_| VisibilityQueryError::Storage)?;
        let mut mac = HmacSha256::new_from_slice(key).map_err(|_| VisibilityQueryError::Storage)?;
        mac.update(&payload);
        Ok(format!(
            "v1.{}.{}",
            hex::encode(payload),
            hex::encode(mac.finalize().into_bytes())
        ))
    }

    fn decode(
        cursor: &str,
        keys: &VisibilityCursorKeys,
        now: DateTime<Utc>,
    ) -> Result<Self, VisibilityQueryError> {
        let mut parts = cursor.split('.');
        let (Some("v1"), Some(payload), Some(signature), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(VisibilityQueryError::InvalidCursor);
        };
        let payload = hex::decode(payload).map_err(|_| VisibilityQueryError::InvalidCursor)?;
        let signature = hex::decode(signature).map_err(|_| VisibilityQueryError::InvalidCursor)?;
        let valid = IterOnce(&keys.current)
            .chain(keys.previous.iter())
            .any(|key| {
                HmacSha256::new_from_slice(key).is_ok_and(|mut mac| {
                    mac.update(&payload);
                    mac.verify_slice(&signature).is_ok()
                })
            });
        if !valid {
            return Err(VisibilityQueryError::InvalidCursor);
        }
        let claims: Self =
            serde_json::from_slice(&payload).map_err(|_| VisibilityQueryError::InvalidCursor)?;
        if claims.expires_at <= now {
            return Err(VisibilityQueryError::InvalidCursor);
        }
        Ok(claims)
    }
}

impl PostgresVisibilityQuery {
    pub fn new(
        storage: PostgresStorage,
        keys: VisibilityCursorKeys,
    ) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Visibility)?;
        Ok(Self {
            storage,
            keys: Arc::new(keys),
        })
    }

    async fn snapshot(
        &self,
        scope: &ProductScope,
    ) -> Result<(i64, VisibilityConsistency), VisibilityQueryError> {
        let now = Utc::now();
        let row = sqlx::query(
            "SELECT enabled, indexed_through, schema_revision,
                    (SELECT MIN(created_at) FROM flektor_visibility_index_updates AS updates
                     WHERE updates.organization_id = scopes.organization_id
                       AND updates.project_id = scopes.project_id
                       AND updates.environment = scopes.environment
                       AND updates.indexed_at IS NULL) AS oldest_pending_at
             FROM flektor_visibility_scopes AS scopes
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
        )
        .bind_scope(scope)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| VisibilityQueryError::Storage)?
        .ok_or(VisibilityQueryError::Unavailable)?;
        let enabled: bool = row
            .try_get("enabled")
            .map_err(|_| VisibilityQueryError::Storage)?;
        if !enabled {
            return Err(VisibilityQueryError::Unavailable);
        }
        let indexed_through = u64::try_from(
            row.try_get::<i64, _>("indexed_through")
                .map_err(|_| VisibilityQueryError::Storage)?,
        )
        .map_err(|_| VisibilityQueryError::Storage)?;
        let schema_revision = row
            .try_get("schema_revision")
            .map_err(|_| VisibilityQueryError::Storage)?;
        let oldest_pending_at: Option<DateTime<Utc>> = row
            .try_get("oldest_pending_at")
            .map_err(|_| VisibilityQueryError::Storage)?;
        let lag_ms = oldest_pending_at
            .map(|oldest| now.signed_duration_since(oldest).num_milliseconds().max(0))
            .and_then(|lag| u64::try_from(lag).ok())
            .unwrap_or_default();
        Ok((
            schema_revision,
            VisibilityConsistency {
                indexed_through,
                read_at: now,
                lag_ms,
            },
        ))
    }

    async fn validate_attribute_schema(
        &self,
        scope: &ProductScope,
        filter: &VisibilityFilter,
    ) -> Result<(), VisibilityQueryError> {
        if filter.attributes.is_empty() {
            return Ok(());
        }
        let names: Vec<&str> = filter
            .attributes
            .iter()
            .map(|term| term.name.as_str())
            .collect();
        let mut query = QueryBuilder::<Postgres>::new(
            "SELECT DISTINCT attribute->>'name' AS name, attribute->>'valueType' AS value_type
             FROM flektor_visibility_attribute_schemas AS schemas,
                  jsonb_array_elements(schemas.schema_json->'attributes') AS attribute
             WHERE schemas.organization_id = ",
        );
        query
            .push_bind(scope.organization_id.clone())
            .push(" AND schemas.project_id = ")
            .push_bind(scope.project_id.clone())
            .push(" AND schemas.environment = ")
            .push_bind(scope.environment.clone())
            .push(" AND attribute->>'name' IN (");
        query.push_bind(names[0]);
        for name in names.iter().skip(1) {
            query.push(", ").push_bind(*name);
        }
        query.push(")");
        if !filter.workflow_ids.is_empty() {
            query.push(" AND schemas.workflow_id IN (");
            query.push_bind(filter.workflow_ids[0].clone());
            for workflow_id in filter.workflow_ids.iter().skip(1) {
                query.push(", ").push_bind(workflow_id.clone());
            }
            query.push(")");
        }
        let rows = query
            .build()
            .fetch_all(self.storage.pool())
            .await
            .map_err(|_| VisibilityQueryError::Storage)?;
        for term in &filter.attributes {
            let mut value_type = None;
            for row in &rows {
                let name: String = row
                    .try_get("name")
                    .map_err(|_| VisibilityQueryError::Storage)?;
                if name != term.name {
                    continue;
                }
                let found: String = row
                    .try_get("value_type")
                    .map_err(|_| VisibilityQueryError::Storage)?;
                if value_type.as_ref().is_some_and(|prior| prior != &found) {
                    return Err(VisibilityQueryError::InvalidFilter);
                }
                value_type = Some(found);
            }
            let valid = matches!(
                (value_type.as_deref(), &term.value, term.operator),
                (
                    Some("keyword"),
                    VisibilityAttributeValue::Keyword(_),
                    VisibilityAttributeOperator::Equal,
                ) | (Some("int"), VisibilityAttributeValue::Integer(_), _)
                    | (
                        Some("bool"),
                        VisibilityAttributeValue::Boolean(_),
                        VisibilityAttributeOperator::Equal,
                    )
                    | (Some("date_time"), VisibilityAttributeValue::DateTime(_), _)
            );
            if !valid {
                return Err(VisibilityQueryError::InvalidFilter);
            }
        }
        Ok(())
    }

    fn digests(
        scope: &ProductScope,
        filter: &VisibilityFilter,
    ) -> Result<(String, String), VisibilityQueryError> {
        let scope_bytes = serde_json::to_vec(scope).map_err(|_| VisibilityQueryError::Storage)?;
        let filter_bytes = serde_json::to_vec(filter).map_err(|_| VisibilityQueryError::Storage)?;
        Ok((
            hex::encode(Sha256::digest(scope_bytes)),
            hex::encode(Sha256::digest(filter_bytes)),
        ))
    }

    fn encode_cursor(&self, claims: &CursorClaims) -> Result<String, VisibilityQueryError> {
        claims.encode(&self.keys.current)
    }

    fn decode_cursor(&self, cursor: &str) -> Result<CursorClaims, VisibilityQueryError> {
        CursorClaims::decode(cursor, &self.keys, Utc::now())
    }

    fn append_filter(builder: &mut QueryBuilder<Postgres>, filter: &VisibilityFilter) {
        Self::append_any(builder, "i.workflow_id", &filter.workflow_ids);
        Self::append_any(builder, "i.workflow_version", &filter.workflow_versions);
        Self::append_any(
            builder,
            "i.pinned_workflow_version",
            &filter.pinned_workflow_versions,
        );
        Self::append_any(builder, "i.pinned_build_id", &filter.pinned_build_ids);
        Self::append_any(builder, "i.workflow_digest", &filter.workflow_digests);
        Self::append_any(builder, "i.status", &filter.statuses);
        Self::append_any(builder, "i.error_class", &filter.error_classes);
        Self::append_any(builder, "i.error_code", &filter.error_codes);
        if let Some(failed_node) = &filter.failed_node {
            builder
                .push(" AND i.failed_node = ")
                .push_bind(failed_node.clone());
        }
        if let Some(parent) = &filter.parent {
            builder
                .push(" AND (i.parent_execution_id, i.parent_run_id) = (")
                .push_bind(parent.execution_id.as_str())
                .push(", ")
                .push_bind(parent.run_id.as_str())
                .push(")");
        }
        Self::append_time_range(builder, "i.started_at", filter.started_at.as_ref());
        Self::append_time_range(builder, "i.updated_at", filter.updated_at.as_ref());
        Self::append_time_range(builder, "i.finished_at", filter.finished_at.as_ref());
        for term in &filter.attributes {
            let value = match &term.value {
                VisibilityAttributeValue::Keyword(value) => Value::String(value.clone()),
                VisibilityAttributeValue::Integer(value) => Value::from(*value),
                VisibilityAttributeValue::Boolean(value) => Value::from(*value),
                VisibilityAttributeValue::DateTime(value) => {
                    Value::String(value.to_utc().to_rfc3339())
                }
            };
            let operator = match term.operator {
                VisibilityAttributeOperator::Equal => "=",
                VisibilityAttributeOperator::LessThan => "<",
                VisibilityAttributeOperator::LessThanOrEqual => "<=",
                VisibilityAttributeOperator::GreaterThan => ">",
                VisibilityAttributeOperator::GreaterThanOrEqual => ">=",
            };
            builder
                .push(" AND i.attributes -> ")
                .push_bind(term.name.clone())
                .push(" ")
                .push(operator)
                .push(" ")
                .push_bind(Json(value));
        }
    }

    fn append_any(builder: &mut QueryBuilder<Postgres>, column: &str, values: &[String]) {
        if values.is_empty() {
            return;
        }
        builder.push(" AND ").push(column).push(" IN (");
        builder.push_bind(values[0].clone());
        for value in values.iter().skip(1) {
            builder.push(", ").push_bind(value.clone());
        }
        builder.push(")");
    }

    fn append_time_range(
        builder: &mut QueryBuilder<Postgres>,
        column: &str,
        range: Option<&VisibilityTimeRange>,
    ) {
        let Some(range) = range else {
            return;
        };
        if let Some(from) = range.from {
            builder
                .push(" AND ")
                .push(column)
                .push(" >= ")
                .push_bind(from);
        }
        if let Some(to) = range.to {
            builder
                .push(" AND ")
                .push(column)
                .push(" <= ")
                .push_bind(to);
        }
    }

    fn order_column(order: VisibilityOrder) -> &'static str {
        match order.key {
            VisibilityOrderKey::StartedAt => "i.started_at",
            VisibilityOrderKey::UpdatedAt => "i.updated_at",
        }
    }

    fn order_direction(order: VisibilityOrder) -> &'static str {
        match order.direction {
            VisibilityOrderDirection::Ascending => "ASC",
            VisibilityOrderDirection::Descending => "DESC",
        }
    }

    async fn count_filtered(
        &self,
        scope: &ProductScope,
        filter: &VisibilityFilter,
    ) -> Result<u64, VisibilityQueryError> {
        let mut builder = QueryBuilder::<Postgres>::new(
            "SELECT COUNT(*)::BIGINT FROM (
                 SELECT 1 FROM flektor_execution_index AS i
                 WHERE i.organization_id = ",
        );
        builder
            .push_bind(scope.organization_id.clone())
            .push(" AND i.project_id = ")
            .push_bind(scope.project_id.clone())
            .push(" AND i.environment = ")
            .push_bind(scope.environment.clone())
            .push(" AND i.archived_at IS NULL");
        Self::append_filter(&mut builder, filter);
        builder
            .push(" LIMIT ")
            .push_bind(i64::try_from(VISIBILITY_COUNT_CAP + 1).unwrap_or(i64::MAX))
            .push(" ) AS bounded_count");
        let count: i64 = builder
            .build_query_scalar()
            .fetch_one(self.storage.pool())
            .await
            .map_err(|_| VisibilityQueryError::Storage)?;
        u64::try_from(count).map_err(|_| VisibilityQueryError::Storage)
    }
}

#[async_trait::async_trait]
impl ExecutionVisibilityQueryPort for PostgresVisibilityQuery {
    async fn query(
        &self,
        scope: &ProductScope,
        query: VisibilityQuery,
    ) -> Result<VisibilityQueryPage, VisibilityQueryError> {
        query
            .validate()
            .map_err(|_| VisibilityQueryError::InvalidFilter)?;
        scope
            .validate()
            .map_err(|_| VisibilityQueryError::InvalidFilter)?;
        self.validate_attribute_schema(scope, &query.filter).await?;
        let (schema_revision, consistency) = self.snapshot(scope).await?;
        let (scope_digest, filter_digest) = Self::digests(scope, &query.filter)?;
        let cursor = if let Some(cursor) = &query.cursor {
            let claims = self.decode_cursor(cursor)?;
            if claims.scope_digest != scope_digest
                || claims.filter_digest != filter_digest
                || claims.order != query.order
                || claims.schema_revision != schema_revision
            {
                return Err(VisibilityQueryError::InvalidCursor);
            }
            Some(claims)
        } else {
            None
        };
        let order_column = Self::order_column(query.order);
        let direction = Self::order_direction(query.order);
        let mut builder = QueryBuilder::<Postgres>::new(
            "SELECT i.execution_id, i.run_id, i.workflow_id, i.workflow_version,
                    i.pinned_workflow_version, i.pinned_build_id,
                    i.workflow_digest, i.status, i.source_revision, i.started_at,
                    i.updated_at, i.finished_at, i.parent_execution_id, i.parent_run_id,
                    i.error_class, i.error_code, i.failed_node, i.attributes
             FROM flektor_execution_index AS i
             WHERE i.organization_id = ",
        );
        builder
            .push_bind(scope.organization_id.clone())
            .push(" AND i.project_id = ")
            .push_bind(scope.project_id.clone())
            .push(" AND i.environment = ")
            .push_bind(scope.environment.clone())
            .push(" AND i.archived_at IS NULL");
        if query.order.key == VisibilityOrderKey::StartedAt {
            builder.push(" AND i.started_at IS NOT NULL");
        }
        Self::append_filter(&mut builder, &query.filter);
        if let Some(cursor) = &cursor {
            let comparison = match query.order.direction {
                VisibilityOrderDirection::Ascending => ">",
                VisibilityOrderDirection::Descending => "<",
            };
            builder
                .push(" AND (")
                .push(order_column)
                .push(" ")
                .push(comparison)
                .push(" ")
                .push_bind(cursor.last_value)
                .push(" OR (")
                .push(order_column)
                .push(" = ")
                .push_bind(cursor.last_value)
                .push(" AND (i.execution_id, i.run_id) > (")
                .push_bind(cursor.execution_id.clone())
                .push(", ")
                .push_bind(cursor.run_id.clone())
                .push(")))");
        }
        builder
            .push(" ORDER BY ")
            .push(order_column)
            .push(" ")
            .push(direction)
            .push(", i.execution_id ASC, i.run_id ASC LIMIT ")
            .push_bind(
                i64::try_from(query.page_size + 1)
                    .map_err(|_| VisibilityQueryError::InvalidFilter)?,
            );
        let rows = builder
            .build()
            .fetch_all(self.storage.pool())
            .await
            .map_err(|_| VisibilityQueryError::Storage)?;
        let has_more = rows.len() > query.page_size;
        let mut executions = Vec::with_capacity(rows.len().min(query.page_size));
        for row in rows.into_iter().take(query.page_size) {
            let parent_execution_id: Option<String> = row
                .try_get("parent_execution_id")
                .map_err(|_| VisibilityQueryError::Storage)?;
            let parent_run_id: Option<String> = row
                .try_get("parent_run_id")
                .map_err(|_| VisibilityQueryError::Storage)?;
            let parent = parent_execution_id
                .zip(parent_run_id)
                .map(|(execution_id, run_id)| ExecutionRef::new(execution_id, run_id))
                .transpose()
                .map_err(|_| VisibilityQueryError::Storage)?;
            let attributes: Json<Value> = row
                .try_get("attributes")
                .map_err(|_| VisibilityQueryError::Storage)?;
            let Value::Object(attributes) = attributes.0 else {
                return Err(VisibilityQueryError::Storage);
            };
            executions.push(IndexedExecutionSummary {
                execution: ExecutionRef::new(
                    row.try_get::<String, _>("execution_id")
                        .map_err(|_| VisibilityQueryError::Storage)?,
                    row.try_get::<String, _>("run_id")
                        .map_err(|_| VisibilityQueryError::Storage)?,
                )
                .map_err(|_| VisibilityQueryError::Storage)?,
                workflow_id: row
                    .try_get("workflow_id")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                workflow_version: row
                    .try_get("workflow_version")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                pinned_workflow_version: row
                    .try_get("pinned_workflow_version")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                pinned_build_id: row
                    .try_get("pinned_build_id")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                workflow_digest: row
                    .try_get("workflow_digest")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                status: row
                    .try_get("status")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                revision: row
                    .try_get("source_revision")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                started_at: row
                    .try_get("started_at")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                updated_at: row
                    .try_get("updated_at")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                finished_at: row
                    .try_get("finished_at")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                parent,
                error_class: row
                    .try_get("error_class")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                error_code: row
                    .try_get("error_code")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                failed_node: row
                    .try_get("failed_node")
                    .map_err(|_| VisibilityQueryError::Storage)?,
                attributes,
            });
        }
        let next_cursor = if has_more {
            executions
                .last()
                .map(|last| {
                    let last_value = match query.order.key {
                        VisibilityOrderKey::StartedAt => last.started_at,
                        VisibilityOrderKey::UpdatedAt => Some(last.updated_at),
                    };
                    let claims = CursorClaims {
                        scope_digest,
                        filter_digest,
                        order: query.order,
                        schema_revision,
                        expires_at: Utc::now() + CURSOR_LIFETIME,
                        last_value: last_value.unwrap_or(last.updated_at),
                        execution_id: last.execution.execution_id.to_string(),
                        run_id: last.execution.run_id.to_string(),
                    };
                    self.encode_cursor(&claims)
                })
                .transpose()?
        } else {
            None
        };
        Ok(VisibilityQueryPage {
            executions,
            next_cursor,
            consistency,
        })
    }

    async fn count(
        &self,
        scope: &ProductScope,
        filter: VisibilityFilter,
    ) -> Result<VisibilityCount, VisibilityQueryError> {
        filter
            .validate()
            .map_err(|_| VisibilityQueryError::InvalidFilter)?;
        scope
            .validate()
            .map_err(|_| VisibilityQueryError::InvalidFilter)?;
        self.validate_attribute_schema(scope, &filter).await?;
        let (_, consistency) = self.snapshot(scope).await?;
        let found = self.count_filtered(scope, &filter).await?;
        Ok(VisibilityCount {
            count: found.min(VISIBILITY_COUNT_CAP),
            at_least: found > VISIBILITY_COUNT_CAP,
            consistency,
        })
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, Utc};
    use flektor_contracts::ports::{
        VisibilityOrder, VisibilityOrderDirection, VisibilityOrderKey, VisibilityQueryError,
    };

    use super::{CursorClaims, VisibilityCursorKeys};

    fn claims(expires_at: chrono::DateTime<Utc>) -> CursorClaims {
        CursorClaims {
            scope_digest: "scope".into(),
            filter_digest: "filter".into(),
            order: VisibilityOrder {
                key: VisibilityOrderKey::UpdatedAt,
                direction: VisibilityOrderDirection::Descending,
            },
            schema_revision: 1,
            expires_at,
            last_value: Utc::now(),
            execution_id: "execution".into(),
            run_id: "run".into(),
        }
    }

    #[test]
    fn expired_visibility_cursor_is_rejected() {
        // Arrange
        let now = Utc::now();
        let keys = VisibilityCursorKeys::new([1; 32], None);
        let cursor = claims(now - Duration::seconds(1))
            .encode(&keys.current)
            .expect("cursor encoding");

        // Act
        let result = CursorClaims::decode(&cursor, &keys, now);

        // Assert
        assert!(matches!(result, Err(VisibilityQueryError::InvalidCursor)));
    }

    #[test]
    fn previous_visibility_cursor_key_remains_valid_during_rotation() {
        // Arrange
        let now = Utc::now();
        let old_keys = VisibilityCursorKeys::new([1; 32], None);
        let new_keys = VisibilityCursorKeys::new([2; 32], Some([1; 32]));
        let cursor = claims(now + Duration::minutes(1))
            .encode(&old_keys.current)
            .expect("cursor encoding");

        // Act
        let result = CursorClaims::decode(&cursor, &new_keys, now);

        // Assert
        assert!(result.is_ok());
    }
}
