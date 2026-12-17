//! Typed query contracts for the derived live execution visibility projection.

use crate::domain::context::{ExecutionRef, ProductScope};
use crate::ports::runtime::ConnectorKey;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Maximum number of filters accepted by a visibility query.
pub const MAX_VISIBILITY_QUERY_TERMS: usize = 32;
/// Default number of results returned by a visibility query.
pub const DEFAULT_VISIBILITY_QUERY_PAGE_SIZE: u32 = 50;
/// Maximum number of results requested in one visibility query.
pub const MAX_VISIBILITY_QUERY_PAGE_SIZE: usize = 200;
/// Default per-tenant visibility query rate per minute.
pub const DEFAULT_VISIBILITY_QUERY_RATE_PER_MINUTE: usize = 60;
/// Maximum configurable per-tenant visibility query rate per minute.
pub const MAX_VISIBILITY_QUERY_RATE_PER_MINUTE: usize = 10_000;
/// Upper bound used for visibility counts that exceed exact reporting limits.
pub const VISIBILITY_COUNT_CAP: u64 = 10_000;
/// Whether the visibility projection is enabled by default.
pub const DEFAULT_VISIBILITY_ENABLED: bool = false;
/// Default tolerated projection lag in milliseconds.
pub const DEFAULT_VISIBILITY_LAG_THRESHOLD_MS: u64 = 30_000;
/// Maximum configurable projection lag threshold in milliseconds.
pub const MAX_VISIBILITY_LAG_THRESHOLD_MS: u64 = 3_600_000;
/// Default number of records rebuilt per second.
pub const DEFAULT_VISIBILITY_REBUILD_RATE: usize = 100;
/// Maximum configurable visibility rebuild rate per second.
pub const MAX_VISIBILITY_REBUILD_RATE: usize = 10_000;
/// Maximum number of indexed custom attributes.
pub const MAX_VISIBILITY_ATTRIBUTES: usize = 16;
/// Maximum UTF-8 byte length for an indexed custom attribute.
pub const MAX_VISIBILITY_ATTRIBUTE_BYTES: usize = 256;
/// Maximum distinct values tracked for one indexed attribute.
pub const MAX_VISIBILITY_CARDINALITY: usize = 1_000;
/// Default maximum number of indexed attributes.
pub const DEFAULT_VISIBILITY_MAX_ATTRIBUTES: usize = MAX_VISIBILITY_ATTRIBUTES;
/// Default maximum attribute name and value length in bytes.
pub const DEFAULT_VISIBILITY_MAX_ATTRIBUTE_BYTES: usize = MAX_VISIBILITY_ATTRIBUTE_BYTES;
/// Default maximum cardinality tracked for each attribute.
pub const DEFAULT_VISIBILITY_MAX_CARDINALITY: usize = MAX_VISIBILITY_CARDINALITY;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
/// Limits and enablement options for the derived execution visibility index.
pub struct VisibilityConfig {
    /// Whether visibility queries and indexing are enabled.
    pub enabled: bool,
    /// Maximum accepted projection lag before the index is considered stale.
    pub lag_threshold_ms: u64,
    /// Maximum number of source records rebuilt each second.
    pub rebuild_rate_per_second: usize,
    /// Maximum number of custom attributes indexed per execution.
    pub max_attributes: usize,
    /// Maximum attribute name or value size in bytes.
    pub max_attribute_bytes: usize,
    /// Maximum distinct values retained for one attribute.
    pub max_cardinality: usize,
    /// Maximum queries allowed per tenant per minute.
    pub query_rate_per_minute: usize,
    /// Maximum rows returned by one query page.
    pub query_max_page_size: usize,
    /// Maximum filter terms accepted by one query.
    pub query_max_terms: usize,
}

impl Default for VisibilityConfig {
    fn default() -> Self {
        Self {
            enabled: DEFAULT_VISIBILITY_ENABLED,
            lag_threshold_ms: DEFAULT_VISIBILITY_LAG_THRESHOLD_MS,
            rebuild_rate_per_second: DEFAULT_VISIBILITY_REBUILD_RATE,
            max_attributes: DEFAULT_VISIBILITY_MAX_ATTRIBUTES,
            max_attribute_bytes: DEFAULT_VISIBILITY_MAX_ATTRIBUTE_BYTES,
            max_cardinality: DEFAULT_VISIBILITY_MAX_CARDINALITY,
            query_rate_per_minute: DEFAULT_VISIBILITY_QUERY_RATE_PER_MINUTE,
            query_max_page_size: MAX_VISIBILITY_QUERY_PAGE_SIZE,
            query_max_terms: MAX_VISIBILITY_QUERY_TERMS,
        }
    }
}

mod redacted_attributes {
    use serde::ser::Error as SerializeError;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};
    use serde_json::{Map, Value};

    pub fn serialize<S>(value: &Map<String, Value>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let encoded = serde_json::to_string(value).map_err(SerializeError::custom)?;
        serializer.serialize_str(&encoded)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Map<String, Value>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = String::deserialize(deserializer)?;
        serde_json::from_str(&encoded).map_err(D::Error::custom)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
/// Comparison applied to one indexed visibility attribute.
pub enum VisibilityAttributeOperator {
    /// Attribute equals the supplied value.
    Equal,
    /// Attribute is less than the supplied value.
    LessThan,
    /// Attribute is less than or equal to the supplied value.
    LessThanOrEqual,
    /// Attribute is greater than the supplied value.
    GreaterThan,
    /// Attribute is greater than or equal to the supplied value.
    GreaterThanOrEqual,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
/// Typed scalar supported by an indexed visibility attribute.
pub enum VisibilityAttributeValue {
    /// Case-sensitive keyword value.
    Keyword(String),
    /// Signed integer value.
    Integer(i64),
    /// Boolean value.
    Boolean(bool),
    /// UTC date and time value.
    DateTime(DateTime<Utc>),
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// One typed filter condition on an indexed custom attribute.
pub struct VisibilityAttributeTerm {
    /// Indexed attribute name.
    pub name: String,
    /// Comparison to apply to the value.
    pub operator: VisibilityAttributeOperator,
    /// Typed value compared against the indexed attribute.
    pub value: VisibilityAttributeValue,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// Inclusive UTC bounds for one visibility timestamp filter.
pub struct VisibilityTimeRange {
    /// Earliest timestamp included in the range.
    pub from: Option<DateTime<Utc>>,
    /// Latest timestamp included in the range.
    pub to: Option<DateTime<Utc>>,
}

impl VisibilityTimeRange {
    /// Rejects a range whose lower bound is after its upper bound.
    pub fn validate(&self) -> Result<(), VisibilityQueryError> {
        if self.from.zip(self.to).is_some_and(|(from, to)| from > to) {
            return Err(VisibilityQueryError::InvalidFilter);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// Filter terms for selecting indexed workflow executions.
pub struct VisibilityFilter {
    /// Workflow identifiers to include.
    pub workflow_ids: Vec<String>,
    /// Workflow versions to include.
    pub workflow_versions: Vec<String>,
    /// Pinned workflow versions to include.
    pub pinned_workflow_versions: Vec<String>,
    /// Pinned deployment build identifiers to include.
    pub pinned_build_ids: Vec<String>,
    /// Workflow document digests to include.
    pub workflow_digests: Vec<String>,
    /// Workflow statuses to include.
    pub statuses: Vec<String>,
    /// Inclusive workflow start-time range.
    pub started_at: Option<VisibilityTimeRange>,
    /// Inclusive last-update time range.
    pub updated_at: Option<VisibilityTimeRange>,
    /// Inclusive completion-time range.
    pub finished_at: Option<VisibilityTimeRange>,
    /// Parent execution that owns the selected child executions.
    pub parent: Option<ExecutionRef>,
    /// Error classifications to include.
    pub error_classes: Vec<String>,
    /// Stable error codes to include.
    pub error_codes: Vec<String>,
    /// Failed workflow node identifier to include.
    pub failed_node: Option<String>,
    /// Typed custom attribute predicates to apply.
    pub attributes: Vec<VisibilityAttributeTerm>,
}

impl VisibilityFilter {
    /// Validates the filter using the default maximum number of terms.
    pub fn validate(&self) -> Result<(), VisibilityQueryError> {
        self.validate_with_max_terms(MAX_VISIBILITY_QUERY_TERMS)
    }

    /// Validates the filter using a caller-provided term limit capped by the contract maximum.
    pub fn validate_with_max_terms(&self, max_terms: usize) -> Result<(), VisibilityQueryError> {
        let terms = self.workflow_ids.len()
            + self.workflow_versions.len()
            + self.pinned_workflow_versions.len()
            + self.pinned_build_ids.len()
            + self.workflow_digests.len()
            + self.statuses.len()
            + usize::from(self.started_at.is_some())
            + usize::from(self.updated_at.is_some())
            + usize::from(self.finished_at.is_some())
            + usize::from(self.parent.is_some())
            + self.error_classes.len()
            + self.error_codes.len()
            + usize::from(self.failed_node.is_some())
            + self.attributes.len();
        if terms > max_terms.min(MAX_VISIBILITY_QUERY_TERMS)
            || self
                .workflow_ids
                .iter()
                .chain(&self.workflow_versions)
                .chain(&self.pinned_workflow_versions)
                .chain(&self.pinned_build_ids)
                .chain(&self.workflow_digests)
                .chain(&self.statuses)
                .chain(&self.error_classes)
                .chain(&self.error_codes)
                .chain(self.failed_node.iter())
                .any(|value| value.trim().is_empty() || value.len() > 256)
            || self.attributes.iter().any(|term| {
                term.name.trim().is_empty()
                    || term.name.len() > 256
                    || matches!(
                        (&term.operator, &term.value),
                        (
                            VisibilityAttributeOperator::LessThan
                                | VisibilityAttributeOperator::LessThanOrEqual
                                | VisibilityAttributeOperator::GreaterThan
                                | VisibilityAttributeOperator::GreaterThanOrEqual,
                            VisibilityAttributeValue::Boolean(_)
                        )
                    )
            })
        {
            return Err(VisibilityQueryError::InvalidFilter);
        }
        for range in [
            self.started_at.as_ref(),
            self.updated_at.as_ref(),
            self.finished_at.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            range.validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// Indexed execution field used to order query results.
pub enum VisibilityOrderKey {
    /// Time when the execution started.
    StartedAt,
    #[default]
    /// Time when the execution was last updated.
    UpdatedAt,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// Direction in which visibility query results are ordered.
pub enum VisibilityOrderDirection {
    /// Sort from the earliest or smallest value to the latest or largest.
    Ascending,
    #[default]
    /// Sort from the latest or largest value to the earliest or smallest.
    Descending,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// Sort key and direction for a visibility query.
pub struct VisibilityOrder {
    /// Indexed field used to order the results.
    pub key: VisibilityOrderKey,
    /// Ascending or descending sort direction.
    pub direction: VisibilityOrderDirection,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// Validated visibility filters, result ordering, and page cursor.
pub struct VisibilityQuery {
    /// Predicates used to select executions.
    pub filter: VisibilityFilter,
    /// Ordering applied to matching executions.
    pub order: VisibilityOrder,
    /// Maximum number of executions requested in the page.
    pub page_size: usize,
    /// Opaque continuation token from a previous page.
    pub cursor: Option<String>,
}

impl VisibilityQuery {
    /// Validates filters, page size, and continuation cursor bounds.
    pub fn validate(&self) -> Result<(), VisibilityQueryError> {
        self.filter.validate()?;
        if !(1..=MAX_VISIBILITY_QUERY_PAGE_SIZE).contains(&self.page_size) {
            return Err(VisibilityQueryError::InvalidFilter);
        }
        if self
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.len() > 2048)
        {
            return Err(VisibilityQueryError::InvalidCursor);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// Indexed execution fields returned by the visibility projection.
pub struct IndexedExecutionSummary {
    /// Stable identity of the execution.
    pub execution: ExecutionRef,
    /// Workflow identifier.
    pub workflow_id: String,
    /// Workflow version used to start the execution.
    pub workflow_version: String,
    /// Workflow version pinned to the execution.
    pub pinned_workflow_version: String,
    /// Deployment build pinned to the execution, if available.
    pub pinned_build_id: Option<String>,
    /// Digest of the workflow document.
    pub workflow_digest: String,
    /// Current workflow status.
    pub status: String,
    /// Current durable execution revision.
    pub revision: i64,
    /// Time when the execution started, if available.
    pub started_at: Option<DateTime<Utc>>,
    /// Time when the execution was last updated.
    pub updated_at: DateTime<Utc>,
    /// Time when the execution finished, if terminal.
    pub finished_at: Option<DateTime<Utc>>,
    /// Parent execution, when this is a child execution.
    pub parent: Option<ExecutionRef>,
    /// Error classification for the latest failure, if any.
    pub error_class: Option<String>,
    /// Stable error code for the latest failure, if any.
    pub error_code: Option<String>,
    /// Identifier of the node that failed, if any.
    pub failed_node: Option<String>,
    #[serde(rename = "redactedAttributesJson", with = "redacted_attributes")]
    /// Redacted custom attributes stored in the index.
    pub attributes: serde_json::Map<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// Watermark and lag reported for the visibility projection.
pub struct VisibilityConsistency {
    /// Highest source revision incorporated into the projection.
    pub indexed_through: u64,
    /// Time at which the projection consistency was measured.
    pub read_at: DateTime<Utc>,
    /// Measured lag between the source and projection in milliseconds.
    pub lag_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// One page of visibility results and its consistency watermark.
pub struct VisibilityQueryPage {
    /// Executions matching the query on this page.
    pub executions: Vec<IndexedExecutionSummary>,
    /// Opaque token for requesting the next page, when present.
    pub next_cursor: Option<String>,
    /// Projection watermark and lag observed for this page.
    pub consistency: VisibilityConsistency,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
/// Capped execution count and projection consistency for a visibility filter.
pub struct VisibilityCount {
    /// Number of matching executions, capped at the configured upper bound.
    pub count: u64,
    /// Whether the reported count reached or exceeded the cap.
    pub at_least: bool,
    /// Projection watermark and lag observed for the count.
    pub consistency: VisibilityConsistency,
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
/// Failure categories returned by live execution visibility queries.
pub enum VisibilityQueryError {
    #[error("live execution visibility is unavailable")]
    /// The visibility projection is disabled or unavailable.
    Unavailable,
    #[error("execution visibility query filter is invalid")]
    /// A filter, page size, or ordering value is invalid.
    InvalidFilter,
    #[error("execution visibility cursor is invalid or expired")]
    /// The cursor is invalid or its retention period has expired.
    InvalidCursor,
    #[error("execution visibility query rate limit exceeded")]
    /// The caller exceeded the configured query rate.
    RateLimited,
    #[error("execution visibility query failed")]
    /// The underlying visibility storage failed.
    Storage,
}

#[async_trait]
/// Queries the derived execution visibility projection within a product scope.
pub trait ExecutionVisibilityQueryPort: Send + Sync {
    /// Returns one page of matching execution summaries.
    async fn query(
        &self,
        scope: &ProductScope,
        query: VisibilityQuery,
    ) -> Result<VisibilityQueryPage, VisibilityQueryError>;

    /// Returns a capped count of executions matching a filter.
    async fn count(
        &self,
        scope: &ProductScope,
        filter: VisibilityFilter,
    ) -> Result<VisibilityCount, VisibilityQueryError>;
}

/// Connector name used to resolve the visibility query port.
pub const EXECUTION_VISIBILITY_QUERY_PORT_NAME: &str = "execution_visibility_query";

/// Connector key for the execution visibility query port.
pub struct ExecutionVisibilityQueryConnectorKey;

impl ConnectorKey for ExecutionVisibilityQueryConnectorKey {
    type Port = dyn ExecutionVisibilityQueryPort;

    const NAME: &'static str = EXECUTION_VISIBILITY_QUERY_PORT_NAME;
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use serde_json::json;

    use super::{
        MAX_VISIBILITY_QUERY_TERMS, VisibilityFilter, VisibilityOrder, VisibilityQuery,
        VisibilityQueryError, VisibilityTimeRange,
    };

    #[test]
    fn visibility_order_uses_shared_camel_case_values() {
        // Arrange
        let order = VisibilityOrder::default();

        // Act
        let serialized = serde_json::to_value(order).expect("visibility order serializes");

        // Assert
        assert_eq!(
            serialized,
            json!({"key": "updatedAt", "direction": "descending"})
        );
    }

    #[test]
    fn inverted_visibility_time_range_is_rejected() {
        // Arrange
        let filter = VisibilityFilter {
            started_at: Some(VisibilityTimeRange {
                from: Some(Utc.timestamp_opt(20, 0).single().expect("timestamp")),
                to: Some(Utc.timestamp_opt(10, 0).single().expect("timestamp")),
            }),
            ..VisibilityFilter::default()
        };

        // Act
        let result = filter.validate();

        // Assert
        assert_eq!(result, Err(VisibilityQueryError::InvalidFilter));
    }

    #[test]
    fn visibility_filter_term_limit_is_enforced() {
        // Arrange
        let filter = VisibilityFilter {
            workflow_ids: vec!["workflow".into(); MAX_VISIBILITY_QUERY_TERMS + 1],
            ..VisibilityFilter::default()
        };

        // Act
        let result = filter.validate();

        // Assert
        assert_eq!(result, Err(VisibilityQueryError::InvalidFilter));
    }

    #[test]
    fn pinned_version_and_build_terms_count_toward_visibility_limit() {
        // Arrange
        let filter = VisibilityFilter {
            pinned_workflow_versions: vec!["1.0.0".into()],
            pinned_build_ids: vec!["build-a".into()],
            ..VisibilityFilter::default()
        };

        // Act
        let result = filter.validate_with_max_terms(1);

        // Assert
        assert_eq!(result, Err(VisibilityQueryError::InvalidFilter));
    }

    #[test]
    fn valid_visibility_filter_is_accepted() {
        // Arrange
        let filter = VisibilityFilter {
            statuses: vec!["running".into()],
            updated_at: Some(VisibilityTimeRange {
                from: Some(Utc.timestamp_opt(10, 0).single().expect("timestamp")),
                to: Some(Utc.timestamp_opt(20, 0).single().expect("timestamp")),
            }),
            ..VisibilityFilter::default()
        };

        // Act
        let result = filter.validate();

        // Assert
        assert_eq!(result, Ok(()));
    }

    #[test]
    fn oversized_visibility_cursor_is_classified_as_invalid_cursor() {
        // Arrange
        let query = VisibilityQuery {
            filter: VisibilityFilter::default(),
            order: VisibilityOrder::default(),
            page_size: 50,
            cursor: Some("x".repeat(2049)),
        };

        // Act
        let result = query.validate();

        // Assert
        assert_eq!(result, Err(VisibilityQueryError::InvalidCursor));
    }
}
