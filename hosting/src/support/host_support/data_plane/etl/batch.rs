use flektor_contracts::domain::error::CoreError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BatchIdentity {
    pub pipeline_id: String,
    pub logical_partition: String,
    pub source_snapshot: SourceSnapshot,
    pub start_position: SourcePosition,
    pub end_position: SourcePosition,
    pub destination_profile: String,
}

impl BatchIdentity {
    pub fn batch_key(&self) -> Result<String, CoreError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_error| CoreError::Message {
            message: format!("serialize batch identity: {error}", error = "<redacted>"),
        })?;
        let digest = Sha256::digest(bytes);
        Ok(format!("batch_{}", hex::encode(digest)))
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        for (value, name) in [
            (&self.pipeline_id, "pipeline_id"),
            (&self.logical_partition, "logical_partition"),
            (&self.destination_profile, "destination_profile"),
        ] {
            if value.trim().is_empty() {
                return Err(CoreError::Message {
                    message: format!("batch {name} must not be empty"),
                });
            }
        }
        self.start_position.validate()?;
        self.end_position.validate()?;
        if self.start_position.source_version != self.end_position.source_version {
            return Err(CoreError::Message {
                message: "batch positions must use the same source_version".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SourceSnapshot {
    Snapshot {
        id: String,
        #[serde(rename = "takenAt", alias = "taken_at")]
        taken_at: String,
    },
    NotAvailable {
        reason: String,
    },
}

impl SourceSnapshot {
    pub fn is_reproducible(&self) -> bool {
        matches!(self, Self::Snapshot { .. })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourcePosition {
    pub watermark: String,
    pub tie_breaker: String,
    pub source_version: String,
}

impl SourcePosition {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.watermark.is_empty()
            || self.tie_breaker.is_empty()
            || self.source_version.is_empty()
        {
            return Err(CoreError::Message {
                message: "source positions require watermark, tie_breaker and source_version"
                    .into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EtlRole {
    SqlQuery,
    SqlExtract,
    SqlLoad,
    DataRead,
    DataTransform,
    DataLoad,
    DataPreview,
}

impl EtlRole {
    pub const fn profile(&self) -> &'static str {
        match self {
            Self::SqlQuery => "sql.query.v1",
            Self::SqlExtract => "sql.extract.v1",
            Self::SqlLoad => "sql.load.v1",
            Self::DataRead => "data.read.v1",
            Self::DataTransform => "data.transform.v1",
            Self::DataLoad => "data.load.v1",
            Self::DataPreview => "data.preview.v1",
        }
    }

    pub const fn produces_artifact(&self) -> bool {
        matches!(
            self,
            Self::SqlExtract | Self::DataRead | Self::DataTransform
        )
    }
}

#[cfg(test)]
mod tests {
    use super::EtlRole;
    use crate::host_support::data_plane::etl::batch::{
        BatchIdentity, SourcePosition, SourceSnapshot,
    };

    fn position(offset: &str) -> SourcePosition {
        SourcePosition {
            watermark: offset.into(),
            tie_breaker: offset.into(),
            source_version: "v1".into(),
        }
    }

    #[test]
    fn batch_keys_are_stable_and_source_versions_cannot_cross() {
        // Arrange
        let identity = BatchIdentity {
            pipeline_id: "pipeline".into(),
            logical_partition: "shard-1".into(),
            source_snapshot: SourceSnapshot::Snapshot {
                id: "snapshot".into(),
                taken_at: "2026-01-01T00:00:00Z".into(),
            },
            start_position: position("1"),
            end_position: position("2"),
            destination_profile: "warehouse".into(),
        };

        // Act
        let first_key = identity.batch_key().expect("key");
        let second_key = identity.batch_key().expect("key");
        let mut invalid = identity.clone();
        invalid.end_position.source_version = "v2".into();
        let invalid_key = invalid.batch_key();

        // Assert
        assert_eq!(first_key, second_key);
        assert!(invalid_key.is_err());
    }

    #[test]
    fn snapshots_roles_and_empty_positions_cover_the_batch_contract() {
        // Arrange
        let snapshot = SourceSnapshot::Snapshot {
            id: "snapshot".into(),
            taken_at: "2026-01-01T00:00:00Z".into(),
        };
        let unavailable = SourceSnapshot::NotAvailable {
            reason: "source does not expose snapshots".into(),
        };
        let roles = [
            EtlRole::SqlQuery,
            EtlRole::SqlExtract,
            EtlRole::SqlLoad,
            EtlRole::DataRead,
            EtlRole::DataTransform,
            EtlRole::DataLoad,
            EtlRole::DataPreview,
        ];

        // Act
        let invalid = SourcePosition {
            watermark: String::new(),
            tie_breaker: "1".into(),
            source_version: "v1".into(),
        }
        .validate();

        // Assert
        assert!(snapshot.is_reproducible());
        assert!(!unavailable.is_reproducible());
        assert_eq!(roles[0].profile(), "sql.query.v1");
        assert!(roles[1].produces_artifact());
        assert!(roles[3].produces_artifact());
        assert!(roles[4].produces_artifact());
        assert!(!roles[2].produces_artifact());
        assert!(!roles[5].produces_artifact());
        assert!(!roles[6].produces_artifact());
        assert!(invalid.is_err());
    }
}
