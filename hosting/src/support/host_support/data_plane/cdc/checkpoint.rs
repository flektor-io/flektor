use crate::host_support::data_plane::cdc::position::ChangePosition;
use crate::host_support::data_plane::cdc::simulation::ChangeWindow;
use crate::host_support::data_plane::etl::batch::SourceSnapshot;
use flektor_contracts::domain::error::CoreError;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointRetentionPolicy {
    Fail,
    ReseedFromSnapshot,
    SkipWithRecord,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetentionGapRecord {
    pub source_id: String,
    pub shard: String,
    pub checkpoint: ChangePosition,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_from: Option<ChangePosition>,
    pub estimated_count: u64,
    pub recorded_at: String,
}

impl RetentionGapRecord {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.checkpoint.validate()?;
        if self.source_id.trim().is_empty()
            || self.shard.trim().is_empty()
            || self.checkpoint.source_id != self.source_id
            || self.checkpoint.shard != self.shard
            || self.recorded_at.trim().is_empty()
        {
            return Err(CoreError::Message {
                message: "retention gap does not belong to its source".into(),
            });
        }
        if let Some(position) = &self.available_from {
            position.validate()?;
            if position.source_id != self.source_id || position.shard != self.shard {
                return Err(CoreError::Message {
                    message: "retention gap available position does not belong to its source"
                        .into(),
                });
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckpointRecovery {
    Continue(ChangeWindow),
    Fail,
    Reseed {
        snapshot: SourceSnapshot,
    },
    Skip {
        window: ChangeWindow,

        gap: Box<RetentionGapRecord>,
    },
}

#[cfg(test)]
mod tests {
    use crate::host_support::data_plane::ChangePosition;
    use crate::host_support::data_plane::cdc::checkpoint::{
        CheckpointRetentionPolicy, RetentionGapRecord,
    };

    fn position(source_id: &str, shard: &str) -> ChangePosition {
        ChangePosition {
            source_id: source_id.into(),
            shard: shard.into(),
            offset: vec![1],
            source_version: "v1".into(),
        }
    }

    #[test]
    fn retention_gap_validates_ownership_and_serializes_policies() {
        // Arrange
        let gap = RetentionGapRecord {
            source_id: "orders".into(),
            shard: "0".into(),
            checkpoint: position("orders", "0"),
            available_from: Some(position("orders", "0")),
            estimated_count: 3,
            recorded_at: "2026-01-01T00:00:00Z".into(),
        };

        // Act
        let serialized =
            serde_json::to_string(&CheckpointRetentionPolicy::SkipWithRecord).expect("policy");
        let valid = gap.validate();
        let mut invalid = gap;
        invalid.available_from.as_mut().expect("position").shard = "1".into();
        let invalid_result = invalid.validate();

        // Assert
        assert_eq!(serialized, "\"skip_with_record\"");
        assert!(valid.is_ok());
        assert!(invalid_result.is_err());
    }
}
