use crate::host_support::data_plane::CdcProfile;
use crate::host_support::data_plane::etl::batch::SourceSnapshot;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::ArtifactRef;
use flektor_runtime::adapters::service::cdc::CdcPosition;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeduplicationScope {
    DestinationObject,
    Pipeline,
    Shard,
}

impl DeduplicationScope {
    pub const fn covers_rebalance(&self) -> bool {
        !matches!(self, Self::Shard)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChangePosition {
    pub source_id: String,
    pub shard: String,
    pub offset: Vec<u8>,
    pub source_version: String,
}

impl ChangePosition {
    pub fn from_cdc(position: &CdcPosition) -> Result<Self, CoreError> {
        let position = Self {
            source_id: position.source_id.clone(),
            shard: position.shard.clone(),
            offset: position.offset.clone(),
            source_version: position.source_version.clone(),
        };
        position.validate()?;
        Ok(position)
    }

    pub fn to_cdc(&self) -> CdcPosition {
        CdcPosition {
            source_id: self.source_id.clone(),
            shard: self.shard.clone(),
            offset: self.offset.clone(),
            source_version: self.source_version.clone(),
        }
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.offset.is_empty()
            || [&self.source_id, &self.shard, &self.source_version]
                .iter()
                .any(|value| value.trim().is_empty())
        {
            return Err(CoreError::Message {
                message: "change position fields must not be empty".into(),
            });
        }
        Ok(())
    }

    pub fn comparable_with(&self, other: &Self) -> bool {
        self.source_id == other.source_id
            && self.shard == other.shard
            && self.source_version == other.source_version
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChangeBatch {
    pub source_id: String,
    pub shard: String,
    pub epoch: i64,
    pub start_exclusive: ChangePosition,
    pub end_inclusive: ChangePosition,
    pub source_snapshot: SourceSnapshot,
    pub artifact: ArtifactRef,
    pub batch_key: String,
    pub change_count: u64,
    pub deduplication_scope: DeduplicationScope,
}

impl ChangeBatch {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.start_exclusive.validate()?;
        self.end_inclusive.validate()?;
        self.artifact.validate()?;
        if self.epoch <= 0 || self.batch_key.trim().is_empty() || self.change_count == 0 {
            return Err(CoreError::Message {
                message: "change batch requires positive epoch/count and batch_key".into(),
            });
        }
        if !self.start_exclusive.comparable_with(&self.end_inclusive)
            || self.source_id != self.start_exclusive.source_id
            || self.shard != self.start_exclusive.shard
            || self.start_exclusive.source_version != self.end_inclusive.source_version
        {
            return Err(CoreError::Message {
                message: "change batch positions are not comparable".into(),
            });
        }
        Ok(())
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn validate_for(&self, profile: CdcProfile) -> Result<(), CoreError> {
        self.validate()?;
        if matches!(profile, CdcProfile::Consumer) && !self.deduplication_scope.covers_rebalance() {
            return Err(CoreError::Message {
                message: "cdc-consumer requires deduplication scope covering rebalance".into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::host_support::data_plane::cdc::position::{ChangePosition, DeduplicationScope};
    use flektor_runtime::adapters::service::cdc::CdcPosition;

    #[test]
    fn wire_contract_rejects_epoch_on_change_position() {
        // Arrange
        let payload = serde_json::json!({
            "sourceId": "db",
            "shard": "0",
            "offset": [1, 2],
            "sourceVersion": "v1",
            "epoch": 7
        });

        // Act
        let result = serde_json::from_value::<ChangePosition>(payload);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn positions_round_trip_and_reject_missing_identity() {
        // Arrange
        let cdc = CdcPosition {
            source_id: "orders".into(),
            shard: "0".into(),
            offset: vec![1, 2],
            source_version: "v1".into(),
        };
        let position = ChangePosition::from_cdc(&cdc).expect("position");

        // Act
        let round_trip = position.to_cdc();
        let mut invalid = position.clone();
        invalid.offset.clear();
        let invalid_result = invalid.validate();
        let mut different = position.clone();
        different.source_version = "v2".into();

        // Assert
        assert_eq!(round_trip, cdc);
        assert!(invalid_result.is_err());
        assert!(!position.comparable_with(&different));
        assert!(DeduplicationScope::DestinationObject.covers_rebalance());
        assert!(DeduplicationScope::Pipeline.covers_rebalance());
        assert!(!DeduplicationScope::Shard.covers_rebalance());
    }
}
