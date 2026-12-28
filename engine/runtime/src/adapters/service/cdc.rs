use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CdcControlAction {
    Suspend,
    Wake,
    Reconnect,
    Cancel,
    Checkpoint,
}

impl CdcControlAction {
    pub const fn requires_checkpoint(&self) -> bool {
        matches!(self, Self::Checkpoint)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CdcControlRequest {
    pub subscription_id: String,
    pub pipeline_id: String,
    pub shard: String,
    pub epoch: i64,
    pub action: CdcControlAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<CdcPosition>,
}

impl CdcControlRequest {
    pub fn validate(&self) -> Result<(), CdcProtocolError> {
        for (value, field) in [
            (&self.subscription_id, "subscription_id"),
            (&self.pipeline_id, "pipeline_id"),
            (&self.shard, "shard"),
        ] {
            if value.trim().is_empty() {
                return Err(CdcProtocolError::MissingField(field));
            }
        }
        if self.epoch <= 0 {
            return Err(CdcProtocolError::InvalidEpoch);
        }
        if self.action.requires_checkpoint() != self.checkpoint.is_some() {
            return Err(CdcProtocolError::CheckpointRequired);
        }
        if let Some(checkpoint) = &self.checkpoint {
            checkpoint.validate()?;
            if checkpoint.source_id != self.pipeline_id || checkpoint.shard != self.shard {
                return Err(CdcProtocolError::PositionNotComparable);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CdcPosition {
    pub source_id: String,
    pub shard: String,
    pub offset: Vec<u8>,
    pub source_version: String,
}

impl CdcPosition {
    pub fn validate(&self) -> Result<(), CdcProtocolError> {
        if self.source_id.trim().is_empty()
            || self.shard.trim().is_empty()
            || self.offset.is_empty()
            || self.source_version.trim().is_empty()
        {
            return Err(CdcProtocolError::InvalidPosition);
        }
        Ok(())
    }

    pub fn comparable_with(&self, other: &Self) -> bool {
        self.source_id == other.source_id
            && self.shard == other.shard
            && self.source_version == other.source_version
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CdcProtocolError {
    #[error("<redacted> is required")]
    MissingField(&'static str),
    #[error("CDC epoch must be positive")]
    InvalidEpoch,
    #[error("checkpoint action requires a checkpoint and other actions forbid it")]
    CheckpointRequired,
    #[error("CDC position is invalid")]
    InvalidPosition,
    #[error("CDC positions are not comparable")]
    PositionNotComparable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CdcControlResponse {
    pub accepted: bool,
    pub epoch: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<CdcPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
}

impl CdcControlResponse {
    pub fn accepted(epoch: i64, checkpoint: Option<CdcPosition>) -> Self {
        Self {
            accepted: true,
            epoch,
            checkpoint,
            error_code: None,
        }
    }

    pub fn rejected(epoch: i64, error_code: impl Into<String>) -> Self {
        Self {
            accepted: false,
            epoch,
            checkpoint: None,
            error_code: Some(error_code.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::adapters::service::cdc::{
        CdcControlAction, CdcControlRequest, CdcControlResponse, CdcPosition, CdcProtocolError,
    };

    fn request(action: CdcControlAction) -> CdcControlRequest {
        CdcControlRequest {
            subscription_id: "subscription".into(),
            pipeline_id: "pipeline".into(),
            shard: "0".into(),
            epoch: 1,
            action,
            checkpoint: None,
        }
    }

    #[test]
    fn control_requests_validate_action_specific_checkpoints() {
        // Arrange
        let suspend = request(CdcControlAction::Suspend);
        let mut checkpoint = request(CdcControlAction::Checkpoint);
        checkpoint.checkpoint = Some(CdcPosition {
            source_id: "pipeline".into(),
            shard: "0".into(),
            offset: vec![1],
            source_version: "v1".into(),
        });

        // Act
        let suspend_result = suspend.validate();
        let missing_checkpoint_result = request(CdcControlAction::Checkpoint).validate();
        let checkpoint_result = checkpoint.validate();

        // Assert
        assert!(suspend_result.is_ok());
        assert_eq!(
            missing_checkpoint_result,
            Err(CdcProtocolError::CheckpointRequired)
        );
        assert!(checkpoint_result.is_ok());
    }

    #[test]
    fn positions_compare_without_epoch() {
        // Arrange
        let first = CdcPosition {
            source_id: "pipeline".into(),
            shard: "0".into(),
            offset: vec![1],
            source_version: "v1".into(),
        };
        let mut second = first.clone();
        second.offset = vec![2];

        // Act
        let comparable = first.comparable_with(&second);

        // Assert
        assert!(comparable);
    }

    #[test]
    fn control_requests_reject_missing_identity_epoch_and_positions() {
        // Arrange
        let mut missing_subscription = request(CdcControlAction::Suspend);
        missing_subscription.subscription_id.clear();
        let mut missing_pipeline = request(CdcControlAction::Suspend);
        missing_pipeline.pipeline_id.clear();
        let mut missing_shard = request(CdcControlAction::Suspend);
        missing_shard.shard.clear();
        let mut invalid_epoch = request(CdcControlAction::Suspend);
        invalid_epoch.epoch = 0;
        let mut invalid_position = request(CdcControlAction::Checkpoint);
        invalid_position.checkpoint = Some(CdcPosition {
            source_id: String::new(),
            shard: "0".into(),
            offset: vec![1],
            source_version: "v1".into(),
        });
        let mut mismatched_position = request(CdcControlAction::Checkpoint);
        mismatched_position.checkpoint = Some(CdcPosition {
            source_id: "other-pipeline".into(),
            shard: "0".into(),
            offset: vec![1],
            source_version: "v1".into(),
        });
        let mut forbidden_checkpoint = request(CdcControlAction::Suspend);
        forbidden_checkpoint.checkpoint = Some(CdcPosition {
            source_id: "pipeline".into(),
            shard: "0".into(),
            offset: vec![1],
            source_version: "v1".into(),
        });

        // Act
        let results = [
            missing_subscription.validate(),
            missing_pipeline.validate(),
            missing_shard.validate(),
            invalid_epoch.validate(),
            invalid_position.validate(),
            mismatched_position.validate(),
            forbidden_checkpoint.validate(),
        ];

        // Assert
        assert_eq!(
            results[0],
            Err(CdcProtocolError::MissingField("subscription_id"))
        );
        assert_eq!(
            results[1],
            Err(CdcProtocolError::MissingField("pipeline_id"))
        );
        assert_eq!(results[2], Err(CdcProtocolError::MissingField("shard")));
        assert_eq!(results[3], Err(CdcProtocolError::InvalidEpoch));
        assert_eq!(results[4], Err(CdcProtocolError::InvalidPosition));
        assert_eq!(results[5], Err(CdcProtocolError::PositionNotComparable));
        assert_eq!(results[6], Err(CdcProtocolError::CheckpointRequired));
        assert!(CdcControlAction::Checkpoint.requires_checkpoint());
        assert!(!CdcControlAction::Wake.requires_checkpoint());
    }

    #[test]
    fn cdc_responses_construct_and_round_trip_their_wire_shape() {
        // Arrange
        let checkpoint = CdcPosition {
            source_id: "pipeline".into(),
            shard: "0".into(),
            offset: vec![1, 2],
            source_version: "v1".into(),
        };

        // Act
        let accepted = CdcControlResponse::accepted(3, Some(checkpoint.clone()));
        let rejected = CdcControlResponse::rejected(4, "EPOCH_FENCED");
        let encoded = serde_json::to_value(&accepted).expect("accepted response");
        let decoded: CdcControlResponse = serde_json::from_value(encoded).expect("decode");

        // Assert
        assert_eq!(decoded, accepted);
        assert_eq!(accepted.epoch, 3);
        assert_eq!(accepted.checkpoint, Some(checkpoint));
        assert!(!rejected.accepted);
        assert_eq!(rejected.error_code.as_deref(), Some("EPOCH_FENCED"));
        assert!(rejected.checkpoint.is_none());
        assert_eq!(
            CdcPosition {
                source_id: "pipeline".into(),
                shard: "0".into(),
                offset: Vec::new(),
                source_version: "v1".into(),
            }
            .validate(),
            Err(CdcProtocolError::InvalidPosition)
        );
    }
}
