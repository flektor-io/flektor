use crate::host_support::ports::is_sha256_digest;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::ArtifactRef;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QualityAction {
    Fail,
    Warn,
    Quarantine,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QualityGate {
    pub name: String,
    pub action: QualityAction,
    pub max_invalid_rows: Option<u64>,
}

impl QualityGate {
    pub fn validate(&self, invalid_rows: u64) -> Result<QualityAction, CoreError> {
        if self.name.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "quality gate name is required".into(),
            });
        }
        if self
            .max_invalid_rows
            .is_some_and(|limit| invalid_rows > limit)
        {
            return Ok(self.action.clone());
        }
        Ok(QualityAction::Warn)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaPolicy {
    Strict,
    BackwardCompatible,
    DeclaredCoercion,
}

impl SchemaPolicy {
    pub const fn accepts_schema_change(&self, compatible: bool, explicitly_declared: bool) -> bool {
        match self {
            Self::Strict => compatible,
            Self::BackwardCompatible => compatible,
            Self::DeclaredCoercion => compatible || explicitly_declared,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeadLetterRecord {
    pub batch_key: String,
    pub row_digest: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<ArtifactRef>,
}

impl DeadLetterRecord {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.batch_key.trim().is_empty()
            || !is_sha256_digest(&self.row_digest)
            || self.reason.trim().is_empty()
        {
            return Err(CoreError::Message {
                message: "dead-letter record requires batch, row digest and reason".into(),
            });
        }
        if let Some(artifact) = &self.artifact {
            artifact.validate()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::host_support::data_plane::etl::quality::{
        DeadLetterRecord, QualityAction, QualityGate, SchemaPolicy,
    };

    #[test]
    fn quality_gates_schema_policies_and_dead_letters_cover_boundaries() {
        // Arrange
        let fail = QualityGate {
            name: "quality".into(),
            action: QualityAction::Fail,
            max_invalid_rows: Some(1),
        };
        let strict = SchemaPolicy::Strict;
        let coercion = SchemaPolicy::DeclaredCoercion;
        let record = DeadLetterRecord {
            batch_key: "batch".into(),
            row_digest: format!("sha256:{}", "a".repeat(64)),
            reason: "invalid".into(),
            artifact: None,
        };

        // Act
        let fail_action = fail.validate(2);
        let warn_action = fail.validate(1);
        let valid_record = record.validate();
        let invalid_record = DeadLetterRecord {
            row_digest: "bad".into(),
            ..record
        };

        // Assert
        assert_eq!(fail_action.expect("action"), QualityAction::Fail);
        assert_eq!(warn_action.expect("action"), QualityAction::Warn);
        assert!(valid_record.is_ok());
        assert!(invalid_record.validate().is_err());
        assert!(strict.accepts_schema_change(true, false));
        assert!(!strict.accepts_schema_change(false, true));
        assert!(coercion.accepts_schema_change(false, true));
        assert!(!coercion.accepts_schema_change(false, false));
        assert!(
            QualityGate {
                name: " ".into(),
                action: QualityAction::Warn,
                max_invalid_rows: None
            }
            .validate(0)
            .is_err()
        );
    }
}
