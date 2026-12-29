use crate::domain::utils::JsonMap;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RepeatPolicyError {
    #[error("repeat.limit must be positive")]
    LimitMustBePositive,
    #[error("repeat.interval_ms must be positive when repeat.limit > 1")]
    IntervalMustBePositive,
    #[error("repeat.backoff_multiplier must be >= 1")]
    BackoffMustNotShrink,
    #[error("repeat.max_interval_ms must be >= repeat.interval_ms")]
    MaximumIntervalTooSmall,
    #[error("repeat.jitter must be between 0 and 1")]
    JitterOutOfRange,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepeatPolicy {
    pub mode: RepeatMode,
    pub condition: JsonMap,
    pub interval_ms: u64,
    #[serde(default)]
    pub backoff_multiplier: Option<f64>,
    #[serde(default)]
    pub max_interval_ms: Option<u64>,
    pub limit: u32,
    #[serde(default)]
    pub on_limit: OnRepeatLimit,
    #[serde(default)]
    pub jitter: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepeatMode {
    While,
    Until,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnRepeatLimit {
    #[default]
    Fail,
    Complete,
    Pause,
}

impl RepeatPolicy {
    pub fn validate(&self) -> Result<(), RepeatPolicyError> {
        if self.limit == 0 {
            return Err(RepeatPolicyError::LimitMustBePositive);
        }
        if self.limit > 1 && self.interval_ms == 0 {
            return Err(RepeatPolicyError::IntervalMustBePositive);
        }
        if self
            .backoff_multiplier
            .is_some_and(|multiplier| multiplier < 1.0)
        {
            return Err(RepeatPolicyError::BackoffMustNotShrink);
        }
        if self
            .max_interval_ms
            .is_some_and(|maximum| maximum < self.interval_ms)
        {
            return Err(RepeatPolicyError::MaximumIntervalTooSmall);
        }
        if self
            .jitter
            .is_some_and(|jitter| !(0.0..=1.0).contains(&jitter))
        {
            return Err(RepeatPolicyError::JitterOutOfRange);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{
        JsonMap, OnRepeatLimit, RepeatMode, RepeatPolicy, RepeatPolicyError,
    };

    fn policy() -> RepeatPolicy {
        RepeatPolicy {
            mode: RepeatMode::While,
            condition: JsonMap::new(),
            interval_ms: 10,
            backoff_multiplier: None,
            max_interval_ms: None,
            limit: 2,
            on_limit: OnRepeatLimit::default(),
            jitter: None,
        }
    }

    #[test]
    fn every_inconsistent_repeat_setting_is_rejected() {
        // Arrange
        let no_limit = RepeatPolicy {
            limit: 0,
            ..policy()
        };
        let no_interval = RepeatPolicy {
            interval_ms: 0,
            ..policy()
        };
        let shrinking_backoff = RepeatPolicy {
            backoff_multiplier: Some(0.5),
            ..policy()
        };
        let low_maximum = RepeatPolicy {
            max_interval_ms: Some(5),
            ..policy()
        };
        let wide_jitter = RepeatPolicy {
            jitter: Some(2.0),
            ..policy()
        };

        // Act
        let results = [
            no_limit.validate(),
            no_interval.validate(),
            shrinking_backoff.validate(),
            low_maximum.validate(),
            wide_jitter.validate(),
        ];

        // Assert
        assert!(results.iter().all(Result::is_err));
        assert_eq!(
            no_limit.validate(),
            Err(RepeatPolicyError::LimitMustBePositive)
        );
        assert_eq!(
            no_interval.validate(),
            Err(RepeatPolicyError::IntervalMustBePositive)
        );
        assert!(policy().validate().is_ok());
    }
}
