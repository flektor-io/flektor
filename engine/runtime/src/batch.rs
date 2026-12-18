use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RowStatus {
    #[default]
    Pending,
    Running,
    Completed,
    Failed,
    Skipped,
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TransitionError {
    #[error("invalid bulk run transition")]
    InvalidTransition,
    #[error("bulk run source is unavailable")]
    SourceUnavailable,
    #[error("rate_limit_rps must be >= 0")]
    InvalidLimits,
}

impl RowStatus {
    pub fn transition(self, next: Self) -> Result<Self, TransitionError> {
        let valid = matches!(
            (self, next),
            (
                Self::Pending,
                Self::Running | Self::Skipped | Self::Cancelled
            ) | (
                Self::Running,
                Self::Completed | Self::Failed | Self::Cancelled
            ) | (Self::Failed, Self::Pending | Self::Cancelled)
                | (Self::Completed, Self::Completed)
                | (Self::Skipped, Self::Skipped)
                | (Self::Cancelled, Self::Cancelled)
        );
        if valid {
            Ok(next)
        } else {
            Err(TransitionError::InvalidTransition)
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Progress {
    pub total: u64,
    pub pending: u64,
    pub running: u64,
    pub completed: u64,
    pub failed: u64,
    pub skipped: u64,
    pub cancelled: u64,
}

impl Progress {
    pub fn terminal(&self) -> u64 {
        self.completed + self.failed + self.skipped + self.cancelled
    }
    pub fn percent(&self) -> f64 {
        if self.total == 0 {
            0.0
        } else {
            self.terminal() as f64 / self.total as f64 * 100.0
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BulkRunStatus {
    #[default]
    Draft,
    Running,
    Paused,
    Draining,
    Completed,
    Cancelled,
    Failed,
}

impl BulkRunStatus {
    pub fn transition(self, next: Self) -> Result<Self, TransitionError> {
        let valid = matches!(
            (self, next),
            (Self::Draft | Self::Failed, Self::Running | Self::Cancelled)
                | (
                    Self::Running,
                    Self::Paused
                        | Self::Draining
                        | Self::Cancelled
                        | Self::Failed
                        | Self::Completed
                )
                | (
                    Self::Paused,
                    Self::Running | Self::Cancelled | Self::Draining
                )
                | (
                    Self::Draining,
                    Self::Completed | Self::Cancelled | Self::Failed
                )
        );
        if valid {
            Ok(next)
        } else {
            Err(TransitionError::InvalidTransition)
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkRunSource {
    pub kind: String,
    #[serde(default)]
    pub reference: String,
    #[serde(default)]
    pub format: String,
}

impl BulkRunSource {
    pub fn validate(&self) -> Result<(), TransitionError> {
        match self.kind.trim().to_ascii_lowercase().as_str() {
            "csv" | "jsonl" | "upload" | "sql" | "s3" | "kafka" => Ok(()),
            _ => Err(TransitionError::SourceUnavailable),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkRunLimits {
    pub max_in_flight: i64,
    pub rate_limit_rps: f64,
    pub tenant_quota: i64,
}

impl Default for BulkRunLimits {
    fn default() -> Self {
        Self {
            max_in_flight: 8,
            rate_limit_rps: 0.0,
            tenant_quota: 0,
        }
    }
}

impl BulkRunLimits {
    pub fn normalize(mut self) -> Result<Self, TransitionError> {
        if self.max_in_flight <= 0 {
            self.max_in_flight = 8;
        }
        if self.rate_limit_rps < 0.0 {
            return Err(TransitionError::InvalidLimits);
        }
        Ok(self)
    }
}

pub const DEFAULT_BULK_RUN_MODE: &str = "fanout_async";

#[cfg(test)]
mod tests {

    use crate::batch::{
        BulkRunLimits, BulkRunSource, BulkRunStatus as S, Progress, RowStatus as R,
    };

    #[test]
    fn bulk_run_transitions_match_go() {
        let mut status = S::Draft;
        for next in [S::Running, S::Paused, S::Running, S::Draining, S::Completed] {
            status = status.transition(next).unwrap();
        }
        assert!(status.is_terminal());

        assert_eq!(S::Failed.transition(S::Running), Ok(S::Running));

        assert!(S::Draft.transition(S::Completed).is_err());
        assert!(S::Completed.transition(S::Running).is_err());
        assert!(S::Cancelled.transition(S::Running).is_err());
        assert!(S::Draining.transition(S::Paused).is_err());
    }

    #[test]
    fn source_kinds_and_limits() {
        for kind in ["csv", "JSONL", " upload ", "sql", "s3", "kafka"] {
            assert!(
                BulkRunSource {
                    kind: kind.into(),
                    ..BulkRunSource::default()
                }
                .validate()
                .is_ok(),
                "{kind}"
            );
        }
        assert!(
            BulkRunSource {
                kind: "ftp".into(),
                ..BulkRunSource::default()
            }
            .validate()
            .is_err()
        );

        let defaulted = BulkRunLimits {
            max_in_flight: 0,
            rate_limit_rps: 0.0,
            tenant_quota: 0,
        }
        .normalize()
        .unwrap();
        assert_eq!(defaulted.max_in_flight, 8);
        assert!(
            BulkRunLimits {
                rate_limit_rps: -1.0,
                ..BulkRunLimits::default()
            }
            .normalize()
            .is_err()
        );
    }

    #[test]
    fn row_status_transitions_and_progress() {
        assert!(R::Pending.transition(R::Running).is_ok());
        assert!(R::Running.transition(R::Completed).is_ok());
        assert!(R::Failed.transition(R::Pending).is_ok(), "retry");
        assert!(R::Completed.transition(R::Running).is_err());

        let progress = Progress {
            total: 10,
            completed: 5,
            failed: 2,
            skipped: 1,
            ..Progress::default()
        };
        assert_eq!(progress.terminal(), 8);
        assert!((progress.percent() - 80.0).abs() < f64::EPSILON);
    }
}
