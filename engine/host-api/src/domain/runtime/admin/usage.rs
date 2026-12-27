use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::error::CoreError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Supported fixed UTC windows for tenant usage reports.
pub enum TenantUsageWindow {
    /// One-hour usage window.
    Hour,
    /// One-day usage window.
    Day,
    /// Seven-day usage window.
    Week,
    /// Thirty-day usage window.
    Month,
}

impl TenantUsageWindow {
    /// Converts one of the supported window lengths, in hours, to its enum value.
    pub fn from_hours(hours: u32) -> Result<Self, CoreError> {
        match hours {
            1 => Ok(Self::Hour),
            24 => Ok(Self::Day),
            168 => Ok(Self::Week),
            720 => Ok(Self::Month),
            _ => Err(CoreError::InvalidCommand {
                reason: "tenant usage window is invalid".into(),
            }),
        }
    }

    /// Returns the number of hours represented by the window.
    pub const fn hours(self) -> u32 {
        match self {
            Self::Hour => 1,
            Self::Day => 24,
            Self::Week => 168,
            Self::Month => 720,
        }
    }

    /// Returns the ISO 8601 duration used by the wire contract.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hour => "PT1H",
            Self::Day => "PT24H",
            Self::Week => "P7D",
            Self::Month => "P30D",
        }
    }

    /// Returns the UTC-aligned start and end timestamps for a window ending at `now`.
    pub fn bounds(self, now: DateTime<Utc>) -> Result<(DateTime<Utc>, DateTime<Utc>), CoreError> {
        let end_seconds = now.timestamp().div_euclid(3_600) * 3_600;
        let start_seconds = end_seconds - i64::from(self.hours()) * 3_600;
        let start =
            DateTime::from_timestamp(start_seconds, 0).ok_or(CoreError::AdminUnavailable)?;
        let end = DateTime::from_timestamp(end_seconds, 0).ok_or(CoreError::AdminUnavailable)?;
        Ok((start, end))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Usage against one configured tenant quota.
pub struct TenantQuotaUsage {
    /// Amount consumed in the current quota period.
    pub used: u64,
    /// Configured maximum for the quota period.
    pub limit: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Consumption for the quota dimensions currently configured for a tenant.
pub struct TenantQuotaConsumption {
    /// Concurrent execution quota usage, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_executions: Option<TenantQuotaUsage>,
    /// Execution starts per minute, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_starts_per_minute: Option<TenantQuotaUsage>,
    /// Concurrent activation quota usage, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_activations: Option<TenantQuotaUsage>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Aggregated execution, activation, and quota usage for one tenant and window.
pub struct TenantUsageSnapshot {
    /// Organization identifier associated with this report.
    pub organization: String,
    /// Fixed usage window represented by this report.
    pub window: TenantUsageWindow,
    /// Inclusive start of the reported interval.
    pub window_start: DateTime<Utc>,
    /// Exclusive end of the reported interval.
    pub window_end: DateTime<Utc>,
    /// Executions started during the interval.
    pub executions_started: u64,
    /// Executions running at the end of the interval.
    pub executions_running: u64,
    /// Executions completed successfully during the interval.
    pub executions_succeeded: u64,
    /// Executions completed with failure during the interval.
    pub executions_failed: u64,
    /// Activations processed during the interval.
    pub activations: u64,
    /// Total activation time in seconds during the interval.
    pub activation_seconds: f64,
    /// Current consumption for configured tenant quotas.
    pub quotas: TenantQuotaConsumption,
}

#[cfg(test)]
mod tests {
    use super::TenantUsageWindow;
    use chrono::{TimeZone, Utc};

    #[test]
    fn usage_windows_are_bounded_to_supported_hour_ranges() {
        assert!(matches!(
            TenantUsageWindow::from_hours(24),
            Ok(TenantUsageWindow::Day)
        ));
        assert!(TenantUsageWindow::from_hours(0).is_err());
        assert!(TenantUsageWindow::from_hours(721).is_err());
    }

    #[test]
    fn usage_window_bounds_end_on_utc_hour_boundaries() {
        let now = Utc
            .with_ymd_and_hms(2026, 10, 20, 12, 34, 56)
            .single()
            .expect("fixture time");

        let (start, end) = TenantUsageWindow::Day.bounds(now).expect("window bounds");

        assert_eq!(
            start,
            Utc.with_ymd_and_hms(2026, 10, 19, 12, 0, 0)
                .single()
                .expect("window start")
        );
        assert_eq!(
            end,
            Utc.with_ymd_and_hms(2026, 10, 20, 12, 0, 0)
                .single()
                .expect("window end")
        );
    }
}
