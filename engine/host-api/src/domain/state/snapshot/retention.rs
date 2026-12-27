use crate::domain::context::ProductScope;
use crate::domain::state::RetentionMarks;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::time::Duration;

/// Default connector idempotency window, equal to seven days.
pub const DEFAULT_CONNECTOR_IDEMPOTENCY_RETENTION_S: u64 = 7 * 24 * 60 * 60;
/// Default terminal-publication window, equal to seventy-two hours.
pub const DEFAULT_PUBLICATION_TERMINAL_RETENTION_S: u64 = 72 * 60 * 60;
/// Default maximum size of one archive export chunk, in bytes.
pub const DEFAULT_ARCHIVE_CHUNK_BYTES: usize = 8 * 1024 * 1024;
/// Maximum allowed size of one archive export chunk, in bytes.
pub const MAX_ARCHIVE_CHUNK_BYTES: usize = 64 * 1024 * 1024;
/// Default maximum total size of one archive export, in bytes.
pub const DEFAULT_ARCHIVE_MAX_BYTES: u64 = 1024 * 1024 * 1024;
/// Default number of archive exports allowed concurrently across the Host.
pub const DEFAULT_ARCHIVE_MAX_CONCURRENT: u16 = 16;
/// Default number of archive exports allowed concurrently per scope.
pub const DEFAULT_ARCHIVE_MAX_CONCURRENT_PER_SCOPE: u16 = 4;
/// Default archive export rate limit per scope, in exports per minute.
pub const DEFAULT_ARCHIVE_EXPORTS_PER_SCOPE_PER_MINUTE: u16 = 60;

const fn default_connector_idempotency_s() -> u64 {
    DEFAULT_CONNECTOR_IDEMPOTENCY_RETENTION_S
}

const fn default_publication_terminal_s() -> u64 {
    DEFAULT_PUBLICATION_TERMINAL_RETENTION_S
}

/// Retention windows for the durable result, journal, and metadata surfaces.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetentionPolicy {
    /// Retention window for terminal execution results.
    pub result: Option<Duration>,
    /// Retention window for execution journal events.
    pub journal: Option<Duration>,
    /// Retention window for execution snapshots.
    pub snapshots: Option<Duration>,
    /// Retention window for idempotency records.
    pub idempotency: Option<Duration>,
    /// Retention window for execution metadata.
    pub metadata: Option<Duration>,
    #[serde(default)]
    /// Retention window for shared state, when expiration is enabled.
    pub shared_state: Option<Duration>,
    #[serde(default)]
    /// Keeps shared state permanently when set.
    pub shared_state_permanent: bool,
    #[serde(default = "default_connector_idempotency_s")]
    /// Connector idempotency retention window, in seconds.
    pub connector_idempotency_s: u64,
    #[serde(default = "default_publication_terminal_s")]
    /// Terminal result publication retention window, in seconds.
    pub publication_terminal_s: u64,
    #[serde(default)]
    /// Limits applied to archive export operations.
    pub archive: ArchiveRetentionConfig,
}

/// Bounded archive-export controls shared by Host runtime configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveRetentionConfig {
    /// Enables archive exports for eligible retained data.
    pub enabled: bool,
    /// Minimum age before data can be archived, in seconds.
    pub archive_after_s: u64,
    /// Maximum bytes returned in each archive chunk.
    pub chunk_bytes: usize,
    /// Maximum total bytes allowed in one archive export.
    pub max_bytes: u64,
    /// Maximum number of concurrent exports across all scopes.
    pub max_concurrent: u16,
    /// Maximum number of concurrent exports within one scope.
    pub max_concurrent_per_scope: u16,
    /// Maximum exports started per scope per minute.
    pub exports_per_scope_per_minute: u16,
}

impl Default for ArchiveRetentionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            archive_after_s: 0,
            chunk_bytes: DEFAULT_ARCHIVE_CHUNK_BYTES,
            max_bytes: DEFAULT_ARCHIVE_MAX_BYTES,
            max_concurrent: DEFAULT_ARCHIVE_MAX_CONCURRENT,
            max_concurrent_per_scope: DEFAULT_ARCHIVE_MAX_CONCURRENT_PER_SCOPE,
            exports_per_scope_per_minute: DEFAULT_ARCHIVE_EXPORTS_PER_SCOPE_PER_MINUTE,
        }
    }
}

impl ArchiveRetentionConfig {
    pub fn validate(&self) -> Result<(), RetentionConfigError> {
        if self.archive_after_s > 365 * 24 * 60 * 60 {
            return Err(RetentionConfigError(
                "archive_after must not exceed 365 days",
            ));
        }
        if self.chunk_bytes == 0 || self.chunk_bytes > MAX_ARCHIVE_CHUNK_BYTES {
            return Err(RetentionConfigError(
                "archive chunk size must be within 1 byte and 64 MiB",
            ));
        }
        if self.max_bytes == 0 || self.max_bytes > DEFAULT_ARCHIVE_MAX_BYTES {
            return Err(RetentionConfigError(
                "archive total size must be within 1 byte and 1 GiB",
            ));
        }
        if self.max_concurrent == 0 || self.max_concurrent > 256 {
            return Err(RetentionConfigError(
                "archive concurrency must be within 1 and 256",
            ));
        }
        if self.max_concurrent_per_scope == 0 || self.max_concurrent_per_scope > 64 {
            return Err(RetentionConfigError(
                "per-scope archive concurrency must be within 1 and 64",
            ));
        }
        if self.exports_per_scope_per_minute == 0 || self.exports_per_scope_per_minute > 10_000 {
            return Err(RetentionConfigError(
                "per-scope archive rate must be within 1 and 10000 per minute",
            ));
        }
        Ok(())
    }
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            result: None,
            journal: None,
            snapshots: None,
            idempotency: None,
            metadata: None,
            shared_state: None,
            shared_state_permanent: false,
            connector_idempotency_s: default_connector_idempotency_s(),
            publication_terminal_s: default_publication_terminal_s(),
            archive: ArchiveRetentionConfig::default(),
        }
    }
}

/// Error raised when retention windows violate their ordering invariant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetentionConfigError(pub &'static str);

impl Display for RetentionConfigError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.0)
    }
}

impl Error for RetentionConfigError {}

impl RetentionPolicy {
    /// Normalizes dependent windows while rejecting impossible metadata bounds.
    pub fn normalize(mut self) -> Result<Self, RetentionConfigError> {
        self.archive.validate()?;
        if let (Some(result), Some(metadata)) = (self.result, self.metadata)
            && metadata < result
        {
            return Err(RetentionConfigError(
                "metadata retention must be greater than or equal to result retention",
            ));
        }
        if let (Some(result), Some(journal)) = (self.result, self.journal) {
            self.journal = Some(journal.min(result));
        }
        if let (Some(journal), Some(snapshots)) = (self.journal, self.snapshots) {
            self.snapshots = Some(snapshots.min(journal));
        }
        if let (Some(result), Some(idempotency)) = (self.result, self.idempotency) {
            self.idempotency = Some(idempotency.min(result));
        }
        Ok(self)
    }

    /// Returns the connector idempotency window, never shorter than an explicit descriptor floor.
    ///
    /// A descriptor that sets `retention_seconds` keeps that value when the configured window is
    /// smaller. Omitting the descriptor field uses the configured window alone.
    #[must_use]
    pub fn connector_idempotency_floor(&self, explicit_seconds: Option<u64>) -> u64 {
        Self::idempotency_window(self.connector_idempotency_s, explicit_seconds)
    }

    /// Applies the descriptor floor to an already-resolved configured window in seconds.
    #[must_use]
    pub fn idempotency_window(configured_seconds: u64, explicit_seconds: Option<u64>) -> u64 {
        explicit_seconds.map_or(configured_seconds, |explicit| {
            configured_seconds.max(explicit)
        })
    }

    /// Computes absolute expiry marks from a completed execution timestamp.
    pub fn marks_at(&self, finished_at: DateTime<Utc>) -> RetentionMarks {
        let expiry = |duration: Option<Duration>| {
            duration.and_then(|duration| {
                chrono::Duration::from_std(duration)
                    .ok()
                    .and_then(|delta| finished_at.checked_add_signed(delta))
            })
        };
        RetentionMarks {
            result_expires_at: expiry(self.result),
            journal_expires_at: expiry(self.journal),
            snapshots_expire_at: expiry(self.snapshots),
            idempotency_expires_at: expiry(self.idempotency),
            metadata_expires_at: expiry(self.metadata),
        }
    }
}

/// Retention settings applied to executions in one product scope.
///
/// The base windows must preserve every execution surface required by the
/// archive exporter until `archive_after` has elapsed. `archive_keep` starts
/// when the archive is created and controls its independent lifetime.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScopeRetentionPolicy {
    pub scope: ProductScope,
    pub base: RetentionPolicy,
    pub archive_after: Option<Duration>,
    pub archive_keep: Option<Duration>,
    pub receipts: Option<Duration>,
    pub index: Option<Duration>,
    pub artifacts: Option<Duration>,
}

impl ScopeRetentionPolicy {
    pub fn normalize(mut self) -> Result<Self, RetentionConfigError> {
        self.scope.validate().map_err(|_| {
            RetentionConfigError("scope retention policy requires a valid product scope")
        })?;
        self.base = self.base.normalize()?;
        if let Some(archive_after) = self.archive_after {
            for (window, name) in [
                (self.base.result, "result"),
                (self.base.journal, "journal"),
                (self.base.snapshots, "snapshots"),
                (self.base.idempotency, "idempotency"),
                (self.base.metadata, "metadata"),
                (self.receipts, "receipt"),
                (self.index, "index"),
                (self.artifacts, "artifact"),
            ] {
                if window.is_some_and(|window| window < archive_after) {
                    return Err(RetentionConfigError(match name {
                        "result" => "result retention must cover archive_after",
                        "journal" => "journal retention must cover archive_after",
                        "snapshots" => "snapshot retention must cover archive_after",
                        "idempotency" => "idempotency retention must cover archive_after",
                        "receipt" => "receipt retention must cover archive_after",
                        "index" => "index retention must cover archive_after",
                        "artifact" => "artifact retention must cover archive_after",
                        _ => "metadata retention must cover archive_after",
                    }));
                }
            }
        }
        Ok(self)
    }
}

#[cfg(test)]
mod scope_policy_tests {
    use std::time::Duration;

    use crate::domain::context::ProductScope;
    use crate::domain::state::{RetentionConfigError, RetentionPolicy, ScopeRetentionPolicy};

    #[test]
    fn scope_policy_normalizes_base_windows_and_keeps_valid_archive_timing() {
        // Arrange
        let policy = ScopeRetentionPolicy {
            scope: ProductScope::default(),
            base: RetentionPolicy {
                result: Some(Duration::from_secs(90)),
                journal: Some(Duration::from_secs(120)),
                snapshots: Some(Duration::from_secs(80)),
                ..RetentionPolicy::default()
            },
            archive_after: Some(Duration::from_secs(60)),
            archive_keep: Some(Duration::from_secs(365 * 24 * 60 * 60)),
            receipts: None,
            index: None,
            artifacts: None,
        };

        // Act
        let normalized = policy.normalize().expect("policy should be valid");

        // Assert
        assert_eq!(normalized.base.journal, Some(Duration::from_secs(90)));
        assert_eq!(normalized.base.snapshots, Some(Duration::from_secs(80)));
    }

    #[test]
    fn scope_policy_rejects_history_that_expires_before_archiving() {
        // Arrange
        let policy = ScopeRetentionPolicy {
            scope: ProductScope::default(),
            base: RetentionPolicy {
                journal: Some(Duration::from_secs(30)),
                ..RetentionPolicy::default()
            },
            archive_after: Some(Duration::from_secs(60)),
            archive_keep: None,
            receipts: None,
            index: None,
            artifacts: None,
        };

        // Act
        let result = policy.normalize();

        // Assert
        assert!(result.is_err());
        assert_eq!(
            result
                .expect_err("contradictory policy must fail")
                .to_string(),
            "journal retention must cover archive_after"
        );
    }

    #[test]
    fn scope_policy_rejects_receipt_index_or_artifact_retention_before_archiving() {
        // Arrange
        let policy = |receipts, index, artifacts| ScopeRetentionPolicy {
            scope: ProductScope::default(),
            base: RetentionPolicy::default(),
            archive_after: Some(Duration::from_secs(60)),
            archive_keep: None,
            receipts,
            index,
            artifacts,
        };

        // Act
        let receipt_result = policy(Some(Duration::from_secs(59)), None, None).normalize();
        let index_result = policy(None, Some(Duration::from_secs(59)), None).normalize();
        let artifact_result = policy(None, None, Some(Duration::from_secs(59))).normalize();

        // Assert
        assert_eq!(
            receipt_result.expect_err("receipt window must cover archival"),
            RetentionConfigError("receipt retention must cover archive_after")
        );
        assert_eq!(
            index_result.expect_err("index window must cover archival"),
            RetentionConfigError("index retention must cover archive_after")
        );
        assert_eq!(
            artifact_result.expect_err("artifact window must cover archival"),
            RetentionConfigError("artifact retention must cover archive_after")
        );
    }
}

#[cfg(test)]
mod mutation_coverage_tests {
    use crate::domain::context::ProductScope;
    use crate::domain::state::RetentionConfigError;
    use crate::domain::state::{
        ArchiveRetentionConfig, DEFAULT_ARCHIVE_CHUNK_BYTES,
        DEFAULT_ARCHIVE_EXPORTS_PER_SCOPE_PER_MINUTE, DEFAULT_ARCHIVE_MAX_BYTES,
        DEFAULT_ARCHIVE_MAX_CONCURRENT, DEFAULT_ARCHIVE_MAX_CONCURRENT_PER_SCOPE,
        DEFAULT_CONNECTOR_IDEMPOTENCY_RETENTION_S, DEFAULT_PUBLICATION_TERMINAL_RETENTION_S,
        MAX_ARCHIVE_CHUNK_BYTES, RetentionPolicy, ScopeRetentionPolicy,
    };
    use serde_json::json;
    use std::time::Duration;

    fn scope_policy(
        base: RetentionPolicy,
        archive_after: Duration,
        receipts: Option<Duration>,
        index: Option<Duration>,
        artifacts: Option<Duration>,
    ) -> ScopeRetentionPolicy {
        ScopeRetentionPolicy {
            scope: ProductScope::default(),
            base,
            archive_after: Some(archive_after),
            archive_keep: None,
            receipts,
            index,
            artifacts,
        }
    }

    #[test]
    fn retention_defaults_and_connector_floors_match_the_contract() {
        assert_eq!(DEFAULT_CONNECTOR_IDEMPOTENCY_RETENTION_S, 7 * 24 * 60 * 60);
        assert_eq!(DEFAULT_PUBLICATION_TERMINAL_RETENTION_S, 72 * 60 * 60);
        assert_eq!(DEFAULT_ARCHIVE_CHUNK_BYTES, 8 * 1024 * 1024);
        assert_eq!(DEFAULT_ARCHIVE_MAX_BYTES, 1024 * 1024 * 1024);
        assert_eq!(DEFAULT_ARCHIVE_MAX_CONCURRENT, 16);
        assert_eq!(DEFAULT_ARCHIVE_MAX_CONCURRENT_PER_SCOPE, 4);
        assert_eq!(DEFAULT_ARCHIVE_EXPORTS_PER_SCOPE_PER_MINUTE, 60);

        let default = RetentionPolicy::default();
        let decoded: RetentionPolicy =
            serde_json::from_value(json!({})).expect("retention defaults");

        assert_eq!(default.connector_idempotency_s, 604_800);
        assert_eq!(default.publication_terminal_s, 259_200);
        assert_eq!(decoded.connector_idempotency_s, 604_800);
        assert_eq!(decoded.publication_terminal_s, 259_200);
        assert_eq!(RetentionPolicy::idempotency_window(3_600, None), 3_600);
        assert_eq!(
            RetentionPolicy::idempotency_window(3_600, Some(604_800)),
            604_800
        );
        assert_eq!(
            RetentionPolicy::idempotency_window(604_800, Some(3_600)),
            604_800
        );
        assert_eq!(default.connector_idempotency_floor(None), 604_800);
        assert_eq!(
            default.connector_idempotency_floor(Some(1_209_600)),
            1_209_600
        );
    }

    #[test]
    fn archive_retention_validation_enforces_documented_boundaries_and_errors() {
        let maximum = ArchiveRetentionConfig {
            enabled: true,
            archive_after_s: 365 * 24 * 60 * 60,
            chunk_bytes: MAX_ARCHIVE_CHUNK_BYTES,
            max_bytes: DEFAULT_ARCHIVE_MAX_BYTES,
            max_concurrent: 256,
            max_concurrent_per_scope: 64,
            exports_per_scope_per_minute: 10_000,
        };
        let minimum = ArchiveRetentionConfig {
            archive_after_s: 0,
            chunk_bytes: 1,
            max_bytes: 1,
            max_concurrent: 1,
            max_concurrent_per_scope: 1,
            exports_per_scope_per_minute: 1,
            ..ArchiveRetentionConfig::default()
        };
        assert_eq!(maximum.validate(), Ok(()));
        assert_eq!(minimum.validate(), Ok(()));

        let invalid = [
            (
                ArchiveRetentionConfig {
                    archive_after_s: 365 * 24 * 60 * 60 + 1,
                    ..maximum.clone()
                },
                "archive_after must not exceed 365 days",
            ),
            (
                ArchiveRetentionConfig {
                    chunk_bytes: 0,
                    ..maximum.clone()
                },
                "archive chunk size must be within 1 byte and 64 MiB",
            ),
            (
                ArchiveRetentionConfig {
                    chunk_bytes: MAX_ARCHIVE_CHUNK_BYTES + 1,
                    ..maximum.clone()
                },
                "archive chunk size must be within 1 byte and 64 MiB",
            ),
            (
                ArchiveRetentionConfig {
                    max_bytes: 0,
                    ..maximum.clone()
                },
                "archive total size must be within 1 byte and 1 GiB",
            ),
            (
                ArchiveRetentionConfig {
                    max_bytes: DEFAULT_ARCHIVE_MAX_BYTES + 1,
                    ..maximum.clone()
                },
                "archive total size must be within 1 byte and 1 GiB",
            ),
            (
                ArchiveRetentionConfig {
                    max_concurrent: 0,
                    ..maximum.clone()
                },
                "archive concurrency must be within 1 and 256",
            ),
            (
                ArchiveRetentionConfig {
                    max_concurrent: 257,
                    ..maximum.clone()
                },
                "archive concurrency must be within 1 and 256",
            ),
            (
                ArchiveRetentionConfig {
                    max_concurrent_per_scope: 0,
                    ..maximum.clone()
                },
                "per-scope archive concurrency must be within 1 and 64",
            ),
            (
                ArchiveRetentionConfig {
                    max_concurrent_per_scope: 65,
                    ..maximum.clone()
                },
                "per-scope archive concurrency must be within 1 and 64",
            ),
            (
                ArchiveRetentionConfig {
                    exports_per_scope_per_minute: 0,
                    ..maximum.clone()
                },
                "per-scope archive rate must be within 1 and 10000 per minute",
            ),
            (
                ArchiveRetentionConfig {
                    exports_per_scope_per_minute: 10_001,
                    ..maximum
                },
                "per-scope archive rate must be within 1 and 10000 per minute",
            ),
        ];

        for (config, expected) in invalid {
            let error = config.validate().expect_err("out-of-range archive setting");
            assert_eq!(error, RetentionConfigError(expected));
            assert_eq!(error.to_string(), expected);
        }
    }

    #[test]
    fn base_retention_normalization_clamps_windows_and_checks_metadata_order() {
        let normalized = RetentionPolicy {
            result: Some(Duration::from_secs(90)),
            journal: Some(Duration::from_secs(120)),
            snapshots: Some(Duration::from_secs(80)),
            idempotency: Some(Duration::from_secs(110)),
            metadata: Some(Duration::from_secs(90)),
            ..RetentionPolicy::default()
        }
        .normalize()
        .expect("ordered retention windows");
        assert_eq!(normalized.journal, Some(Duration::from_secs(90)));
        assert_eq!(normalized.snapshots, Some(Duration::from_secs(80)));
        assert_eq!(normalized.idempotency, Some(Duration::from_secs(90)));

        let invalid = RetentionPolicy {
            result: Some(Duration::from_secs(60)),
            metadata: Some(Duration::from_secs(59)),
            ..RetentionPolicy::default()
        }
        .normalize()
        .expect_err("metadata must cover the result");
        assert_eq!(
            invalid,
            RetentionConfigError(
                "metadata retention must be greater than or equal to result retention"
            )
        );
        assert!(
            RetentionPolicy {
                metadata: Some(Duration::from_secs(1)),
                ..RetentionPolicy::default()
            }
            .normalize()
            .is_ok()
        );
        assert!(
            RetentionPolicy {
                result: Some(Duration::from_secs(1)),
                ..RetentionPolicy::default()
            }
            .normalize()
            .is_ok()
        );
    }

    #[test]
    fn scope_retention_requires_every_surface_to_cover_archive_after() {
        let after = Duration::from_secs(60);
        let short = Duration::from_secs(59);
        let invalid = [
            (
                scope_policy(
                    RetentionPolicy {
                        result: Some(short),
                        ..RetentionPolicy::default()
                    },
                    after,
                    None,
                    None,
                    None,
                ),
                "result retention must cover archive_after",
            ),
            (
                scope_policy(
                    RetentionPolicy {
                        journal: Some(short),
                        ..RetentionPolicy::default()
                    },
                    after,
                    None,
                    None,
                    None,
                ),
                "journal retention must cover archive_after",
            ),
            (
                scope_policy(
                    RetentionPolicy {
                        snapshots: Some(short),
                        ..RetentionPolicy::default()
                    },
                    after,
                    None,
                    None,
                    None,
                ),
                "snapshot retention must cover archive_after",
            ),
            (
                scope_policy(
                    RetentionPolicy {
                        idempotency: Some(short),
                        ..RetentionPolicy::default()
                    },
                    after,
                    None,
                    None,
                    None,
                ),
                "idempotency retention must cover archive_after",
            ),
            (
                scope_policy(
                    RetentionPolicy {
                        metadata: Some(short),
                        ..RetentionPolicy::default()
                    },
                    after,
                    None,
                    None,
                    None,
                ),
                "metadata retention must cover archive_after",
            ),
            (
                scope_policy(RetentionPolicy::default(), after, Some(short), None, None),
                "receipt retention must cover archive_after",
            ),
            (
                scope_policy(RetentionPolicy::default(), after, None, Some(short), None),
                "index retention must cover archive_after",
            ),
            (
                scope_policy(RetentionPolicy::default(), after, None, None, Some(short)),
                "artifact retention must cover archive_after",
            ),
        ];

        for (policy, expected) in invalid {
            assert_eq!(
                policy.normalize().expect_err("short retention window"),
                RetentionConfigError(expected)
            );
        }

        let boundary = Duration::from_secs(60);
        assert!(
            scope_policy(
                RetentionPolicy {
                    result: Some(boundary),
                    journal: Some(boundary),
                    snapshots: Some(boundary),
                    idempotency: Some(boundary),
                    metadata: Some(boundary),
                    ..RetentionPolicy::default()
                },
                boundary,
                Some(boundary),
                Some(boundary),
                Some(boundary),
            )
            .normalize()
            .is_ok()
        );
    }
}
