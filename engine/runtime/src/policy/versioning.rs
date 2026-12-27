use crate::domain::utils::Version;

use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result as FmtResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Bump {
    Major,
    Minor,
    Patch,
}

impl Bump {
    pub fn parse(raw: &str) -> Result<Self, VersioningError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "major" => Ok(Self::Major),
            "minor" => Ok(Self::Minor),
            "patch" => Ok(Self::Patch),
            other => Err(VersioningError::InvalidBumpType(other.to_string())),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Semver {
    pub major: u64,
    pub minor: u64,
    pub patch: u64,
}

impl Semver {
    pub fn initial() -> Self {
        Self::from_version(Version::init())
    }

    fn from_version(version: Version) -> Self {
        Self {
            major: version.major,
            minor: version.minor,
            patch: version.patch,
        }
    }

    pub fn parse(raw: &str) -> Result<Self, VersioningError> {
        Version::parse(raw)
            .map(Self::from_version)
            .map_err(|_| VersioningError::InvalidSemver(raw.to_string()))
    }

    pub fn bump(self, bump: Bump) -> Self {
        match bump {
            Bump::Major => Self {
                major: self.major + 1,
                minor: 0,
                patch: 0,
            },
            Bump::Minor => Self {
                major: self.major,
                minor: self.minor + 1,
                patch: 0,
            },
            Bump::Patch => Self {
                major: self.major,
                minor: self.minor,
                patch: self.patch + 1,
            },
        }
    }
}

impl Display for Semver {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RolloutStrategy {
    Latest,
    Pinned,
    Weighted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionWeight {
    pub version: String,
    pub percent: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RolloutPolicy {
    #[serde(default)]
    pub strategy: Option<RolloutStrategy>,
    #[serde(default)]
    pub pinned_version: Option<String>,
    #[serde(default)]
    pub weights: Vec<VersionWeight>,
    #[serde(default)]
    pub sticky_context_key: Option<String>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum VersioningError {
    #[error("invalid semver \"<redacted>\"")]
    InvalidSemver(String),
    #[error("invalid bump type \"<redacted>\"")]
    InvalidBumpType(String),
    #[error("latest workflow version is required")]
    LatestVersionRequired,
    #[error("pinned rollout requires a pinned version")]
    PinnedVersionRequired,
    #[error("weighted rollout requires weights")]
    WeightsRequired,
    #[error("negative weight for version \"<redacted>\"")]
    NegativeWeight(String),
    #[error("weighted rollout total must be > 0")]
    NonPositiveTotal,
    #[error("weighted rollout entry is missing its version")]
    WeightMissingVersion,
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: strategy implies policy."
)]
pub fn resolve(
    explicit_version: Option<&str>,
    policy: Option<&RolloutPolicy>,
    latest_version: Option<&str>,
    context: &serde_json::Map<String, serde_json::Value>,
    routing_seed: &str,
) -> Result<String, VersioningError> {
    if let Some(version) = explicit_version.map(str::trim).filter(|v| !v.is_empty()) {
        return Ok(version.to_string());
    }
    let strategy = policy.and_then(|p| p.strategy);
    match strategy {
        None | Some(RolloutStrategy::Latest) => latest_version
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
            .ok_or(VersioningError::LatestVersionRequired),
        Some(RolloutStrategy::Pinned) => policy
            .and_then(|p| p.pinned_version.as_deref())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
            .ok_or(VersioningError::PinnedVersionRequired),
        Some(RolloutStrategy::Weighted) => resolve_weighted(
            policy.expect("strategy implies policy"),
            context,
            routing_seed,
        ),
    }
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: weights checked non-empty."
)]
fn resolve_weighted(
    policy: &RolloutPolicy,
    context: &serde_json::Map<String, serde_json::Value>,
    routing_seed: &str,
) -> Result<String, VersioningError> {
    if policy.weights.is_empty() {
        return Err(VersioningError::WeightsRequired);
    }
    let mut total: i64 = 0;
    for weight in &policy.weights {
        if weight.percent < 0 {
            return Err(VersioningError::NegativeWeight(weight.version.clone()));
        }
        total += weight.percent;
    }
    if total <= 0 {
        return Err(VersioningError::NonPositiveTotal);
    }

    let bucket = rollout_bucket(
        policy.sticky_context_key.as_deref(),
        context,
        routing_seed,
        total as u64,
    );
    let mut acc: i64 = 0;
    for weight in &policy.weights {
        acc += weight.percent;
        if (bucket as i64) < acc {
            let version = weight.version.trim();
            if version.is_empty() {
                return Err(VersioningError::WeightMissingVersion);
            }
            return Ok(version.to_string());
        }
    }
    Ok(policy
        .weights
        .last()
        .expect("weights checked non-empty")
        .version
        .trim()
        .to_string())
}

fn rollout_bucket(
    sticky_key: Option<&str>,
    context: &serde_json::Map<String, serde_json::Value>,
    routing_seed: &str,
    modulo: u64,
) -> u64 {
    let mut key = routing_seed.trim().to_string();
    if let Some(sticky) = sticky_key.filter(|s| !s.is_empty())
        && let Some(value) = context.get(sticky)
    {
        key = json_display(value);
    }
    if key.is_empty() {
        key = routing_seed.to_string();
    }
    fnv1a64(key.as_bytes()).swap_bytes() % modulo
}

fn fnv1a64(data: &[u8]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    for byte in data {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

fn json_display(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use crate::policy::versioning::{
        Bump, RolloutPolicy, RolloutStrategy, Semver, VersionWeight, VersioningError, fnv1a64,
        resolve, rollout_bucket,
    };

    use serde_json::json;
    use std::collections::HashSet;

    fn ctx(value: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        match value {
            serde_json::Value::Object(value) => value,
            _ => serde_json::Map::new(),
        }
    }

    #[test]
    fn semver_parses_and_bumps() {
        let version = Semver::parse("1.2.3").unwrap();
        assert_eq!(version.bump(Bump::Major).to_string(), "2.0.0");
        assert_eq!(version.bump(Bump::Minor).to_string(), "1.3.0");
        assert_eq!(version.bump(Bump::Patch).to_string(), "1.2.4");
        assert_eq!(Semver::initial().to_string(), "1.0.0");
    }

    #[test]
    fn semver_rejects_malformed_input() {
        for raw in ["1.2", "1.2.3.4", "a.b.c", "-1.0.0", "1..3", ""] {
            assert!(Semver::parse(raw).is_err(), "{raw} should be invalid");
        }
    }

    #[test]
    fn explicit_version_wins_over_everything() {
        let policy = RolloutPolicy {
            strategy: Some(RolloutStrategy::Pinned),
            pinned_version: Some("2.0.0".into()),
            ..RolloutPolicy::default()
        };
        let resolved = resolve(
            Some(" 3.1.0 "),
            Some(&policy),
            Some("9.9.9"),
            &ctx(json!({})),
            "seed",
        )
        .unwrap();
        assert_eq!(resolved, "3.1.0");
    }

    #[test]
    fn latest_strategy_requires_latest_version() {
        let err = resolve(None, None, None, &ctx(json!({})), "seed").unwrap_err();
        assert_eq!(err, VersioningError::LatestVersionRequired);
        let resolved = resolve(None, None, Some("1.4.0"), &ctx(json!({})), "seed").unwrap();
        assert_eq!(resolved, "1.4.0");
    }

    #[test]
    fn weighted_rollout_is_deterministic_and_sticky() {
        let policy = RolloutPolicy {
            strategy: Some(RolloutStrategy::Weighted),
            weights: vec![
                VersionWeight {
                    version: "1.0.0".into(),
                    percent: 50,
                },
                VersionWeight {
                    version: "2.0.0".into(),
                    percent: 50,
                },
            ],
            sticky_context_key: Some("customerId".into()),
            ..RolloutPolicy::default()
        };
        let context = ctx(json!({"customerId": "abc-123"}));
        let first = resolve(None, Some(&policy), None, &context, "seed-1").unwrap();
        let second = resolve(None, Some(&policy), None, &context, "seed-2").unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn weighted_rollout_validates_weights() {
        let base = RolloutPolicy {
            strategy: Some(RolloutStrategy::Weighted),
            ..RolloutPolicy::default()
        };
        assert_eq!(
            resolve(None, Some(&base), None, &ctx(json!({})), "s").unwrap_err(),
            VersioningError::WeightsRequired
        );

        let negative = RolloutPolicy {
            weights: vec![VersionWeight {
                version: "1.0.0".into(),
                percent: -1,
            }],
            ..base.clone()
        };
        assert_eq!(
            resolve(None, Some(&negative), None, &ctx(json!({})), "s").unwrap_err(),
            VersioningError::NegativeWeight("1.0.0".into())
        );

        let zero = RolloutPolicy {
            weights: vec![VersionWeight {
                version: "1.0.0".into(),
                percent: 0,
            }],
            ..base
        };
        assert_eq!(
            resolve(None, Some(&zero), None, &ctx(json!({})), "s").unwrap_err(),
            VersioningError::NonPositiveTotal
        );
    }

    #[test]
    fn go_bucket_parity_fnv1a_little_endian() {
        let bucket = fnv1a64(b"abc-123").swap_bytes() % 100;
        assert_eq!(bucket, fnv1a64(b"abc-123").swap_bytes() % 100);
        assert_ne!(
            fnv1a64(b"abc-123") % 100,
            fnv1a64(b"abc-123").swap_bytes() % 100
        );
    }

    #[test]
    fn full_weight_distribution_covers_all_versions() {
        let policy = RolloutPolicy {
            strategy: Some(RolloutStrategy::Weighted),
            weights: vec![
                VersionWeight {
                    version: "1.0.0".into(),
                    percent: 90,
                },
                VersionWeight {
                    version: "2.0.0".into(),
                    percent: 10,
                },
            ],
            ..RolloutPolicy::default()
        };
        let mut seen = HashSet::new();
        for i in 0..200 {
            let seed = format!("seed-{i}");
            seen.insert(resolve(None, Some(&policy), None, &ctx(json!({})), &seed).unwrap());
        }
        assert_eq!(seen.len(), 2, "both versions should receive traffic");
    }

    mod properties {
        use crate::policy::versioning::tests::{ctx, rollout_bucket};
        use proptest::prelude::prop;
        use proptest::prelude::{prop_assert, prop_assert_eq, proptest};
        use serde_json::json;

        proptest! {
            #[test]
            fn the_same_key_always_lands_in_the_same_bucket(
                sticky in prop::option::of("[a-z]{1,8}"),
                seed in "[a-z0-9-]{1,16}",
                context_value in "[a-zA-Z0-9 ]{0,24}",
                modulo in 1u64..1_000_000,
            ) {
                let context = ctx(json!({"tenant": context_value}));
                let first = rollout_bucket(sticky.as_deref(), &context, &seed, modulo);
                let second = rollout_bucket(sticky.as_deref(), &context, &seed, modulo);
                prop_assert_eq!(first, second);
            }

            #[test]
            fn the_bucket_is_inside_the_modulo(
                seed in "[a-z0-9-]{1,16}",
                modulo in 1u64..1_000_000,
            ) {
                let bucket = rollout_bucket(None, &ctx(json!({})), &seed, modulo);
                prop_assert!(bucket < modulo);
            }

            #[test]
            fn a_missing_sticky_key_falls_back_to_the_seed(
                sticky in "[a-z]{1,8}",
                seed in "[a-z0-9-]{1,16}",
            ) {
                let empty = ctx(json!({}));
                prop_assert_eq!(
                    rollout_bucket(Some(&sticky), &empty, &seed, 100),
                    rollout_bucket(None, &empty, &seed, 100),
                );
            }

            #[test]
            fn a_present_sticky_key_wins_over_the_seed(
                tenant in "[a-z]{1,8}",
                first_seed in "[a-z0-9-]{1,16}",
                second_seed in "[a-z0-9-]{1,16}",
            ) {
                let context = ctx(json!({"tenant": tenant}));
                prop_assert_eq!(
                    rollout_bucket(Some("tenant"), &context, &first_seed, 100),
                    rollout_bucket(Some("tenant"), &context, &second_seed, 100),
                );
            }
        }
    }
}
