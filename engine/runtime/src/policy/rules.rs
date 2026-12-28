use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::domain::context::ExecutionContext;
use crate::domain::context::InvocationTarget;

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RuleId(String);

impl RuleId {
    pub fn new(value: impl Into<String>) -> Result<Self, RuleBookError> {
        let value = value.into();
        if value.trim().is_empty() {
            return Err(RuleBookError::InvalidRule("rule id is empty".into()));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RuleId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Pattern(String);

impl Pattern {
    pub fn new(value: impl Into<String>) -> Result<Self, RuleBookError> {
        let value = value.into();
        if value.trim().is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
            return Err(RuleBookError::InvalidPattern(value));
        }
        Ok(Self(value))
    }

    pub fn any() -> Self {
        Self("*".into())
    }

    pub fn matches(&self, value: &str) -> bool {
        let pattern = self.0.as_bytes();
        let input = value.as_bytes();
        let mut pattern_index = 0;
        let mut input_index = 0;
        let mut star = None;
        let mut star_input = 0;
        while input_index < input.len() {
            if pattern_index < pattern.len()
                && (pattern[pattern_index] == input[input_index] || pattern[pattern_index] == b'*')
            {
                if pattern[pattern_index] == b'*' {
                    star = Some(pattern_index);
                    star_input = input_index;
                    pattern_index += 1;
                } else {
                    pattern_index += 1;
                    input_index += 1;
                }
            } else if let Some(star_index) = star {
                pattern_index = star_index + 1;
                star_input += 1;
                input_index = star_input;
            } else {
                return false;
            }
        }
        while pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
            pattern_index += 1;
        }
        pattern_index == pattern.len()
    }

    fn specificity(&self) -> usize {
        self.0.bytes().filter(|byte| *byte != b'*').count()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LimitLevel {
    Global,
    Namespace,
    Service,
    Handler,
    Entity,
    Scope,
    Deployment,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RateLimit {
    pub capacity: u32,
    pub refill_per_second: f64,
}

impl RateLimit {
    pub fn new(capacity: u32, refill_per_second: f64) -> Result<Self, RuleBookError> {
        if capacity == 0 || !refill_per_second.is_finite() || refill_per_second <= 0.0 {
            return Err(RuleBookError::InvalidRule("rate must be positive".into()));
        }
        Ok(Self {
            capacity,
            refill_per_second,
        })
    }

    pub fn per_second(rate: f64) -> Self {
        Self {
            capacity: rate.ceil().max(1.0) as u32,
            refill_per_second: rate,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuleLimits {
    pub max_concurrency: Option<u32>,
    pub rate: Option<RateLimit>,
    pub level: LimitLevel,
}

impl Default for RuleLimits {
    fn default() -> Self {
        Self {
            max_concurrency: None,
            rate: None,
            level: LimitLevel::Global,
        }
    }
}

impl RuleLimits {
    fn validate(&self) -> Result<(), RuleBookError> {
        if self.max_concurrency == Some(0) {
            return Err(RuleBookError::InvalidRule(
                "max_concurrency must be positive".into(),
            ));
        }
        if let Some(rate) = &self.rate {
            RateLimit::new(rate.capacity, rate.refill_per_second)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuleSelector {
    pub target: Pattern,
    pub scope: Option<Pattern>,
    pub namespace: Option<Pattern>,
    pub environment: Option<Pattern>,
}

impl RuleSelector {
    pub fn any() -> Self {
        Self {
            target: Pattern::any(),
            scope: None,
            namespace: None,
            environment: None,
        }
    }

    pub fn target(value: impl Into<String>) -> Self {
        Self {
            target: Pattern::new(value).unwrap_or_else(|_| Pattern::any()),
            ..Self::any()
        }
    }

    pub fn scope(value: impl Into<String>) -> Self {
        Self {
            scope: Some(Pattern::new(value).unwrap_or_else(|_| Pattern::any())),
            ..Self::any()
        }
    }

    fn matches(&self, target: &InvocationTarget, context: &ExecutionContext) -> bool {
        self.target.matches(&target.canonical())
            && self.scope.as_ref().is_none_or(|pattern| {
                target
                    .scope()
                    .is_some_and(|scope| pattern.matches(scope.as_str()))
            })
            && self
                .namespace
                .as_ref()
                .is_none_or(|pattern| pattern.matches(&context.namespace))
            && self
                .environment
                .as_ref()
                .is_none_or(|pattern| pattern.matches(&context.environment))
    }

    fn specificity(&self) -> usize {
        self.target.specificity()
            + self.scope.as_ref().map_or(0, Pattern::specificity)
            + self.namespace.as_ref().map_or(0, Pattern::specificity)
            + self.environment.as_ref().map_or(0, Pattern::specificity)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Rule {
    pub id: RuleId,
    pub selector: RuleSelector,
    pub limits: RuleLimits,
    pub priority: i32,
    pub enabled: bool,
}

impl Rule {
    pub fn new(id: impl Into<String>, selector: RuleSelector, limits: RuleLimits) -> Self {
        Self {
            id: RuleId(id.into()),
            selector,
            limits,
            priority: 0,
            enabled: true,
        }
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum RuleBookError {
    #[error("invalid rule: <redacted>")]
    InvalidRule(String),
    #[error("invalid pattern: <redacted>")]
    InvalidPattern(String),
    #[error("duplicate rule id: <redacted>")]
    DuplicateRule(String),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuleBook {
    pub version: u64,
    pub rules: Vec<Rule>,
}

impl RuleBook {
    pub fn validate(&self) -> Result<(), RuleBookError> {
        let mut ids = BTreeSet::new();
        for rule in &self.rules {
            if !ids.insert(rule.id.clone()) {
                return Err(RuleBookError::DuplicateRule(rule.id.to_string()));
            }
            rule.limits.validate()?;
        }
        Ok(())
    }

    pub fn resolve(&self, target: &InvocationTarget, context: &ExecutionContext) -> ResolvedLimits {
        let mut per_level = BTreeMap::new();
        for level in [
            LimitLevel::Global,
            LimitLevel::Namespace,
            LimitLevel::Service,
            LimitLevel::Handler,
            LimitLevel::Entity,
            LimitLevel::Scope,
            LimitLevel::Deployment,
        ] {
            let mut candidates: Vec<&Rule> = self
                .rules
                .iter()
                .filter(|rule| {
                    rule.enabled
                        && rule.limits.level == level
                        && rule.selector.matches(target, context)
                })
                .collect();
            candidates.sort_by(|left, right| {
                restrictive_cmp(left, right)
                    .then_with(|| right.priority.cmp(&left.priority))
                    .then_with(|| {
                        right
                            .selector
                            .specificity()
                            .cmp(&left.selector.specificity())
                    })
                    .then_with(|| left.id.cmp(&right.id))
            });
            if let Some(rule) = candidates.first() {
                per_level.insert(level, (rule.id.clone(), rule.limits.clone()));
            }
        }
        ResolvedLimits {
            per_level,
            rulebook_version: self.version,
        }
    }
}

fn restrictive_cmp(left: &Rule, right: &Rule) -> Ordering {
    left.limits
        .max_concurrency
        .unwrap_or(u32::MAX)
        .cmp(&right.limits.max_concurrency.unwrap_or(u32::MAX))
        .then_with(|| {
            left.limits
                .rate
                .as_ref()
                .map_or(f64::INFINITY, |rate| rate.refill_per_second)
                .total_cmp(
                    &right
                        .limits
                        .rate
                        .as_ref()
                        .map_or(f64::INFINITY, |rate| rate.refill_per_second),
                )
        })
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedLimits {
    pub per_level: BTreeMap<LimitLevel, (RuleId, RuleLimits)>,
    pub rulebook_version: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BlockedKind {
    Concurrency,
    Rate,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockedBy {
    pub level: LimitLevel,
    pub rule: Option<RuleId>,
    pub limit_key: String,
    pub kind: BlockedKind,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermitRequest {
    pub permit_id: String,
    pub limits: ResolvedLimits,
    #[serde(with = "duration_millis")]
    pub lease: Duration,
    pub limit_keys: BTreeMap<LimitLevel, String>,
}

impl PermitRequest {
    pub fn new(permit_id: impl Into<String>, limits: ResolvedLimits) -> Self {
        Self {
            permit_id: permit_id.into(),
            limits,
            lease: Duration::from_secs(30),
            limit_keys: BTreeMap::new(),
        }
    }

    pub fn with_lease(mut self, lease: Duration) -> Self {
        self.lease = lease;
        self
    }

    pub fn with_limit_key(mut self, level: LimitLevel, key: impl Into<String>) -> Self {
        self.limit_keys.insert(level, key.into());
        self
    }

    pub fn key_for(&self, level: LimitLevel) -> String {
        self.limit_keys
            .get(&level)
            .cloned()
            .unwrap_or_else(|| format!("{level:?}"))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PermitOutcome {
    Granted {
        permit_id: String,
        lease_expires_at: DateTime<Utc>,
    },
    Denied {
        blocked_by: BlockedBy,
        retry_at: Option<DateTime<Utc>>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CounterExactness {
    Exact,
    Approximate,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LimitCapabilities {
    pub global: CounterExactness,
    pub namespace: CounterExactness,
    pub service: CounterExactness,
    pub handler: CounterExactness,
    pub entity: CounterExactness,
    pub scope: CounterExactness,
    pub deployment: CounterExactness,
    pub token_bucket: CounterExactness,
}

mod duration_millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(duration.as_millis().min(u128::from(u64::MAX)) as u64)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Duration::from_millis(u64::deserialize(deserializer)?))
    }
}

impl Default for LimitCapabilities {
    fn default() -> Self {
        Self {
            global: CounterExactness::Exact,
            namespace: CounterExactness::Exact,
            service: CounterExactness::Exact,
            handler: CounterExactness::Exact,
            entity: CounterExactness::Exact,
            scope: CounterExactness::Exact,
            deployment: CounterExactness::Exact,
            token_bucket: CounterExactness::Approximate,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::Scope;

    use crate::policy::rules::{
        BTreeMap, Duration, ExecutionContext, InvocationTarget, LimitLevel, Pattern, PermitRequest,
        RateLimit, ResolvedLimits, Rule, RuleBook, RuleBookError, RuleId, RuleLimits, RuleSelector,
    };

    fn target() -> InvocationTarget {
        InvocationTarget::Service {
            service: "payments".into(),
            handler: "charge".into(),
            scope: None,
        }
    }

    #[test]
    fn patterns_match_wildcards_and_reject_invalid_values() {
        // Arrange
        let pattern = Pattern::new("pay*charge").unwrap();

        // Act
        let matches = pattern.matches("payments-charge");
        let mismatch = pattern.matches("payments-refund");
        let empty = Pattern::new(" ");
        let control = Pattern::new("bad\nvalue");

        // Assert
        assert!(matches);
        assert!(!mismatch);
        assert!(empty.is_err());
        assert!(control.is_err());
        assert_eq!(Pattern::any().specificity(), 0);
    }

    #[test]
    fn rulebook_validation_and_resolution_choose_the_most_restrictive_enabled_rule() {
        // Arrange
        let context = ExecutionContext {
            namespace: "tenant-a".into(),
            ..ExecutionContext::default()
        };
        let mut selector = RuleSelector::any();
        selector.namespace = Some(Pattern::new("tenant-*").unwrap());
        let broad = Rule::new(
            "broad",
            RuleSelector::any(),
            RuleLimits {
                max_concurrency: Some(10),
                rate: None,
                level: LimitLevel::Global,
            },
        );
        let strict = Rule::new(
            "strict",
            selector,
            RuleLimits {
                max_concurrency: Some(2),
                rate: None,
                level: LimitLevel::Global,
            },
        );
        let book = RuleBook {
            version: 7,
            rules: vec![broad, strict],
        };

        // Act
        let resolved = book.resolve(&target(), &context);
        let duplicate = RuleBook {
            version: 1,
            rules: vec![
                Rule::new("same", RuleSelector::any(), RuleLimits::default()),
                Rule::new("same", RuleSelector::any(), RuleLimits::default()),
            ],
        };

        // Assert
        assert!(book.validate().is_ok());
        assert_eq!(resolved.rulebook_version, 7);
        assert_eq!(resolved.per_level[&LimitLevel::Global].0.as_str(), "strict");
        assert_eq!(
            resolved.per_level[&LimitLevel::Global].1.max_concurrency,
            Some(2)
        );
        assert!(matches!(
            duplicate.validate(),
            Err(RuleBookError::DuplicateRule(_))
        ));
    }

    #[test]
    fn rates_and_permit_requests_validate_and_preserve_limit_keys() {
        // Arrange
        let rate = RateLimit::new(10, 2.5).unwrap();
        let limits = ResolvedLimits {
            per_level: BTreeMap::new(),
            rulebook_version: 1,
        };

        // Act
        let request = PermitRequest::new("permit", limits)
            .with_lease(Duration::from_secs(4))
            .with_limit_key(LimitLevel::Service, "payments");
        let invalid_rate = RateLimit::new(0, 1.0);
        let invalid_nan = RateLimit::new(1, f64::NAN);

        // Assert
        assert_eq!(rate.capacity, 10);
        assert_eq!(request.lease, Duration::from_secs(4));
        assert_eq!(request.key_for(LimitLevel::Service), "payments");
        assert_eq!(request.key_for(LimitLevel::Global), "Global");
        assert!(invalid_rate.is_err());
        assert!(invalid_nan.is_err());
        assert_eq!(RateLimit::per_second(2.1).capacity, 3);
    }

    #[test]
    fn rule_selectors_and_limits_cover_mismatches_and_invalid_rate_shapes() {
        let context = ExecutionContext {
            namespace: "tenant-a".into(),
            environment: "prod".into(),
            ..ExecutionContext::default()
        };
        let target = target();
        let selector = RuleSelector {
            target: Pattern::new("payments:*").unwrap(),
            scope: Some(Pattern::new("scope").unwrap()),
            namespace: Some(Pattern::new("tenant-*").unwrap()),
            environment: Some(Pattern::new("prod").unwrap()),
        };
        assert!(!selector.matches(&target, &context));
        assert!(RuleSelector::target("service:payments#*").matches(&target, &context));
        assert!(RuleSelector::scope("scope*").specificity() > 0);
        assert!(RuleId::new(" ").is_err());
        assert!(Pattern::new("x".repeat(257)).is_err());
        assert!(RateLimit::new(1, f64::INFINITY).is_err());
        assert!(RateLimit::new(1, -1.0).is_err());
        assert!(
            RuleLimits {
                max_concurrency: Some(0),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            RuleLimits {
                max_concurrency: None,
                rate: Some(RateLimit {
                    capacity: 0,
                    refill_per_second: 1.0
                }),
                level: LimitLevel::Global,
            }
            .validate()
            .is_err()
        );
        let book = RuleBook::default();
        assert!(book.resolve(&target, &context).per_level.is_empty());
        let disabled = Rule {
            enabled: false,
            ..Rule::new("disabled", RuleSelector::any(), RuleLimits::default())
        };
        assert!(
            RuleBook {
                rules: vec![disabled],
                ..Default::default()
            }
            .resolve(&target, &context)
            .per_level
            .is_empty()
        );
    }

    #[test]
    fn selectors_match_scope_namespace_and_environment_constraints() {
        let target = InvocationTarget::Service {
            service: "payments".into(),
            handler: "charge".into(),
            scope: Some(Scope::new("tenant-scope").unwrap()),
        };
        let context = ExecutionContext {
            namespace: "production".into(),
            environment: "staging".into(),
            ..Default::default()
        };
        let selector = RuleSelector {
            target: Pattern::new("service:payments#charge").unwrap(),
            scope: Some(Pattern::new("tenant-*").unwrap()),
            namespace: Some(Pattern::new("prod*").unwrap()),
            environment: Some(Pattern::new("stag*").unwrap()),
        };
        assert!(selector.matches(&target, &context));
        assert!(
            !RuleSelector {
                scope: Some(Pattern::new("other").unwrap()),
                ..selector.clone()
            }
            .matches(&target, &context)
        );
        assert!(
            !RuleSelector {
                namespace: Some(Pattern::new("dev").unwrap()),
                ..selector.clone()
            }
            .matches(&target, &context)
        );
        assert!(
            !RuleSelector {
                environment: Some(Pattern::new("prod").unwrap()),
                ..selector
            }
            .matches(&target, &context)
        );
        assert!(Pattern::new("a*b*c").unwrap().matches("axbyc"));
        assert!(!Pattern::new("a*b*c").unwrap().matches("axbyd"));
    }

    #[test]
    fn rule_resolution_uses_rate_as_the_tiebreaker_and_serializes_permits() {
        let target = target();
        let context = ExecutionContext::default();
        let fast = Rule::new(
            "fast",
            RuleSelector::any(),
            RuleLimits {
                max_concurrency: Some(2),
                rate: Some(RateLimit::per_second(5.0)),
                level: LimitLevel::Service,
            },
        );
        let slow = Rule::new(
            "slow",
            RuleSelector::any(),
            RuleLimits {
                max_concurrency: Some(2),
                rate: Some(RateLimit::per_second(1.0)),
                level: LimitLevel::Service,
            },
        );
        let book = RuleBook {
            version: 2,
            rules: vec![fast, slow],
        };
        let resolved = book.resolve(&target, &context);
        assert_eq!(resolved.per_level[&LimitLevel::Service].0.as_str(), "slow");
        let request = PermitRequest::new("id", resolved).with_lease(Duration::from_millis(9));
        let encoded = serde_json::to_value(&request).unwrap();
        assert_eq!(encoded["lease"], 9);
        let decoded: PermitRequest = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.lease, Duration::from_millis(9));
    }

    #[test]
    fn patterns_and_rule_resolution_cover_trailing_wildcards_and_priority_ties() {
        assert!(Pattern::new("abc*").unwrap().matches("abc"));
        assert!(Pattern::new("***").unwrap().matches("anything"));
        assert!(!Pattern::new("abc").unwrap().matches("abcd"));

        let context = ExecutionContext::default();
        let target = target();
        let lower_priority = Rule {
            priority: 1,
            ..Rule::new(
                "z-rule",
                RuleSelector::any(),
                RuleLimits {
                    max_concurrency: None,
                    rate: Some(RateLimit::per_second(2.0)),
                    level: LimitLevel::Handler,
                },
            )
        };
        let higher_priority = Rule {
            priority: 2,
            ..Rule::new(
                "a-rule",
                RuleSelector::any(),
                RuleLimits {
                    max_concurrency: None,
                    rate: Some(RateLimit::per_second(2.0)),
                    level: LimitLevel::Handler,
                },
            )
        };
        let resolved = RuleBook {
            version: 4,
            rules: vec![lower_priority, higher_priority],
        }
        .resolve(&target, &context);
        assert_eq!(
            resolved.per_level[&LimitLevel::Handler].0.as_str(),
            "a-rule"
        );
        assert_eq!(RuleLimits::default().level, LimitLevel::Global);
    }
}
