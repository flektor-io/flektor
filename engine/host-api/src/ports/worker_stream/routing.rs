//! Build routing rules and deterministic worker selection.

use crate::domain::error::CoreError;
use crate::domain::utils::Component;
use crate::ports::worker_stream::handshake::{OnUnreachable, Reachability};
use crate::ports::worker_stream::{MAX_BUILD_ID_BYTES, TOTAL_ROUTING_BASIS_POINTS};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BuildRoutingRule {
    pub build_id: String,
    #[serde(default)]
    pub compatible_builds: BTreeSet<String>,
    pub weight_basis_points: u16,
}

impl BuildRoutingRule {
    fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.build_id, "build_id", MAX_BUILD_ID_BYTES)?;
        if self.weight_basis_points > TOTAL_ROUTING_BASIS_POINTS {
            return Err(CoreError::InvalidCommand {
                reason: "build routing weight exceeds 10000 basis points".into(),
            });
        }
        for build in &self.compatible_builds {
            Component::validate_bounded(build, "compatible build_id", MAX_BUILD_ID_BYTES)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BuildRoutingTable {
    pub rules: Vec<BuildRoutingRule>,
}

impl BuildRoutingTable {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.rules.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "build routing requires at least one rule".into(),
            });
        }
        let mut ids = BTreeSet::new();
        let total = self.rules.iter().try_fold(0u32, |total, rule| {
            rule.validate()?;
            if !ids.insert(&rule.build_id) {
                return Err(CoreError::InvalidCommand {
                    reason: "build routing contains a duplicate build_id".into(),
                });
            }
            Ok(total + u32::from(rule.weight_basis_points))
        })?;
        if total != u32::from(TOTAL_ROUTING_BASIS_POINTS) {
            return Err(CoreError::InvalidCommand {
                reason: "build routing weights must sum to 10000 basis points".into(),
            });
        }
        Ok(())
    }

    pub fn select_build(
        &self,
        execution_id: &str,
        node: &str,
        attempt: u32,
    ) -> Result<&str, CoreError> {
        self.validate()?;
        let mut digest = Sha256::new();
        digest.update(execution_id.as_bytes());
        digest.update([0]);
        digest.update(node.as_bytes());
        digest.update([0]);
        digest.update(attempt.to_be_bytes());
        let digest = digest.finalize();
        let bucket = u16::from_be_bytes([digest[0], digest[1]]) % TOTAL_ROUTING_BASIS_POINTS;
        let mut cumulative = 0u16;
        for rule in &self.rules {
            cumulative = cumulative.saturating_add(rule.weight_basis_points);
            if bucket < cumulative {
                return Ok(rule.build_id.as_str());
            }
        }
        Err(CoreError::InvalidCommand {
            reason: "build routing did not select a build".into(),
        })
    }

    pub fn is_compatible(&self, pinned_build: &str, candidate_build: &str) -> bool {
        self.rules.iter().any(|rule| {
            rule.build_id == pinned_build
                && (candidate_build == pinned_build
                    || rule.compatible_builds.contains(candidate_build))
        })
    }

    pub fn select_for_attempt(
        &self,
        execution_id: &str,
        node: &str,
        attempt: u32,
        pinned_build: Option<&str>,
        pinned_reachability: Reachability,
        on_unreachable: OnUnreachable,
    ) -> Result<String, CoreError> {
        if let Some(pinned_build) = pinned_build
            && attempt > 0
            && pinned_reachability != Reachability::Unreachable
        {
            return Ok(pinned_build.to_string());
        }
        if pinned_reachability == Reachability::Unreachable {
            match on_unreachable {
                OnUnreachable::Fail => {
                    return Err(CoreError::InvalidCommand {
                        reason: "pinned build is unreachable".into(),
                    });
                }
                OnUnreachable::Pause => {
                    return Err(CoreError::InvalidCommand {
                        reason: "pinned build is unreachable; execution must pause".into(),
                    });
                }
                OnUnreachable::Reroute => {}
            }
        }
        self.select_build(execution_id, node, attempt)
            .map(str::to_string)
    }
}
