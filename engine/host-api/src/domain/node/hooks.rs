use serde::{Deserialize, Serialize};

use crate::domain::node::{NodeDefinition, NodeExecutionState};

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LifecycleHooks {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub init: Option<Box<NodeDefinition>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub success: Option<Box<NodeDefinition>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<Box<NodeDefinition>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancelled: Option<Box<NodeDefinition>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit: Option<Box<NodeDefinition>>,
}

impl LifecycleHooks {
    pub fn is_empty(&self) -> bool {
        HookMoment::ALL
            .iter()
            .all(|moment| self.get(*moment).is_none())
    }

    pub fn iter(&self) -> impl Iterator<Item = (HookMoment, &NodeDefinition)> {
        HookMoment::ALL
            .into_iter()
            .filter_map(|moment| self.get(moment).map(|node| (moment, node)))
    }

    pub fn get(&self, moment: HookMoment) -> Option<&NodeDefinition> {
        match moment {
            HookMoment::Init => self.init.as_deref(),
            HookMoment::Success => self.success.as_deref(),
            HookMoment::Failure => self.failure.as_deref(),
            HookMoment::Cancelled => self.cancelled.as_deref(),
            HookMoment::Exit => self.exit.as_deref(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookMoment {
    Init,
    Success,
    Failure,
    Cancelled,
    Exit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookFailurePolicy {
    #[default]
    Fail,
    Record,
}

impl HookMoment {
    pub const ALL: [Self; 5] = [
        Self::Init,
        Self::Success,
        Self::Failure,
        Self::Cancelled,
        Self::Exit,
    ];

    pub const fn default_failure_policy(self) -> HookFailurePolicy {
        match self {
            Self::Init | Self::Exit => HookFailurePolicy::Fail,
            Self::Success | Self::Failure | Self::Cancelled => HookFailurePolicy::Record,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookResult {
    pub moment: HookMoment,
    pub status: NodeExecutionState,
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{HookFailurePolicy, HookMoment};

    #[test]
    fn each_moment_carries_its_own_default_failure_policy() {
        // Arrange
        let moments = HookMoment::ALL;

        // Act
        let policies = moments.map(HookMoment::default_failure_policy);

        // Assert
        assert_eq!(
            policies,
            [
                HookFailurePolicy::Fail,
                HookFailurePolicy::Record,
                HookFailurePolicy::Record,
                HookFailurePolicy::Record,
                HookFailurePolicy::Fail
            ]
        );
    }
}
