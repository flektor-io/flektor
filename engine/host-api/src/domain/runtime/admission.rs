use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::context::ProductScope;
use crate::domain::error::CoreError;
use crate::domain::utils::Component;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", content = "selector", rename_all = "snake_case")]
pub enum AdmissionSelector {
    Host,
    Tenant(ProductScope),
    Organization {
        organization_id: String,
    },
    Workflow {
        scope: ProductScope,
        workflow_id: String,
    },
}

impl AdmissionSelector {
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Host => "host",
            Self::Tenant(_) => "tenant",
            Self::Organization { .. } => "tenant",
            Self::Workflow { .. } => "workflow",
        }
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::Host => Ok(()),
            Self::Tenant(scope) => scope.validate(),
            Self::Organization { organization_id } => {
                Component::validate(organization_id, "organization_id")
            }
            Self::Workflow { scope, workflow_id } => {
                scope.validate()?;
                Component::validate(workflow_id, "workflow_id")
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdmissionPause {
    pub reason: String,
    pub since: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum AdmissionState {
    Open { revision: u64 },
    Paused { pause: AdmissionPause },
}

impl AdmissionState {
    pub const fn revision(&self) -> u64 {
        match self {
            Self::Open { revision } => *revision,
            Self::Paused { pause } => pause.revision,
        }
    }

    pub const fn is_paused(&self) -> bool {
        matches!(self, Self::Paused { .. })
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Duration as ChronoDuration, TimeZone, Utc};

    use super::{AdmissionPause, AdmissionSelector, AdmissionState};
    use crate::domain::context::ProductScope;

    #[test]
    fn selectors_round_trip_with_stable_discriminants() {
        // Arrange
        let scope = ProductScope::new("org", "project", "prod").expect("valid scope");
        let selectors = [
            AdmissionSelector::Host,
            AdmissionSelector::Tenant(scope.clone()),
            AdmissionSelector::Organization {
                organization_id: "org".into(),
            },
            AdmissionSelector::Workflow {
                scope,
                workflow_id: "checkout".into(),
            },
        ];

        // Act
        let encoded = selectors
            .iter()
            .map(|selector| serde_json::to_value(selector).expect("encoded"))
            .collect::<Vec<_>>();
        let decoded = encoded
            .iter()
            .cloned()
            .map(|selector| serde_json::from_value(selector).expect("decoded selector"))
            .collect::<Vec<AdmissionSelector>>();

        // Assert
        assert_eq!(decoded, selectors);
        assert_eq!(encoded[0]["kind"], "host");
        assert_eq!(encoded[1]["kind"], "tenant");
        assert_eq!(encoded[2]["kind"], "organization");
        assert_eq!(encoded[3]["kind"], "workflow");
    }

    #[test]
    fn paused_state_round_trips_its_revision_and_expiration() {
        // Arrange
        let since = Utc
            .with_ymd_and_hms(2026, 10, 17, 12, 0, 0)
            .single()
            .expect("timestamp");
        let state = AdmissionState::Paused {
            pause: AdmissionPause {
                reason: "maintenance".into(),
                since,
                expires_at: Some(since + ChronoDuration::seconds(30)),
                revision: 7,
            },
        };

        // Act
        let encoded = serde_json::to_value(&state).expect("encoded state");
        let decoded: AdmissionState = serde_json::from_value(encoded).expect("decoded state");

        // Assert
        assert_eq!(decoded, state);
        assert_eq!(state.revision(), 7);
        assert!(state.is_paused());
    }
}
