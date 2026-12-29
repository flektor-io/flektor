use serde::{Deserialize, Serialize};

use crate::domain::error::CoreError;
use crate::domain::utils::Component;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Organization, project, and environment boundary for product-owned records.
pub struct ProductScope {
    /// Identifier of the organization that owns the record.
    pub organization_id: String,
    /// Identifier of the project within the organization.
    pub project_id: String,
    /// Environment within the project.
    pub environment: String,
}

impl Default for ProductScope {
    fn default() -> Self {
        Self {
            organization_id: "local".into(),
            project_id: "local".into(),
            environment: "local".into(),
        }
    }
}

impl ProductScope {
    /// Creates a scope after validating each identifier.
    pub fn new(
        organization_id: impl Into<String>,
        project_id: impl Into<String>,
        environment: impl Into<String>,
    ) -> Result<Self, CoreError> {
        let scope = Self {
            organization_id: organization_id.into(),
            project_id: project_id.into(),
            environment: environment.into(),
        };
        scope.validate()?;
        Ok(scope)
    }

    /// Validates every scope identifier.
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.organization_id, "organization_id")?;
        Component::validate(&self.project_id, "project_id")?;
        Component::validate(&self.environment, "environment")?;
        Ok(())
    }

    /// Returns the canonical slash-separated scope key.
    pub fn canonical_key(&self) -> String {
        format!(
            "{}/{}/{}",
            self.organization_id, self.project_id, self.environment
        )
    }
}
