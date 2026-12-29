//! Durable worker build registration and rollout selection.

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::domain::context::{NodeContext, ProductScope};
use crate::domain::deployment::{
    DeploymentBuild, DeploymentId, RolloutDecision, RolloutPolicyRecord, SetBuildStateRequest,
    SetRolloutPolicyRequest,
};
use crate::domain::error::CoreError;
use crate::ports::runtime::ConnectorKey;
use serde::{Deserialize, Serialize};

const MAX_DEPLOYMENT_PAGE_TOKEN_BYTES: usize = 2_048;

pub const DEPLOYMENT_REGISTRY_PORT_NAME: &str = "deployment_registry";
pub const DEFAULT_DEPLOYMENT_NAME: &str = "default";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeploymentMutationIdentity {
    pub engine_instance_id: String,
    pub engine_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeploymentBuildPageRequest {
    pub scope: ProductScope,
    pub page_size: usize,
    pub page_token: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeploymentBuildPage {
    pub builds: Vec<DeploymentBuild>,
    pub next_page_token: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeploymentBuildCursor {
    scope: ProductScope,
    deployment_name: String,
    build_id: String,
}

impl DeploymentBuildCursor {
    pub fn after(scope: &ProductScope, build: &DeploymentBuild) -> Self {
        Self {
            scope: scope.clone(),
            deployment_name: build.deployment.name.clone(),
            build_id: build.build_id.clone(),
        }
    }

    pub fn encode(&self) -> Result<String, CoreError> {
        let bytes = serde_json::to_vec(self).map_err(|_| CoreError::InvalidCommand {
            reason: "deployment page token is invalid".into(),
        })?;
        if bytes.len() > MAX_DEPLOYMENT_PAGE_TOKEN_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "deployment page token is invalid".into(),
            });
        }
        Ok(URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn deployment_name(&self) -> &str {
        &self.deployment_name
    }

    pub fn build_id(&self) -> &str {
        &self.build_id
    }

    pub fn decode(token: &str, scope: &ProductScope) -> Result<Self, CoreError> {
        if token.is_empty() || token.len() > MAX_DEPLOYMENT_PAGE_TOKEN_BYTES * 2 {
            return Err(CoreError::InvalidCommand {
                reason: "deployment page token is invalid".into(),
            });
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| CoreError::InvalidCommand {
                reason: "deployment page token is invalid".into(),
            })?;
        if bytes.len() > MAX_DEPLOYMENT_PAGE_TOKEN_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "deployment page token is invalid".into(),
            });
        }
        let cursor: Self =
            serde_json::from_slice(&bytes).map_err(|_| CoreError::InvalidCommand {
                reason: "deployment page token is invalid".into(),
            })?;
        if &cursor.scope != scope
            || cursor.deployment_name.trim().is_empty()
            || cursor.deployment_name.len() > 128
            || cursor.build_id.trim().is_empty()
            || cursor.build_id.len() > 256
        {
            return Err(CoreError::InvalidCommand {
                reason: "deployment page token is invalid for the requested scope".into(),
            });
        }
        Ok(cursor)
    }
}

impl DeploymentMutationIdentity {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.engine_instance_id.trim().is_empty() || self.engine_epoch == 0 {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }
}

#[async_trait]
pub trait DeploymentRegistryPort: Send + Sync {
    async fn register_worker_build(
        &self,
        context: &NodeContext,
        build: DeploymentBuild,
        worker_id: &str,
        session_id: &str,
        identity: &DeploymentMutationIdentity,
    ) -> Result<DeploymentBuild, CoreError>;

    async fn list_builds(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError>;

    async fn list_builds_page(
        &self,
        context: &NodeContext,
        request: &DeploymentBuildPageRequest,
    ) -> Result<DeploymentBuildPage, CoreError>;

    async fn list_all_builds(
        &self,
        context: &NodeContext,
        organization_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError>;

    async fn get_builds(
        &self,
        context: &NodeContext,
        deployment: &DeploymentId,
    ) -> Result<Vec<DeploymentBuild>, CoreError>;

    async fn get_rollout_policy(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        workflow_id: &str,
    ) -> Result<Option<RolloutPolicyRecord>, CoreError>;

    async fn set_rollout_policy(
        &self,
        context: &NodeContext,
        request: &SetRolloutPolicyRequest,
        identity: &DeploymentMutationIdentity,
    ) -> Result<RolloutPolicyRecord, CoreError>;

    async fn set_build_state(
        &self,
        _context: &NodeContext,
        _request: &SetBuildStateRequest,
        _identity: &DeploymentMutationIdentity,
    ) -> Result<DeploymentBuild, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "DeploymentRegistry build state mutation".into(),
        })
    }

    async fn select_build(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        workflow_id: &str,
        key: &str,
    ) -> Result<Option<RolloutDecision>, CoreError>;
}

pub struct DeploymentRegistryConnectorKey;

impl ConnectorKey for DeploymentRegistryConnectorKey {
    type Port = dyn DeploymentRegistryPort;

    const NAME: &'static str = DEPLOYMENT_REGISTRY_PORT_NAME;
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_DEPLOYMENT_NAME, DEPLOYMENT_REGISTRY_PORT_NAME, DeploymentBuildCursor,
        DeploymentMutationIdentity, DeploymentRegistryConnectorKey,
    };
    use crate::domain::context::ProductScope;
    use crate::ports::runtime::ConnectorKey;

    #[test]
    fn deployment_registry_connector_has_a_stable_name() {
        // Arrange
        let expected = "deployment_registry";

        // Act
        let actual = DeploymentRegistryConnectorKey::NAME;

        // Assert
        assert_eq!(actual, expected);
        assert_eq!(actual, DEPLOYMENT_REGISTRY_PORT_NAME);
        assert_eq!(DEFAULT_DEPLOYMENT_NAME, "default");
    }

    #[test]
    fn deployment_mutations_require_a_live_engine_identity() {
        // Arrange
        let valid = DeploymentMutationIdentity {
            engine_instance_id: "host/boot".into(),
            engine_epoch: 3,
        };
        let invalid = DeploymentMutationIdentity {
            engine_instance_id: String::new(),
            engine_epoch: 0,
        };

        // Act
        let valid_result = valid.validate();
        let invalid_result = invalid.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert!(invalid_result.is_err());
    }

    #[test]
    fn deployment_page_cursor_round_trips_and_is_bound_to_scope() {
        // Arrange
        let scope = ProductScope::new("org-a", "project-a", "prod").expect("scope");
        let cursor = DeploymentBuildCursor {
            scope: scope.clone(),
            deployment_name: "billing".into(),
            build_id: "build-42".into(),
        };
        let token = cursor.encode().expect("encoded cursor");

        // Act
        let decoded = DeploymentBuildCursor::decode(&token, &scope).expect("decoded cursor");
        let other_scope = ProductScope::new("org-b", "project-a", "prod").expect("scope");
        let cross_scope = DeploymentBuildCursor::decode(&token, &other_scope);

        // Assert
        assert_eq!(decoded, cursor);
        assert!(cross_scope.is_err());
    }

    #[test]
    fn deployment_page_cursor_rejects_malformed_tokens() {
        // Arrange
        let scope = ProductScope::new("org-a", "project-a", "prod").expect("scope");

        // Act
        let decoded = DeploymentBuildCursor::decode("not-a-cursor", &scope);

        // Assert
        assert!(decoded.is_err());
    }
}
