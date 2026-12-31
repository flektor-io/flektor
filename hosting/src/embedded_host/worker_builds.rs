//! Records the builds of the remote workers that a served Host admits.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use tokio::sync::RwLock;

use super::FlektorRuntime;
use crate::contracts::ports::{ConnectorKey, DeploymentRegistryPort, WorkerHello};
use crate::domain::context::{NodeContext, ProductScope};
use crate::protocol_impl::{
    DirectWorkerAdmission, WorkerActivationAdmission, WorkerActivationBinding,
};

use super::EmbeddedControlHost;

/// Names the product scope under which a served Host records worker builds.
pub struct WorkerBuildScopeConnectorKey;

impl ConnectorKey for WorkerBuildScopeConnectorKey {
    type Port = ProductScope;

    const NAME: &'static str = "worker_build_scope";
}

/// The direct admission, plus the registration of the build of the worker.
struct BuildRecordingAdmission {
    direct: DirectWorkerAdmission,
    runtime: Arc<RwLock<FlektorRuntime>>,
    registry: Arc<dyn DeploymentRegistryPort>,
    scope: ProductScope,
}

#[async_trait]
impl WorkerActivationAdmission for BuildRecordingAdmission {
    async fn admit(&self, hello: &WorkerHello) -> Result<Option<WorkerActivationBinding>, String> {
        let Some(mut binding) = self.direct.admit(hello).await? else {
            return Ok(None);
        };
        let identity = self
            .runtime
            .read()
            .await
            .deployment_mutation_identity()
            .await
            .ok_or_else(|| {
                "deployment registration requires active engine membership".to_owned()
            })?;
        let build = hello
            .deployment_build(self.scope.clone(), Utc::now())
            .map_err(|error| error.to_string())?;
        let session = [&hello.session_id, &hello.worker_instance_id]
            .into_iter()
            .find(|value| !value.is_empty())
            .unwrap_or(&hello.worker_id);
        let mut context = NodeContext::new();
        context.execution.scope = self.scope.clone();
        let build = self
            .registry
            .register_worker_build(&context, build, &hello.worker_id, session, &identity)
            .await
            .map_err(|error| error.to_string())?;
        binding.deployment_build = Some(build);
        Ok(Some(binding))
    }
}

impl EmbeddedControlHost {
    /// Returns the admission of the remote workers of one queue. It records their builds when the
    /// Host has a deployment registry and a scope for them.
    #[doc(hidden)]
    pub fn worker_admission(&self, queue: &str) -> Arc<dyn WorkerActivationAdmission> {
        let direct = DirectWorkerAdmission::new(queue);
        match &self.worker_builds {
            Some((registry, scope)) => Arc::new(BuildRecordingAdmission {
                direct,
                runtime: Arc::clone(&self.runtime),
                registry: Arc::clone(registry),
                scope: scope.clone(),
            }),
            None => Arc::new(direct),
        }
    }
}
