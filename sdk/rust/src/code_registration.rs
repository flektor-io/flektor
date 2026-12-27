use crate::client::{FlektorError, Scope, WorkflowRegistrationRequest, WorkflowRegistrationSource};
use crate::code::host::{CodeWorkflowDefinition, CodeWorkflowDescriptor};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use flektor_contracts::domain::context::ProductScope;

impl WorkflowRegistrationSource for CodeWorkflowDescriptor {
    fn registration_request(
        &self,
        scope: &Scope,
        worker_id: &str,
    ) -> Result<WorkflowRegistrationRequest, FlektorError> {
        if worker_id.trim().is_empty() || worker_id.trim() != worker_id {
            return Err(FlektorError::InvalidWorkflowDefinition(
                "worker id must be non-empty and trimmed".into(),
            ));
        }
        let registration = self
            .registration(ProductScope::default())
            .map_err(|error| FlektorError::InvalidWorkflowDefinition(error.to_string()))?;
        let workflow_id = self.workflow_id().to_owned();
        let workflow_version = self.version().to_owned();
        let request_id = format!("flektor-rust-sdk-code-{workflow_id}-{workflow_version}");
        let manifest = serde_json::to_vec(self.manifest())?;
        Ok(WorkflowRegistrationRequest {
            method_path: "/flektor.code.v1.CodeService/RegisterWorkflow",
            workflow_id: workflow_id.clone(),
            workflow_version: workflow_version.clone(),
            request: serde_json::json!({
                "scope": scope,
                "requestId": request_id,
                "idempotencyKey": format!("flektor-rust-sdk-code-{workflow_id}-{workflow_version}"),
                "workflowId": workflow_id,
                "workflowVersion": workflow_version,
                "manifestJson": STANDARD.encode(manifest),
                "artifactJson": STANDARD.encode(&registration.artifact.canonical_bytes),
                "digest": self.digest().to_string(),
                "workerId": worker_id,
            }),
        })
    }
}

impl WorkflowRegistrationSource for CodeWorkflowDefinition {
    fn registration_request(
        &self,
        scope: &Scope,
        worker_id: &str,
    ) -> Result<WorkflowRegistrationRequest, FlektorError> {
        self.descriptor().registration_request(scope, worker_id)
    }
}

#[cfg(test)]
mod tests {
    use crate::client::{Scope, WorkflowRegistrationSource};
    use crate::code::host::CodeWorkflowDescriptor;
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use flektor_contracts::domain::workflow::DefinitionDigest;

    #[test]
    fn descriptor_uses_the_shared_registration_interface() {
        // Arrange
        let descriptor = CodeWorkflowDescriptor::new("orders", "1.0.0", "orders", &["orders"], &[]);

        // Act
        let request = descriptor
            .registration_request(
                &Scope::new("test-org", "test-project", "test"),
                "rust-worker",
            )
            .expect("registration request");

        // Assert
        assert_eq!(
            request.method_path,
            "/flektor.code.v1.CodeService/RegisterWorkflow"
        );
        assert_eq!(request.workflow_id, "orders");
        assert_eq!(request.workflow_version, "1.0.0");
        assert_eq!(request.request["workerId"], "rust-worker");
        let manifest_bytes = STANDARD
            .decode(
                request.request["manifestJson"]
                    .as_str()
                    .expect("manifest JSON bytes"),
            )
            .expect("base64 manifest");
        let manifest: serde_json::Value =
            serde_json::from_slice(&manifest_bytes).expect("manifest JSON");
        assert_eq!(manifest["codeVersion"], "1.0.0");
        let artifact_bytes = STANDARD
            .decode(
                request.request["artifactJson"]
                    .as_str()
                    .expect("artifact JSON bytes"),
            )
            .expect("base64 artifact");
        let artifact: serde_json::Value =
            serde_json::from_slice(&artifact_bytes).expect("canonical artifact");
        assert_eq!(artifact["workflowId"], "orders");
        assert_eq!(artifact["entrypoint"], "orders");
        assert_eq!(
            DefinitionDigest::from_canonical_bytes(&artifact_bytes).to_string(),
            request.request["digest"]
        );
    }
}
