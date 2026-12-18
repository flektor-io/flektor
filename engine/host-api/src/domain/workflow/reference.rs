//! Public workflow selector shared by Graph and workflow extensions.

/// A workflow selector independent of its authoring model.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowRef {
    /// Namespace that scopes the workflow identifier.
    pub namespace: String,
    /// Stable identifier of the workflow.
    pub workflow_id: String,
    /// Environment in which the workflow is resolved.
    pub environment: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Exact workflow version to resolve, when selected.
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Version tag used instead of an exact version, when selected.
    pub version_tag: Option<String>,
}

impl WorkflowRef {
    /// Selects the latest version in the default namespace and environment.
    pub fn latest(workflow_id: impl Into<String>) -> Self {
        Self::in_scope_latest("default", "default", workflow_id)
    }

    /// Selects the latest version in an explicit namespace and environment.
    pub fn in_scope_latest(
        namespace: impl Into<String>,
        environment: impl Into<String>,
        workflow_id: impl Into<String>,
    ) -> Self {
        Self {
            namespace: namespace.into(),
            workflow_id: workflow_id.into(),
            environment: environment.into(),
            version: None,
            version_tag: None,
        }
    }

    /// Selects an exact version in the default namespace and environment.
    pub fn new(workflow_id: impl Into<String>, version: impl Into<String>) -> Self {
        Self {
            namespace: "default".into(),
            workflow_id: workflow_id.into(),
            environment: "default".into(),
            version: Some(version.into()),
            version_tag: None,
        }
    }

    /// Selects an exact version in a namespace and the default environment.
    pub fn in_namespace(
        namespace: impl Into<String>,
        workflow_id: impl Into<String>,
        version: impl Into<String>,
    ) -> Self {
        Self {
            namespace: namespace.into(),
            workflow_id: workflow_id.into(),
            environment: "default".into(),
            version: Some(version.into()),
            version_tag: None,
        }
    }

    /// Selects an exact version in an explicit namespace and environment.
    pub fn in_scope(
        namespace: impl Into<String>,
        environment: impl Into<String>,
        workflow_id: impl Into<String>,
        version: impl Into<String>,
    ) -> Self {
        Self {
            namespace: namespace.into(),
            workflow_id: workflow_id.into(),
            environment: environment.into(),
            version: Some(version.into()),
            version_tag: None,
        }
    }

    /// Selects a version tag in the default namespace and environment.
    pub fn by_tag(workflow_id: impl Into<String>, version_tag: impl Into<String>) -> Self {
        Self::in_namespace_by_tag("default", workflow_id, version_tag)
    }

    /// Selects a version tag in a namespace and the default environment.
    pub fn in_namespace_by_tag(
        namespace: impl Into<String>,
        workflow_id: impl Into<String>,
        version_tag: impl Into<String>,
    ) -> Self {
        Self {
            namespace: namespace.into(),
            workflow_id: workflow_id.into(),
            environment: "default".into(),
            version: None,
            version_tag: Some(version_tag.into()),
        }
    }

    /// Selects a version tag in an explicit namespace and environment.
    pub fn in_scope_by_tag(
        namespace: impl Into<String>,
        environment: impl Into<String>,
        workflow_id: impl Into<String>,
        version_tag: impl Into<String>,
    ) -> Self {
        Self {
            namespace: namespace.into(),
            workflow_id: workflow_id.into(),
            environment: environment.into(),
            version: None,
            version_tag: Some(version_tag.into()),
        }
    }

    /// Validates the scope components and requires at most one version selector.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.namespace.trim().is_empty() || self.namespace.trim() != self.namespace {
            return Err("workflow reference namespace must be non-empty and trimmed");
        }
        if self.workflow_id.trim().is_empty() || self.workflow_id.trim() != self.workflow_id {
            return Err("workflow reference id must be non-empty and trimmed");
        }
        if self.environment.trim().is_empty() || self.environment.trim() != self.environment {
            return Err("workflow reference environment must be non-empty and trimmed");
        }
        match (&self.version, &self.version_tag) {
            (Some(version), None) if !version.trim().is_empty() && version.trim() == version => {}
            (None, Some(tag)) if !tag.trim().is_empty() && tag.trim() == tag => {}
            (None, None) => {}
            _ => return Err("workflow reference accepts one version or tag selector"),
        }
        Ok(())
    }

    /// Returns whether this reference resolves the latest version.
    pub const fn is_latest(&self) -> bool {
        self.version.is_none() && self.version_tag.is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::WorkflowRef;
    use serde_json::Value;

    #[test]
    fn reference_selects_a_version_tag_or_latest() {
        // Arrange
        let version = WorkflowRef::new("normalize", "1.0.0");
        let tag = WorkflowRef::in_namespace_by_tag("orders", "normalize", "production");
        let latest = WorkflowRef::in_scope_latest("billing", "staging", "normalize");

        // Act
        let version_valid = version.validate();
        let tag_valid = tag.validate();
        let latest_valid = latest.validate();
        let both_selectors = WorkflowRef {
            namespace: "default".into(),
            workflow_id: "normalize".into(),
            environment: "default".into(),
            version: Some("1.0.0".into()),
            version_tag: Some("production".into()),
        }
        .validate();

        // Assert
        assert_eq!(version_valid, Ok(()));
        assert_eq!(tag_valid, Ok(()));
        assert_eq!(tag.version, None);
        assert_eq!(tag.version_tag.as_deref(), Some("production"));
        assert_eq!(latest_valid, Ok(()));
        assert!(latest.is_latest());
        let scoped = WorkflowRef {
            environment: "staging".into(),
            ..version.clone()
        };
        assert_eq!(scoped.validate(), Ok(()));
        assert_eq!(
            WorkflowRef::in_scope_by_tag("orders", "staging", "normalize", "production")
                .environment,
            "staging"
        );
        assert_eq!(
            serde_json::to_value(&scoped).expect("serialize scoped ref")["environment"],
            "staging",
        );
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../../contracts/1.0.0/fixtures/workflow-ref.json"
        ))
        .expect("workflow reference fixture");
        assert_eq!(
            serde_json::to_value(WorkflowRef::in_scope(
                "billing",
                "staging",
                "normalize",
                "2.0.0"
            ))
            .expect("serialize fixture version"),
            fixture["version"]
        );
        assert_eq!(
            serde_json::to_value(WorkflowRef::in_scope_by_tag(
                "billing",
                "staging",
                "normalize",
                "stable"
            ))
            .expect("serialize fixture tag"),
            fixture["tag"]
        );
        assert_eq!(
            serde_json::to_value(latest).expect("serialize latest ref"),
            fixture["latest"]
        );
        assert!(both_selectors.is_err());
    }

    #[test]
    fn reference_rejects_an_invalid_explicit_environment() {
        // Arrange
        let reference = WorkflowRef {
            environment: " staging".into(),
            ..WorkflowRef::new("normalize", "1.0.0")
        };

        // Act
        let validation = reference.validate();

        // Assert
        assert_eq!(
            validation,
            Err("workflow reference environment must be non-empty and trimmed")
        );
    }
}
