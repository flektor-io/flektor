#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Execution placement supported by an operator implementation.
pub enum ExecutionMode {
    /// Executes inside the Flektor Host process.
    Embedded,
    /// Executes through an isolated operator backend.
    Isolated,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
/// Trust state attached to an operator artifact.
pub enum OperatorTrust {
    #[default]
    /// No verification or trust assertion is attached.
    Untrusted,
    /// Artifact integrity and provenance have been verified.
    Verified,
    /// Artifact is approved by the configured trust policy.
    Trusted,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
/// Format and digest identifying the operator executable artifact.
#[allow(missing_docs)]
pub struct OperatorArtifact {
    #[serde(default)]
    pub format: String,
    pub digest: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
/// Versioned operator contract, compatibility requirements, permissions, and artifact metadata.
#[allow(missing_docs)]
pub struct OperatorManifest {
    pub kind: String,
    pub version: u32,
    pub execution_modes: Vec<ExecutionMode>,
    pub compatible_backends: Vec<String>,
    pub capabilities: Vec<String>,
    pub required_ports: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_assets: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<EffectDeclaration>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub effect_variants: BTreeMap<String, EffectVariant>,
    pub input_schema: Value,
    pub output_schema: Value,
    #[serde(default)]
    pub artifact_digest: Option<String>,
    #[serde(default)]
    pub artifact: Option<OperatorArtifact>,
    #[serde(default)]
    pub trust: OperatorTrust,
    #[serde(default)]
    pub permissions: OperatorPermissions,
}

impl OperatorManifest {
    /// Validates identifiers, execution choices, effects, permissions, and runtime requirements.
    pub fn validate(&self) -> Result<(), OperatorError> {
        let Some((namespace, operation)) = self.kind.split_once(':') else {
            return Err(OperatorError::invalid_manifest(
                "operator kind must be namespaced",
            ));
        };
        if namespace.is_empty()
            || operation.is_empty()
            || self.version == 0
            || !OperatorDescriptor::is_namespaced_kind(&self.kind.to_ascii_uppercase())
            || self.kind != self.kind.to_ascii_uppercase()
        {
            return Err(OperatorError::invalid_manifest(
                "operator kind must use an uppercase vendor namespace and version must be positive",
            ));
        }
        if self.execution_modes.is_empty() || self.compatible_backends.is_empty() {
            return Err(OperatorError::invalid_manifest(
                "operator must declare execution modes and compatible backends",
            ));
        }
        let effect = self.effect.as_ref().ok_or_else(|| {
            OperatorError::invalid_manifest("operator must declare an effect class")
        })?;
        effect
            .validate(
                &self.effect_variants,
                &object_schema(&self.input_schema),
                &self.kind,
            )
            .map_err(|error| OperatorError::invalid_manifest(error.to_string()))?;
        if namespace.eq_ignore_ascii_case("FLEKTOR")
            || namespace.to_ascii_uppercase().starts_with("FLEKTOR.")
        {
            return Err(OperatorError::invalid_manifest(
                "the FLEKTOR namespace is reserved",
            ));
        }
        if let Some(digest) = self.artifact_digest()
            && (!digest.starts_with("sha256:") || digest.len() != 71)
        {
            return Err(OperatorError::invalid_manifest(
                "invalid operator artifact digest",
            ));
        }
        if self
            .compatible_backends
            .iter()
            .any(|backend| backend.trim().is_empty())
            || self
                .capabilities
                .iter()
                .any(|capability| capability.trim().is_empty())
            || self
                .required_ports
                .iter()
                .any(|port| port.trim().is_empty())
            || self
                .permissions
                .secrets
                .iter()
                .any(|permission| permission.trim().is_empty())
            || self
                .permissions
                .network
                .allowlist
                .iter()
                .any(|entry| entry.trim().is_empty())
            || self
                .permissions
                .filesystem
                .read
                .iter()
                .chain(self.permissions.filesystem.write.iter())
                .any(|entry| entry.trim().is_empty())
        {
            return Err(OperatorError::invalid_manifest(
                "manifest collections must not contain empty values",
            ));
        }
        if !matches!(self.permissions.network.mode.as_str(), "deny" | "allowlist")
            || !matches!(
                self.permissions.filesystem.mode.as_str(),
                "deny" | "allowlist"
            )
        {
            return Err(OperatorError::invalid_manifest(
                "permission modes must be deny or allowlist",
            ));
        }
        RuntimePortSet::parse(&self.required_ports)
            .map_err(|error| OperatorError::invalid_manifest(error.to_string()))?;
        RuntimeCapabilitySet::parse(&self.capabilities)
            .map_err(|error| OperatorError::invalid_manifest(error.to_string()))?;
        Ok(())
    }

    /// Returns the artifact digest from the preferred manifest field or embedded artifact.
    pub fn artifact_digest(&self) -> Option<&str> {
        self.artifact_digest.as_deref().or_else(|| {
            self.artifact
                .as_ref()
                .map(|artifact| artifact.digest.as_str())
        })
    }

    /// Converts this manifest into the runtime operator descriptor.
    pub fn descriptor(&self) -> Result<OperatorDescriptor, OperatorError> {
        self.validate()?;
        Ok(OperatorDescriptor {
            kind: self.kind.clone(),
            schema_version: self.version as i32,
            label: self.kind.clone(),
            description: "Custom Flektor operator".into(),
            category: "custom".into(),
            icon: String::new(),
            config_schema: object_schema(&self.input_schema),
            output_schema: object_schema(&self.output_schema),
            graph_rules: JsonMap::new(),
            capabilities: self.capabilities.clone(),
            effect: self.effect.clone(),
            effect_variants: self.effect_variants.clone(),
            required_ports: self.required_ports.clone(),
            required_assets: self.required_assets.clone(),
        })
    }

    #[cfg(feature = "plugins")]
    #[cfg_attr(docsrs, doc(cfg(feature = "plugins")))]
    /// Converts this manifest into a static connector package for the plugin manager.
    pub fn connector_package(&self) -> Result<StaticConnectorPackage, OperatorError> {
        self.validate()?;
        let Some((namespace, _)) = self.kind.split_once(':') else {
            return Err(OperatorError::invalid_manifest(
                "operator kind must be namespaced",
            ));
        };
        let namespace = namespace.to_ascii_lowercase();
        let mut manifest =
            ConnectorPackageManifest::new(&namespace, &namespace, format!("{}.0.0", self.version));
        manifest.capabilities = self.capabilities.iter().cloned().collect();
        manifest.required_services.clone_from(&self.required_ports);
        manifest.permissions = self
            .permissions
            .secrets
            .iter()
            .chain(self.permissions.network.allowlist.iter())
            .chain(self.permissions.filesystem.read.iter())
            .chain(self.permissions.filesystem.write.iter())
            .cloned()
            .collect();
        manifest.execution_modes.clear();
        let mut backends = Vec::new();
        for mode in &self.execution_modes {
            match mode {
                ExecutionMode::Embedded => {
                    manifest
                        .execution_modes
                        .insert(api::ExecutionMode::InProcess);
                    backends.extend(self.compatible_backends.iter().map(|backend| {
                        BackendDescriptor::External {
                            backend_id: format!("embedded:{backend}"),
                        }
                    }));
                }
                ExecutionMode::Isolated => {
                    manifest.execution_modes.insert(api::ExecutionMode::Grpc);
                    if let Some(artifact) = self.artifact_digest() {
                        backends.push(BackendDescriptor::Grpc {
                            artifact: artifact.to_owned(),
                        });
                    } else {
                        backends.extend(self.compatible_backends.iter().map(|backend| {
                            BackendDescriptor::External {
                                backend_id: format!("isolated:{backend}"),
                            }
                        }));
                    }
                }
            }
        }
        backends.dedup();
        let descriptor = self.descriptor()?;
        let definition = ConnectorOperatorDefinition::new(
            api::OperatorDescriptor {
                kind: descriptor.kind,
                schema_version: descriptor.schema_version,
                label: descriptor.label,
                description: descriptor.description,
                category: descriptor.category,
                icon: descriptor.icon,
                config_schema: descriptor.config_schema,
                output_schema: descriptor.output_schema,
                graph_rules: descriptor.graph_rules,
                capabilities: descriptor.capabilities,
                effect: descriptor.effect,
                effect_variants: descriptor.effect_variants,
                required_ports: descriptor.required_ports,
                required_assets: descriptor.required_assets,
                ..Default::default()
            },
            Arc::new(|_| Ok(())),
            None,
            backends,
        );
        let package = StaticConnectorPackage::new(manifest, vec![definition]);
        package
            .validate()
            .map_err(|error| OperatorError::invalid_manifest(error.to_string()))?;
        Ok(package)
    }
}

fn object_schema(value: &Value) -> JsonMap {
    value.as_object().cloned().unwrap_or_default()
}
