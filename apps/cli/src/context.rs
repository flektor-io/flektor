use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::env::var as EnvVar;
use std::env::var_os as EnvVarOs;
use std::ffi::OsString;
use std::fmt::{self, Formatter};
use std::fs::{self, OpenOptions};
use std::io::ErrorKind as IoErrorKind;
use std::io::Write;
use std::path::{Path, PathBuf};
use uuid::Uuid;

use crate::operations::OperationError;

pub const DEFAULT_ENDPOINT: &str = "http://127.0.0.1:50051";
pub const DEFAULT_PROJECT: &str = "default";
pub const DEFAULT_ENVIRONMENT: &str = "default";
pub const DEFAULT_RUN_ID: &str = "run-0";

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ContextConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_context: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contexts: Vec<StoredContext>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum StoredContext {
    Local {
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        data_dir: Option<PathBuf>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        organization: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        environment: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<String>,
    },
    Grpc {
        name: String,
        endpoint: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        organization: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        environment: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<String>,
    },
}

impl fmt::Debug for StoredContext {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local {
                name,
                data_dir,
                organization,
                project,
                environment,
                run_id,
            } => formatter
                .debug_struct("Local")
                .field("name", name)
                .field("data_dir", data_dir)
                .field("organization", organization)
                .field("project", project)
                .field("environment", environment)
                .field("run_id", run_id)
                .finish(),
            Self::Grpc {
                name,
                endpoint: _,
                token,
                organization,
                project,
                environment,
                run_id,
            } => formatter
                .debug_struct("Grpc")
                .field("name", name)
                .field("endpoint_configured", &true)
                .field("token", &token.as_ref().map(|_| "<redacted>"))
                .field("organization", organization)
                .field("project", project)
                .field("environment", environment)
                .field("run_id", run_id)
                .finish(),
        }
    }
}

impl StoredContext {
    pub fn name(&self) -> &str {
        match self {
            Self::Local { name, .. } | Self::Grpc { name, .. } => name,
        }
    }

    pub fn summary(&self) -> Value {
        match self {
            Self::Local {
                name,
                data_dir,
                organization,
                project,
                environment,
                run_id,
            } => json!({
                "name": name,
                "type": "local",
                "dataDir": data_dir,
                "organization": organization,
                "project": project,
                "environment": environment,
                "runId": run_id,
                "tokenSet": false,
            }),
            Self::Grpc {
                name,
                endpoint,
                token,
                organization,
                project,
                environment,
                run_id,
            } => json!({
                "name": name,
                "type": "grpc",
                "endpoint": endpoint,
                "organization": organization,
                "project": project,
                "environment": environment,
                "runId": run_id,
                "tokenSet": token.is_some(),
            }),
        }
    }
}

#[derive(Clone, Default)]
pub struct ContextOverrides {
    pub config: Option<PathBuf>,
    pub context: Option<String>,
    pub endpoint: Option<String>,
    pub token: Option<String>,
    pub organization: Option<String>,
    pub project: Option<String>,
    pub environment: Option<String>,
    pub run_id: Option<String>,
    pub data_dir: Option<PathBuf>,
}

impl fmt::Debug for ContextOverrides {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ContextOverrides")
            .field("config", &self.config)
            .field("context", &self.context)
            .field("endpoint_configured", &self.endpoint.is_some())
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("organization", &self.organization)
            .field("project", &self.project)
            .field("environment", &self.environment)
            .field("run_id", &self.run_id)
            .field("data_dir", &self.data_dir)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TargetKind {
    Local,
    Grpc,
    Implicit,
}

#[derive(Clone)]
pub struct ResolvedContext {
    pub kind: TargetKind,
    pub endpoint: String,
    pub token: Option<String>,
    pub organization: String,
    pub project: String,
    pub environment: String,
    pub run_id: String,
    pub data_dir: Option<PathBuf>,
    pub endpoint_was_explicit: bool,
}

impl fmt::Debug for ResolvedContext {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResolvedContext")
            .field("kind", &self.kind)
            .field("endpoint_configured", &!self.endpoint.is_empty())
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("organization", &self.organization)
            .field("project", &self.project)
            .field("environment", &self.environment)
            .field("run_id", &self.run_id)
            .field("data_dir", &self.data_dir)
            .field("endpoint_was_explicit", &self.endpoint_was_explicit)
            .finish()
    }
}

#[derive(Clone, Default)]
struct EnvironmentSettings {
    context: Option<String>,
    endpoint: Option<String>,
    token: Option<String>,
    organization: Option<String>,
    project: Option<String>,
    environment: Option<String>,
    run_id: Option<String>,
}

impl fmt::Debug for EnvironmentSettings {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EnvironmentSettings")
            .field("context", &self.context)
            .field("endpoint_configured", &self.endpoint.is_some())
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("organization", &self.organization)
            .field("project", &self.project)
            .field("environment", &self.environment)
            .field("run_id", &self.run_id)
            .finish()
    }
}

impl ResolvedContext {
    pub fn starts_locally(&self) -> bool {
        self.kind == TargetKind::Local
            || (self.kind == TargetKind::Implicit && !self.endpoint_was_explicit)
    }
}

/// Where the CLI keeps its context file: an explicit path, `FLEKTOR_CONFIG`, or
/// `.flektor/config.yaml` under the user's home directory (`HOME`, or `USERPROFILE` on Windows).
pub struct ConfigLocation {
    explicit: Option<PathBuf>,
    from_environment: Option<OsString>,
    home: Option<OsString>,
}

impl ConfigLocation {
    #[must_use]
    pub fn from_process(override_path: Option<&Path>) -> Self {
        Self {
            explicit: override_path.map(Path::to_path_buf),
            from_environment: EnvVarOs("FLEKTOR_CONFIG"),
            home: EnvVarOs("HOME").or_else(|| EnvVarOs("USERPROFILE")),
        }
    }

    pub fn resolve(self) -> Result<PathBuf, OperationError> {
        if let Some(path) = self.explicit {
            return Ok(path);
        }
        if let Some(path) = self.from_environment {
            return Ok(path.into());
        }
        let home = self.home.ok_or_else(|| {
            OperationError::Message(
                "the home directory is unavailable; pass --config or set FLEKTOR_CONFIG".into(),
            )
        })?;
        Ok(PathBuf::from(home).join(".flektor").join("config.yaml"))
    }
}

pub fn config_path(override_path: Option<&Path>) -> Result<PathBuf, OperationError> {
    ConfigLocation::from_process(override_path).resolve()
}

pub fn load(path: &Path) -> Result<ContextConfig, OperationError> {
    let contents = match fs::read_to_string(path) {
        Ok(contents) => contents,
        Err(error) if error.kind() == IoErrorKind::NotFound => {
            return Ok(ContextConfig::default());
        }
        Err(source) => {
            return Err(OperationError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    let config: ContextConfig = serde_norway::from_str(&contents).map_err(|_error| {
        OperationError::Message(format!(
            "invalid context configuration in {}: {error}",
            "<redacted>",
            error = "<redacted>"
        ))
    })?;
    validate(&config)?;
    Ok(config)
}

pub fn resolve(overrides: &ContextOverrides) -> Result<ResolvedContext, OperationError> {
    let environment = EnvironmentSettings {
        context: EnvVar("FLEKTOR_CONTEXT").ok(),
        endpoint: EnvVar("FLEKTOR_ENDPOINT").ok(),
        token: EnvVar("FLEKTOR_TOKEN").ok(),
        organization: EnvVar("FLEKTOR_ORGANIZATION").ok(),
        project: EnvVar("FLEKTOR_PROJECT").ok(),
        environment: EnvVar("FLEKTOR_ENVIRONMENT").ok(),
        run_id: EnvVar("FLEKTOR_RUN_ID").ok(),
    };
    resolve_with_environment(overrides, &environment)
}

fn resolve_with_environment(
    overrides: &ContextOverrides,
    environment: &EnvironmentSettings,
) -> Result<ResolvedContext, OperationError> {
    let path = config_path(overrides.config.as_deref())?;
    let config = load(&path)?;
    let selected_name = overrides
        .context
        .clone()
        .or_else(|| environment.context.clone())
        .or_else(|| config.current_context.clone());
    let selected = selected_name
        .as_deref()
        .map(|name| {
            config
                .contexts
                .iter()
                .find(|context| context.name() == name)
                .ok_or_else(|| OperationError::Message(format!("context `{name}` was not found")))
        })
        .transpose()?;

    let explicit_endpoint = overrides
        .endpoint
        .clone()
        .or_else(|| environment.endpoint.clone());
    let endpoint_was_explicit = explicit_endpoint.is_some();
    let selected_endpoint = match selected {
        Some(StoredContext::Grpc { endpoint, .. }) => Some(endpoint.clone()),
        _ => None,
    };
    let endpoint = explicit_endpoint
        .or(selected_endpoint)
        .unwrap_or_else(|| DEFAULT_ENDPOINT.into());
    let kind = if endpoint_was_explicit {
        TargetKind::Grpc
    } else {
        match selected {
            Some(StoredContext::Local { .. }) => TargetKind::Local,
            Some(StoredContext::Grpc { .. }) => TargetKind::Grpc,
            None => TargetKind::Implicit,
        }
    };

    let selected_token = match selected {
        Some(StoredContext::Grpc { token, .. }) => token.clone(),
        _ => None,
    };
    let selected_organization = selected.and_then(context_organization);
    let selected_project = selected.and_then(context_project);
    let selected_environment = selected.and_then(context_environment);
    let selected_run_id = selected.and_then(context_run_id);
    let selected_data_dir = match selected {
        Some(StoredContext::Local { data_dir, .. }) => data_dir.clone(),
        _ => None,
    };

    let organization = overrides
        .organization
        .clone()
        .or_else(|| environment.organization.clone())
        .or(selected_organization)
        .filter(|organization| {
            !organization.trim().is_empty() && organization.trim() == organization
        })
        .ok_or(OperationError::Usage(
            "organization is required; set it in the selected context or pass --organization",
        ))?;

    Ok(ResolvedContext {
        kind,
        endpoint,
        token: overrides
            .token
            .clone()
            .or_else(|| environment.token.clone())
            .or(selected_token),
        organization,
        project: overrides
            .project
            .clone()
            .or_else(|| environment.project.clone())
            .or(selected_project)
            .unwrap_or_else(|| DEFAULT_PROJECT.into()),
        environment: overrides
            .environment
            .clone()
            .or_else(|| environment.environment.clone())
            .or(selected_environment)
            .unwrap_or_else(|| DEFAULT_ENVIRONMENT.into()),
        run_id: overrides
            .run_id
            .clone()
            .or_else(|| environment.run_id.clone())
            .or(selected_run_id)
            .unwrap_or_else(|| DEFAULT_RUN_ID.into()),
        data_dir: overrides.data_dir.clone().or(selected_data_dir),
        endpoint_was_explicit,
    })
}

pub fn save(path: &Path, config: &ContextConfig) -> Result<(), OperationError> {
    validate(config)?;
    let parent = path.parent().ok_or_else(|| {
        OperationError::Message(format!("config path {} has no parent", "<redacted>"))
    })?;
    fs::create_dir_all(parent).map_err(|source| OperationError::Io {
        path: parent.to_path_buf(),
        source,
    })?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("config.yaml");
    let temporary = parent.join(format!(".{file_name}.{}.tmp", Uuid::new_v4().simple()));
    let contents = serde_norway::to_string(config).map_err(|_error| {
        OperationError::Message(format!(
            "could not serialize contexts: {error}",
            error = "<redacted>"
        ))
    })?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let write_result = (|| {
        let mut file = options
            .open(&temporary)
            .map_err(|source| OperationError::Io {
                path: temporary.clone(),
                source,
            })?;
        file.write_all(contents.as_bytes())
            .and_then(|()| file.sync_all())
            .map_err(|source| OperationError::Io {
                path: temporary.clone(),
                source,
            })?;
        fs::rename(&temporary, path).map_err(|source| OperationError::Io {
            path: path.to_path_buf(),
            source,
        })
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    write_result
}

fn validate(config: &ContextConfig) -> Result<(), OperationError> {
    let mut names = CollectionsBTreeSet::new();
    for context in &config.contexts {
        if context.name().is_empty() {
            return Err(OperationError::Message(
                "context name must not be empty".into(),
            ));
        }
        if !names.insert(context.name()) {
            return Err(OperationError::Message(format!(
                "context `{}` is defined more than once",
                context.name()
            )));
        }
        if let StoredContext::Grpc { endpoint, .. } = context
            && endpoint.is_empty()
        {
            return Err(OperationError::Message(format!(
                "grpc context `{}` requires an endpoint",
                context.name()
            )));
        }
    }
    if let Some(current) = &config.current_context
        && !names.contains(current.as_str())
    {
        return Err(OperationError::Message(format!(
            "current context `{current}` is not defined",
            current = "<redacted>"
        )));
    }
    Ok(())
}

fn context_organization(context: &StoredContext) -> Option<String> {
    match context {
        StoredContext::Local { organization, .. } | StoredContext::Grpc { organization, .. } => {
            organization.clone()
        }
    }
}

fn context_project(context: &StoredContext) -> Option<String> {
    match context {
        StoredContext::Local { project, .. } | StoredContext::Grpc { project, .. } => {
            project.clone()
        }
    }
}

fn context_environment(context: &StoredContext) -> Option<String> {
    match context {
        StoredContext::Local { environment, .. } | StoredContext::Grpc { environment, .. } => {
            environment.clone()
        }
    }
}

fn context_run_id(context: &StoredContext) -> Option<String> {
    match context {
        StoredContext::Local { run_id, .. } | StoredContext::Grpc { run_id, .. } => run_id.clone(),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use super::DEFAULT_ENDPOINT;
    use super::OperationError;
    use crate::context::{
        ConfigLocation, ContextConfig, ContextOverrides, EnvironmentSettings, StoredContext, load,
        resolve_with_environment, save,
    };
    use std::env::temp_dir as EnvTempDir;

    use std::ffi::OsString;
    use std::fs;
    use std::path::{Path, PathBuf};

    use uuid::Uuid;

    #[test]
    fn unknown_fields_and_gateway_contexts_are_rejected() {
        assert!(
            serde_norway::from_str::<ContextConfig>(
                "contexts:\n  - name: broken\n    type: local\n    typo: value\n"
            )
            .is_err()
        );
        assert!(
            serde_norway::from_str::<ContextConfig>(
                "contexts:\n  - name: broken\n    type: gateway\n    endpoint: http://localhost\n"
            )
            .is_err()
        );
    }

    #[test]
    fn context_summaries_never_expose_tokens() {
        let context = StoredContext::Grpc {
            name: "private-engine".into(),
            endpoint: "https://engine.example".into(),
            token: Some("super-secret-token".into()),
            organization: None,
            project: None,
            environment: None,
            run_id: None,
        };
        let summary = context.summary().to_string();
        assert!(!summary.contains("super-secret-token"));
        assert!(summary.contains("\"tokenSet\":true"));
    }

    #[test]
    fn context_debug_views_redact_tokens() {
        let stored = StoredContext::Grpc {
            name: "private-engine".into(),
            endpoint: "https://engine.example".into(),
            token: Some("stored-token-secret".into()),
            organization: None,
            project: None,
            environment: None,
            run_id: None,
        };
        let overrides = ContextOverrides {
            token: Some("override-token-secret".into()),
            ..ContextOverrides::default()
        };

        let stored_debug = format!("{stored:?}");
        let overrides_debug = format!("{overrides:?}");

        assert!(stored_debug.contains("<redacted>"));
        assert!(!stored_debug.contains("stored-token-secret"));
        assert!(overrides_debug.contains("<redacted>"));
        assert!(!overrides_debug.contains("override-token-secret"));
    }

    #[test]
    fn context_precedence_is_flags_then_environment_then_file_then_defaults() {
        let directory = EnvTempDir().join(format!("flektor-context-{}", Uuid::new_v4()));
        fs::create_dir_all(&directory).expect("directory");
        let path = directory.join("config.yaml");
        let config = ContextConfig {
            current_context: Some("engine".into()),
            contexts: vec![StoredContext::Grpc {
                name: "engine".into(),
                endpoint: "http://context.example:50051".into(),
                token: Some("file-token".into()),
                organization: Some("file-org".into()),
                project: Some("file-project".into()),
                environment: Some("file-env".into()),
                run_id: Some("file-run".into()),
            }],
        };
        save(&path, &config).expect("write config");
        let overrides = ContextOverrides {
            config: Some(path),
            ..ContextOverrides::default()
        };
        let environment = EnvironmentSettings {
            endpoint: Some("http://environment.example:50051".into()),
            organization: Some("environment-org".into()),
            project: Some("environment-project".into()),
            ..EnvironmentSettings::default()
        };
        let resolved = resolve_with_environment(&overrides, &environment).expect("resolve");
        assert_eq!(resolved.endpoint, "http://environment.example:50051");
        assert_eq!(resolved.organization, "environment-org");
        assert_eq!(resolved.project, "environment-project");
        assert_eq!(resolved.environment, "file-env");
        assert_eq!(resolved.run_id, "file-run");
        assert_eq!(resolved.token.as_deref(), Some("file-token"));

        let with_flags = ContextOverrides {
            endpoint: Some("http://flags.example:50051".into()),
            organization: Some("flags-org".into()),
            project: Some("flags-project".into()),
            ..overrides
        };
        let resolved = resolve_with_environment(&with_flags, &environment).expect("resolve flags");
        assert_eq!(resolved.endpoint, "http://flags.example:50051");
        assert_eq!(resolved.organization, "flags-org");
        assert_eq!(resolved.project, "flags-project");
        fs::remove_dir_all(directory).expect("cleanup");
    }

    #[test]
    fn organization_is_required_when_context_and_overrides_omit_it() {
        let overrides = ContextOverrides {
            config: Some(EnvTempDir().join(format!(
                "flektor-missing-organization-{}.yaml",
                Uuid::new_v4()
            ))),
            ..ContextOverrides::default()
        };

        let error = resolve_with_environment(&overrides, &EnvironmentSettings::default())
            .expect_err("organization must not receive a default");

        assert!(matches!(
            error,
            OperationError::Usage(
                "organization is required; set it in the selected context or pass --organization"
            )
        ));
    }

    #[cfg(unix)]
    #[test]
    fn save_is_atomic_and_private() {
        use std::os::unix::fs::PermissionsExt;

        let directory = EnvTempDir().join(format!("flektor-context-{}", Uuid::new_v4()));
        let path = directory.join("config.yaml");
        let config = ContextConfig {
            current_context: Some("engine".into()),
            contexts: vec![StoredContext::Grpc {
                name: "engine".into(),
                endpoint: DEFAULT_ENDPOINT.into(),
                token: Some("secret".into()),
                organization: Some("file-org".into()),
                project: None,
                environment: None,
                run_id: None,
            }],
        };

        save(&path, &config).expect("save");
        let mode = fs::metadata(&path).expect("metadata").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        assert_eq!(
            load(&path).expect("load").current_context.as_deref(),
            Some("engine")
        );
        fs::remove_dir_all(directory).expect("cleanup");
    }

    #[test]
    fn cli_prints_paths_with_native_separators_and_reads_context_files() {
        // Arrange
        let directory = EnvTempDir().join(format!("flektor-context-{}", Uuid::new_v4()));
        let home: OsString = directory.clone().into_os_string();
        let location = ConfigLocation {
            explicit: None,
            from_environment: None,
            home: Some(home),
        };
        let config = ContextConfig {
            current_context: Some("engine".into()),
            contexts: vec![StoredContext::Local {
                name: "engine".into(),
                data_dir: Some(directory.join("data").join("local")),
                organization: Some("local-org".into()),
                project: None,
                environment: None,
                run_id: None,
            }],
        };

        // Act
        let path = location
            .resolve()
            .expect("config path under the home directory");
        save(&path, &config).expect("save into a nested directory");
        let loaded = load(&path).expect("load");

        // Assert
        let expected: PathBuf = [
            directory.as_path(),
            Path::new(".flektor"),
            Path::new("config.yaml"),
        ]
        .iter()
        .collect();
        assert_eq!(path, expected);
        assert_eq!(
            path.components().count(),
            directory.components().count() + 2
        );
        match loaded.contexts.first() {
            Some(StoredContext::Local { data_dir, .. }) => {
                assert_eq!(
                    data_dir.as_deref(),
                    Some(directory.join("data").join("local").as_path())
                );
            }
            other => panic!("unexpected context: {other:?}"),
        }
        fs::remove_dir_all(directory).expect("cleanup");
    }

    #[test]
    fn config_location_prefers_the_explicit_path_then_the_environment_then_the_home_directory() {
        // Arrange
        let explicit = PathBuf::from("explicit.yaml");
        let from_environment = || Some(OsString::from("environment.yaml"));
        let home = || Some(OsString::from("home"));

        // Act
        let first = ConfigLocation {
            explicit: Some(explicit.clone()),
            from_environment: from_environment(),
            home: home(),
        }
        .resolve();
        let second = ConfigLocation {
            explicit: None,
            from_environment: from_environment(),
            home: home(),
        }
        .resolve();
        let third = ConfigLocation {
            explicit: None,
            from_environment: None,
            home: home(),
        }
        .resolve();
        let missing = ConfigLocation {
            explicit: None,
            from_environment: None,
            home: None,
        }
        .resolve();

        // Assert
        assert_eq!(first.expect("explicit"), explicit);
        assert_eq!(
            second.expect("environment"),
            PathBuf::from("environment.yaml")
        );
        assert_eq!(
            third.expect("home"),
            PathBuf::from("home").join(".flektor").join("config.yaml")
        );
        assert!(missing.is_err());
    }
}
