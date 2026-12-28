use clap::ValueEnum;
use flektor_host::protocol_impl::flektor_control_v1::Scope;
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
use std::net::IpAddr as NetIpAddr;
use std::ops::Not;
use std::path::{Path, PathBuf};
use uuid::Uuid;

use crate::operation_error::OperationError;

pub const DEFAULT_ENDPOINT: &str = "http://127.0.0.1:50051";
/// The organization of a Host that exists only for one command or one `flektorctl dev`.
pub const DEFAULT_LOCAL_ORGANIZATION: &str = "dev";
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

impl ContextConfig {
    pub fn find(&self, name: &str) -> Option<&StoredContext> {
        self.contexts.iter().find(|context| context.name == name)
    }

    /// Adds a context, or replaces the one with the same name.
    pub fn put(&mut self, context: StoredContext) {
        match self
            .contexts
            .iter_mut()
            .find(|item| item.name == context.name)
        {
            Some(existing) => *existing = context,
            None => self.contexts.push(context),
        }
    }

    /// Removes a context. A removed current context leaves none selected.
    pub fn remove(&mut self, name: &str) {
        self.contexts.retain(|context| context.name != name);
        if self.current_context.as_deref() == Some(name) {
            self.current_context = None;
        }
    }

    pub fn missing_context(&self, name: &str) -> OperationError {
        OperationError::ContextNotFound {
            name: name.to_owned(),
            names: self
                .contexts
                .iter()
                .map(|context| context.name.clone())
                .collect(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum ContextType {
    // Start a temporary in-process Host for each command.
    Local,
    // Connect to a running Host.
    Grpc,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StoredContext {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: ContextType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Set on the context that `flektorctl dev` creates and removes.
    #[serde(default, skip_serializing_if = "Not::not")]
    pub managed: bool,
}

impl fmt::Debug for StoredContext {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StoredContext")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("endpoint_configured", &self.endpoint.is_some())
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("admin_endpoint_configured", &self.admin_endpoint.is_some())
            .field(
                "admin_token",
                &self.admin_token.as_ref().map(|_| "<redacted>"),
            )
            .field("data_dir", &self.data_dir)
            .field("organization", &self.organization)
            .field("project", &self.project)
            .field("environment", &self.environment)
            .field("run_id", &self.run_id)
            .field("managed", &self.managed)
            .finish()
    }
}

impl StoredContext {
    pub const fn new(name: String, kind: ContextType) -> Self {
        Self {
            name,
            kind,
            endpoint: None,
            token: None,
            admin_endpoint: None,
            admin_token: None,
            data_dir: None,
            organization: None,
            project: None,
            environment: None,
            run_id: None,
            managed: false,
        }
    }

    /// The scope that a managed context stores. Such a context always has every field.
    pub fn scope(&self) -> Scope {
        Scope {
            organization: self.organization.clone().unwrap_or_default(),
            project: self.project.clone().unwrap_or_default(),
            environment: self.environment.clone().unwrap_or_default(),
        }
    }

    pub fn summary(&self) -> Value {
        json!({
            "name": self.name,
            "type": self.kind,
            "endpoint": self.endpoint,
            "adminEndpoint": self.admin_endpoint,
            "dataDir": self.data_dir,
            "organization": self.organization,
            "project": self.project,
            "environment": self.environment,
            "runId": self.run_id,
            "tokenSet": self.token.is_some(),
            "adminTokenSet": self.admin_token.is_some(),
            "managed": self.managed,
        })
    }

    fn validate(&self) -> Result<(), OperationError> {
        if self.name.trim().is_empty() {
            return Err(OperationError::Usage("context name must not be empty"));
        }
        match self.kind {
            ContextType::Local
                if self.endpoint.is_some()
                    || self.token.is_some()
                    || self.admin_endpoint.is_some()
                    || self.admin_token.is_some() =>
            {
                Err(OperationError::Usage(
                    "endpoints and tokens apply only to grpc contexts",
                ))
            }
            ContextType::Grpc if self.data_dir.is_some() => Err(OperationError::Usage(
                "--data-dir applies only to local contexts",
            )),
            ContextType::Grpc if self.endpoint.as_deref().is_none_or(str::is_empty) => {
                Err(OperationError::ContextEndpointMissing {
                    name: self.name.clone(),
                })
            }
            ContextType::Local | ContextType::Grpc => Ok(()),
        }
    }
}

#[derive(Clone, Default)]
pub struct ContextOverrides {
    pub config: Option<PathBuf>,
    pub context: Option<String>,
    pub endpoint: Option<String>,
    pub token: Option<String>,
    pub admin_endpoint: Option<String>,
    pub admin_token: Option<String>,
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
            .field("admin_endpoint_configured", &self.admin_endpoint.is_some())
            .field(
                "admin_token",
                &self.admin_token.as_ref().map(|_| "<redacted>"),
            )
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
    pub name: Option<String>,
    pub kind: TargetKind,
    pub endpoint: String,
    pub token: Option<String>,
    pub admin_endpoint: Option<String>,
    pub admin_token: Option<String>,
    pub organization: Option<String>,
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
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("endpoint_configured", &!self.endpoint.is_empty())
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("admin_endpoint_configured", &self.admin_endpoint.is_some())
            .field(
                "admin_token",
                &self.admin_token.as_ref().map(|_| "<redacted>"),
            )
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
    admin_endpoint: Option<String>,
    admin_token: Option<String>,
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
            .field("admin_endpoint_configured", &self.admin_endpoint.is_some())
            .field(
                "admin_token",
                &self.admin_token.as_ref().map(|_| "<redacted>"),
            )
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

    /// The organization, which has a default only for a Host that lives in this command.
    pub fn organization(&self) -> Result<&str, OperationError> {
        match &self.organization {
            Some(organization) => Ok(organization),
            None if self.starts_locally() => Ok(DEFAULT_LOCAL_ORGANIZATION),
            None => Err(OperationError::Usage(
                "organization is required; set it in the selected context or pass --organization",
            )),
        }
    }

    pub fn scope(&self) -> Result<Scope, OperationError> {
        Ok(Scope {
            organization: self.organization()?.to_owned(),
            project: self.project.clone(),
            environment: self.environment.clone(),
        })
    }
}

/// Requires a token before connecting to another machine.
pub fn require_remote_auth(endpoint: &str, token: Option<&str>) -> Result<(), OperationError> {
    let authority = endpoint
        .split_once("://")
        .map_or(endpoint, |(_, remainder)| remainder)
        .split('/')
        .next()
        .unwrap_or_default();
    let host = if let Some(bracketed) = authority.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or_default()
    } else {
        authority.split(':').next().unwrap_or_default()
    };
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<NetIpAddr>()
            .is_ok_and(|address| address.is_loopback());
    if !loopback && token.is_none_or(str::is_empty) {
        return Err(OperationError::TokenMissing);
    }
    Ok(())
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
        let home = self.home.ok_or(OperationError::Usage(
            "the home directory is unavailable; pass --config or set FLEKTOR_CONFIG",
        ))?;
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
    let config: ContextConfig =
        serde_norway::from_str(&contents).map_err(|error| OperationError::Yaml {
            path: path.to_path_buf(),
            position: (&error).into(),
        })?;
    validate(&config)?;
    Ok(config)
}

pub fn resolve(overrides: &ContextOverrides) -> Result<ResolvedContext, OperationError> {
    let environment = EnvironmentSettings {
        context: EnvVar("FLEKTOR_CONTEXT").ok(),
        endpoint: EnvVar("FLEKTOR_ENDPOINT").ok(),
        token: EnvVar("FLEKTOR_TOKEN").ok(),
        admin_endpoint: EnvVar("FLEKTOR_ADMIN_ENDPOINT").ok(),
        admin_token: EnvVar("FLEKTOR_ADMIN_AUTH_TOKEN").ok(),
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
                .find(name)
                .ok_or_else(|| config.missing_context(name))
        })
        .transpose()?;
    let choose = |flag: &Option<String>,
                  variable: &Option<String>,
                  stored: fn(&StoredContext) -> &Option<String>| {
        flag.clone()
            .or_else(|| variable.clone())
            .or_else(|| selected.and_then(|context| stored(context).clone()))
    };

    let endpoint_was_explicit = overrides.endpoint.is_some() || environment.endpoint.is_some();
    let kind = match selected {
        _ if endpoint_was_explicit => TargetKind::Grpc,
        Some(context) if context.kind == ContextType::Local => TargetKind::Local,
        Some(_) => TargetKind::Grpc,
        None => TargetKind::Implicit,
    };
    Ok(ResolvedContext {
        name: selected.map(|context| context.name.clone()),
        kind,
        endpoint: choose(&overrides.endpoint, &environment.endpoint, |context| {
            &context.endpoint
        })
        .unwrap_or_else(|| DEFAULT_ENDPOINT.into()),
        token: choose(&overrides.token, &environment.token, |context| {
            &context.token
        }),
        admin_endpoint: choose(
            &overrides.admin_endpoint,
            &environment.admin_endpoint,
            |context| &context.admin_endpoint,
        ),
        admin_token: choose(
            &overrides.admin_token,
            &environment.admin_token,
            |context| &context.admin_token,
        ),
        organization: choose(
            &overrides.organization,
            &environment.organization,
            |context| &context.organization,
        )
        .filter(|organization| {
            !organization.trim().is_empty() && organization.trim() == organization
        }),
        project: choose(&overrides.project, &environment.project, |context| {
            &context.project
        })
        .unwrap_or_else(|| DEFAULT_PROJECT.into()),
        environment: choose(
            &overrides.environment,
            &environment.environment,
            |context| &context.environment,
        )
        .unwrap_or_else(|| DEFAULT_ENVIRONMENT.into()),
        run_id: choose(&overrides.run_id, &environment.run_id, |context| {
            &context.run_id
        })
        .unwrap_or_else(|| DEFAULT_RUN_ID.into()),
        data_dir: overrides
            .data_dir
            .clone()
            .or_else(|| selected.and_then(|context| context.data_dir.clone())),
        endpoint_was_explicit,
    })
}

pub fn save(path: &Path, config: &ContextConfig) -> Result<(), OperationError> {
    validate(config)?;
    let parent = path.parent().ok_or(OperationError::Usage(
        "the config path has no parent directory",
    ))?;
    fs::create_dir_all(parent).map_err(|source| OperationError::Io {
        path: parent.to_path_buf(),
        source,
    })?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("config.yaml");
    let temporary = parent.join(format!(".{file_name}.{}.tmp", Uuid::new_v4().simple()));
    let contents = serde_norway::to_string(config).map_err(|_| OperationError::Output)?;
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
        context.validate()?;
        if !names.insert(context.name.as_str()) {
            return Err(OperationError::DuplicateContext {
                name: context.name.clone(),
            });
        }
    }
    match &config.current_context {
        Some(current) if !names.contains(current.as_str()) => Err(config.missing_context(current)),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use super::DEFAULT_ENDPOINT;
    use super::OperationError;
    use crate::context::{
        ConfigLocation, ContextConfig, ContextOverrides, ContextType, EnvironmentSettings,
        StoredContext, load, require_remote_auth, resolve_with_environment, save,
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
        let context = StoredContext {
            endpoint: Some("https://engine.example".into()),
            token: Some("super-secret-token".into()),
            ..StoredContext::new("private-engine".into(), ContextType::Grpc)
        };
        let summary = context.summary().to_string();
        assert!(!summary.contains("super-secret-token"));
        assert!(summary.contains("\"tokenSet\":true"));
    }

    #[test]
    fn context_debug_views_redact_tokens() {
        let stored = StoredContext {
            endpoint: Some("https://engine.example".into()),
            token: Some("stored-token-secret".into()),
            ..StoredContext::new("private-engine".into(), ContextType::Grpc)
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
            contexts: vec![StoredContext {
                endpoint: Some("http://context.example:50051".into()),
                token: Some("file-token".into()),
                organization: Some("file-org".into()),
                project: Some("file-project".into()),
                environment: Some("file-env".into()),
                run_id: Some("file-run".into()),
                ..StoredContext::new("engine".into(), ContextType::Grpc)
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
        assert_eq!(resolved.organization.as_deref(), Some("environment-org"));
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
        assert_eq!(resolved.organization.as_deref(), Some("flags-org"));
        assert_eq!(resolved.project, "flags-project");
        fs::remove_dir_all(directory).expect("cleanup");
    }

    #[test]
    fn only_a_host_of_this_command_has_a_default_organization() {
        // Arrange
        let config = EnvTempDir().join(format!(
            "flektor-missing-organization-{}.yaml",
            Uuid::new_v4()
        ));
        let local = ContextOverrides {
            config: Some(config),
            ..ContextOverrides::default()
        };
        let remote = ContextOverrides {
            endpoint: Some("http://127.0.0.1:50051".into()),
            ..local.clone()
        };
        let resolve = |overrides| {
            resolve_with_environment(overrides, &EnvironmentSettings::default()).expect("resolve")
        };

        // Act
        let local = resolve(&local);
        let remote = resolve(&remote);

        // Assert
        assert_eq!(local.organization().expect("default"), "dev");
        assert!(matches!(
            remote.scope(),
            Err(OperationError::Usage(
                "organization is required; set it in the selected context or pass --organization"
            ))
        ));
    }

    #[test]
    fn administration_credentials_never_stand_in_for_execution_credentials() {
        // Arrange
        let directory = EnvTempDir().join(format!("flektor-context-{}", Uuid::new_v4()));
        let path = directory.join("config.yaml");
        let config = ContextConfig {
            current_context: Some("engine".into()),
            contexts: vec![StoredContext {
                endpoint: Some("https://engine.example".into()),
                admin_token: Some("admin-only".into()),
                ..StoredContext::new("engine".into(), ContextType::Grpc)
            }],
        };
        save(&path, &config).expect("save");
        let overrides = ContextOverrides {
            config: Some(path),
            ..ContextOverrides::default()
        };

        // Act
        let resolved =
            resolve_with_environment(&overrides, &EnvironmentSettings::default()).expect("resolve");

        // Assert
        assert_eq!(resolved.token, None);
        assert_eq!(resolved.admin_endpoint, None);
        assert_eq!(resolved.admin_token.as_deref(), Some("admin-only"));
        fs::remove_dir_all(directory).expect("cleanup");
    }

    #[test]
    fn remote_endpoints_require_tokens_outside_loopback() {
        assert!(require_remote_auth("http://127.0.0.1:50051", None).is_ok());
        assert!(require_remote_auth("https://[::1]:50051", None).is_ok());
        assert!(require_remote_auth("https://engine.example:50051", None).is_err());
        assert!(require_remote_auth("https://engine.example:50051", Some("secret")).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn save_is_atomic_and_private() {
        use std::os::unix::fs::PermissionsExt;

        let directory = EnvTempDir().join(format!("flektor-context-{}", Uuid::new_v4()));
        let path = directory.join("config.yaml");
        let config = ContextConfig {
            current_context: Some("engine".into()),
            contexts: vec![StoredContext {
                endpoint: Some(DEFAULT_ENDPOINT.into()),
                token: Some("secret".into()),
                organization: Some("file-org".into()),
                ..StoredContext::new("engine".into(), ContextType::Grpc)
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
            contexts: vec![StoredContext {
                data_dir: Some(directory.join("data").join("local")),
                organization: Some("local-org".into()),
                ..StoredContext::new("engine".into(), ContextType::Local)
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
            Some(context) if context.kind == ContextType::Local => {
                assert_eq!(
                    context.data_dir.as_deref(),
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
