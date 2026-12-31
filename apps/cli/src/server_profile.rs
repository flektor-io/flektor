//! The `flektor-server` profile for clients on other computers: explicit storage, verified caller
//! identities, and a separate administration listener.

use std::collections::BTreeSet;
use std::fs::{read as FsRead, read_to_string as FsReadToString};
use std::future::Future;
use std::io::{Write, stderr as IoStderr};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use flektor_contracts::domain::context::{Principal, PrincipalKind, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::runtime::AdminSelector;
use flektor_contracts::ports::{
    AcceptedTokens, AdminAuditEvent, AdminAuditPolicy, AdminAuditPort, AdminAuthorizerPort,
    AdminRole, AuthorizationPermission, IdentityError, RequestIdentityVerifier, ScopeGrant,
    VerifiedIdentity,
};
use flektor_host::embedded_host::{
    EmbeddedControlHost, EmbeddedControlOptions, ScopedControlCredential,
};
use flektor_host::protocol_impl::{CONTROL_PROTOCOL, HOST_ADMIN_AUDIENCE, SystemEgressResolver};
use flektor_identity_oidc::{OidcIdentityVerifier, OidcOptions};
use flektor_plugin_sdk::{CapabilityInvoker, HTTP_GRAPHQL_CAPABILITY, HTTP_REQUEST_CAPABILITY};
use flektor_provider_http::{HttpProvider, package as http_package};
use flektor_sdk::host::native::{
    HostAdminServerOptions, HostServer, HostServerError, SecretRefreshResource, StartedHostServer,
};
use flektor_sdk::host::{
    CapabilityBinding, HostAdapterSections, HostConfigNormalizer, HostDurabilityOptions,
};
use flektor_sdk::runtime::RuntimeBuilder;
use flektor_sdk::{HostOptions, PolicyEgressAuthorizer};
use serde::Deserialize;
use serde_json::{Value, json};
use thiserror::Error;
use url::Url;

use crate::local::LocalHostProcess;

const SCHEMA_VERSION: u32 = 1;
const ADMIN_ISSUER: &str = "flektor-server";
const ADMIN_IDENTITY_LIFETIME: Duration = Duration::minutes(5);

/// Why a server profile was refused. No message contains a value from the configuration.
#[derive(Debug, Error)]
pub enum ServerProfileError {
    #[error("could not read the {0}")]
    Unreadable(&'static str),
    #[error("the configuration file is invalid at line {line}, column {column}")]
    Syntax { line: usize, column: usize },
    #[error("{0}")]
    Invalid(&'static str),
    #[error(
        "durable storage is unavailable: check the connection and run `flektorctl storage status postgres`"
    )]
    Storage,
    #[error("the identity provider keys are unavailable")]
    IdentityKeys,
    #[error("the HTTP client could not start: check that the system has CA certificates")]
    HttpClient,
    #[error("the runtime could not start")]
    Runtime,
    #[error(transparent)]
    Server(#[from] HostServerError),
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListenerProfile {
    grpc_bind: SocketAddr,
    http_bind: SocketAddr,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IdentityProfile {
    issuer: String,
    jwks_url: String,
    ca_file: Option<PathBuf>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CallerProfile {
    subject: String,
    grants: Vec<ScopeGrant>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AdminProfile {
    bind: SocketAddr,
    token_file: PathBuf,
}

/// The configuration file of a server that verifies its callers.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServerProfile {
    schema_version: u32,
    listener: ListenerProfile,
    durability: HostDurabilityOptions,
    #[serde(flatten)]
    sections: HostAdapterSections,
    identity: IdentityProfile,
    callers: Vec<CallerProfile>,
    admin: Option<AdminProfile>,
    #[serde(default)]
    egress_origins: Vec<String>,
    #[serde(default)]
    workflow_api: bool,
}

impl ServerProfile {
    /// Reads and checks a configuration file. It opens no listener and no connection.
    pub fn from_file(path: &Path) -> Result<Self, ServerProfileError> {
        let text = FsReadToString(path)
            .map_err(|_| ServerProfileError::Unreadable("configuration file"))?;
        Self::from_json(&text)
    }

    fn from_json(text: &str) -> Result<Self, ServerProfileError> {
        let profile: Self =
            serde_json::from_str(text).map_err(|error| ServerProfileError::Syntax {
                line: error.line(),
                column: error.column(),
            })?;
        profile.validate()?;
        Ok(profile)
    }

    fn validate(&self) -> Result<(), ServerProfileError> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(ServerProfileError::Invalid("schemaVersion must be 1"));
        }
        if self.callers.is_empty() {
            return Err(ServerProfileError::Invalid(
                "callers must grant access to at least one subject",
            ));
        }
        let subjects: BTreeSet<_> = self.callers.iter().map(|caller| &caller.subject).collect();
        if subjects.len() != self.callers.len() {
            return Err(ServerProfileError::Invalid(
                "each caller subject must be unique",
            ));
        }
        if self
            .admin
            .as_ref()
            .is_some_and(|admin| !admin.bind.ip().is_loopback())
        {
            return Err(ServerProfileError::Invalid(
                "admin.bind must be a loopback address",
            ));
        }
        Ok(())
    }

    /// Checks storage and identity keys, and only then opens the listeners.
    pub async fn start(self) -> Result<StartedHostServer, ServerProfileError> {
        let verifier = self.identity.verifier()?;
        verifier
            .warm_up()
            .await
            .map_err(|_| ServerProfileError::IdentityKeys)?;
        let admin = self.admin.as_ref().map(AdminProfile::server).transpose()?;
        let credentials = self.credentials()?;
        let mut options = json!({
            "listener": {
                "grpcBind": self.listener.grpc_bind,
                "httpBind": self.listener.http_bind,
                // Every profile verifies its callers, so the address is the operator's choice.
                "allowNonLoopback": true,
                "probeEndpoints": true,
            },
            "durability": self.durability,
            "egressOrigins": self.egress_origins,
        });
        if let (Value::Object(options), Ok(Value::Object(sections))) =
            (&mut options, serde_json::to_value(&self.sections))
        {
            options.extend(sections);
        }
        let options: HostOptions = serde_json::from_value(options)
            .map_err(|_| ServerProfileError::Invalid("the Host options are invalid"))?;
        let normalized = HostConfigNormalizer::normalize_options(&options).map_err(|_| {
            ServerProfileError::Invalid("durability or egressOrigins has an invalid value")
        })?;
        let secrets = normalized
            .configured_secret_resolver()
            .await
            .map_err(|_| ServerProfileError::Storage)?;
        let adapters = normalized
            .configured_host_adapters(secrets.as_ref())
            .await
            .map_err(|_| ServerProfileError::Storage)?;
        // Workflow authors choose HTTP requests, so this provider can read no secret of the server.
        let http: Arc<dyn CapabilityInvoker> = Arc::new(
            HttpProvider::new([HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY])
                .map_err(|_| ServerProfileError::HttpClient)?,
        );
        // The callers of the server are the ones that can read the audit.
        let business_audit = adapters
            .as_ref()
            .and_then(|adapters| adapters.configured_business_audit())
            .cloned();
        if let Some(audit) = &business_audit {
            for caller in &self.callers {
                audit
                    .authorization()
                    .grant(&self.identity.issuer, &caller.subject, &caller.grants);
            }
        }
        let mut builder = RuntimeBuilder::new()
            .with_config(normalized.runtime)
            .with_tenant_quota_defaults(normalized.tenant_quota_defaults)
            .with_host_options_engine_config(
                normalized.engine_runtime,
                &normalized.host_options_paths,
                &normalized.default_derived_config_paths,
                normalized.worker_concurrency_host_option,
                normalized.worker_concurrency_environment,
            )
            .with_workflow_registry_limits(normalized.workflow_registry_limits)
            .install_connector(http_package())
            .extension("http")
            .egress_authorizer(Arc::new(PolicyEgressAuthorizer::new(
                normalized.egress,
                SystemEgressResolver,
            )));
        for capability in [HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY] {
            builder = builder.provide_capability(
                CapabilityBinding::new(capability, Arc::clone(&http))
                    .map_err(|_| ServerProfileError::Runtime)?,
            );
        }
        if let Some(refresh) = SecretRefreshResource::for_resolver(&secrets) {
            builder = builder.with_resource(Arc::new(refresh));
        }
        if let Some(adapters) = adapters {
            builder = builder.with_in_process_adapters(adapters);
        }
        let mut runtime = builder
            .build()
            .await
            .map_err(|_| ServerProfileError::Runtime)?;
        runtime.serve().map_err(|_| ServerProfileError::Runtime)?;
        // No client or worker knows this token, so nothing can use it to reach the engine service.
        let internal_token = LocalHostProcess::generate_session_token();
        let control = EmbeddedControlHost::from_runtime_with_profile(
            internal_token.clone(),
            runtime,
            None,
            EmbeddedControlOptions {
                server: normalized.server,
                sessions: normalized.sessions,
                ..EmbeddedControlOptions::default()
            },
            None,
        )
        .map_err(|_| ServerProfileError::Runtime)?;
        control
            .configure_control_identity_verifier(Arc::new(verifier))
            .map_err(|_| ServerProfileError::Runtime)?;
        let mut server = HostServer::from_embedded_control(control, internal_token)?
            .with_scope_credentials(credentials)?
            .with_options(normalized.listener)
            .with_transport_limits(normalized.transport_limits)
            .with_caller_identities();
        if let Some(audit) = business_audit {
            server = server.with_business_audit(audit);
        }
        if self.workflow_api {
            server = server.with_workflow_api();
        }
        if let Some(admin) = admin {
            server = server.with_admin_server(admin);
        }
        Ok(server.start().await?)
    }

    /// Starts the server, reports its endpoints, and serves until `stop` completes.
    pub async fn serve(
        self,
        stop: impl Future<Output = ()>,
        report: impl FnOnce(&StartedHostServer),
    ) -> Result<(), ServerProfileError> {
        let started = self.start().await?;
        report(&started);
        Ok(started.serve_until(stop).await?)
    }

    fn credentials(&self) -> Result<Vec<ScopedControlCredential>, ServerProfileError> {
        self.callers
            .iter()
            .map(|caller| {
                ScopedControlCredential::verified_identity(
                    self.identity.issuer.clone(),
                    caller.subject.clone(),
                    caller.grants.clone(),
                )
                .map_err(|_| {
                    ServerProfileError::Invalid("a caller has an invalid subject or grant")
                })
            })
            .collect()
    }
}

impl IdentityProfile {
    fn verifier(&self) -> Result<OidcIdentityVerifier, ServerProfileError> {
        let invalid = || ServerProfileError::Invalid("identity has an invalid value");
        let jwks_url = Url::parse(&self.jwks_url).map_err(|_| invalid())?;
        let mut options = OidcOptions::new(jwks_url, [self.issuer.clone()], CONTROL_PROTOCOL)
            .map_err(|_| invalid())?;
        if let Some(path) = &self.ca_file {
            let pem =
                FsRead(path).map_err(|_| ServerProfileError::Unreadable("identity CA file"))?;
            options = options.with_root_certificates_pem(pem);
        }
        OidcIdentityVerifier::new(options).map_err(|_| invalid())
    }
}

impl AdminProfile {
    fn server(&self) -> Result<HostAdminServerOptions, ServerProfileError> {
        let token = FsReadToString(&self.token_file)
            .map_err(|_| ServerProfileError::Unreadable("admin token file"))?
            .trim_end()
            .to_owned();
        if token.len() < LocalHostProcess::MIN_TOKEN_BYTES {
            return Err(ServerProfileError::Invalid(
                "the admin token must contain at least 64 bytes",
            ));
        }
        let accepted_tokens = AcceptedTokens::new(token.clone())
            .map(Arc::new)
            .map_err(|_| ServerProfileError::Invalid("the admin token is invalid"))?;
        Ok(HostAdminServerOptions::new(
            self.bind,
            token,
            Arc::new(AdminTokenVerifier { accepted_tokens }),
            Arc::new(AdminOperator),
        )
        .with_audit(Arc::new(StderrAdminAudit)))
    }
}

struct AdminTokenVerifier {
    accepted_tokens: Arc<AcceptedTokens>,
}

#[async_trait]
impl RequestIdentityVerifier for AdminTokenVerifier {
    async fn verify(
        &self,
        token: &str,
        expected_audience: &str,
        now: DateTime<Utc>,
    ) -> Result<VerifiedIdentity, IdentityError> {
        if expected_audience != HOST_ADMIN_AUDIENCE || !self.accepted_tokens.accepts(token, now) {
            return Err(IdentityError::BadSignature);
        }
        Ok(VerifiedIdentity {
            principal: Principal {
                subject: "flektor-server-admin".into(),
                kind: PrincipalKind::Service,
                on_behalf_of: None,
            },
            issuer: ADMIN_ISSUER.into(),
            key_id: "admin-token-file".into(),
            expires_at: now + ADMIN_IDENTITY_LIFETIME,
        })
    }

    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        Some(Arc::clone(&self.accepted_tokens))
    }
}

/// The holder of the admin token operates the whole Host.
struct AdminOperator;

#[async_trait]
impl AdminAuthorizerPort for AdminOperator {
    async fn authorize(
        &self,
        identity: &VerifiedIdentity,
        permission: AuthorizationPermission,
        selector: &AdminSelector,
    ) -> Result<(), CoreError> {
        let denied = || CoreError::PolicyRejected {
            reason: "administrative permission denied".into(),
        };
        let scope = match selector {
            AdminSelector::Host => ProductScope::default(),
            AdminSelector::Tenant { tenant_id } => {
                ProductScope::new(tenant_id, "admin", "admin").map_err(|_| denied())?
            }
            AdminSelector::Workflow { scope, .. } => scope.clone(),
        };
        (identity.issuer == ADMIN_ISSUER
            && AdminRole::HostAdministrator.allows(permission, selector, &scope))
        .then_some(())
        .ok_or_else(denied)
    }
}

/// Writes one JSON line per administrative event, where the platform collects the server output.
struct StderrAdminAudit;

#[async_trait]
impl AdminAuditPort for StderrAdminAudit {
    async fn record(
        &self,
        event: AdminAuditEvent,
        _policy: AdminAuditPolicy,
    ) -> Result<(), CoreError> {
        let mut line = serde_json::to_vec(&json!({ "adminAudit": event }))
            .map_err(|_| CoreError::AdminAuditUnavailable)?;
        line.push(b'\n');
        IoStderr()
            .lock()
            .write_all(&line)
            .map_err(|_| CoreError::AdminAuditUnavailable)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{ServerProfile, ServerProfileError};

    fn profile() -> Value {
        json!({
            "schemaVersion": 1,
            "listener": {"grpcBind": "0.0.0.0:50051", "httpBind": "0.0.0.0:3000"},
            "durability": {
                "backend": "postgres",
                "connection": {"type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL"}
            },
            "identity": {
                "issuer": "https://issuer.example",
                "jwksUrl": "https://issuer.example/jwks.json"
            },
            "callers": [{
                "subject": "orders",
                "grants": [{"organization": "acme", "role": "workflow_user"}]
            }]
        })
    }

    fn refusal(change: impl FnOnce(&mut Value)) -> String {
        let mut value = profile();
        change(&mut value);
        ServerProfile::from_json(&value.to_string())
            .expect_err("the profile is refused")
            .to_string()
    }

    #[test]
    fn a_complete_profile_is_accepted() {
        assert!(ServerProfile::from_json(&profile().to_string()).is_ok());
    }

    #[test]
    fn an_incomplete_or_unknown_profile_is_refused() {
        // Act
        let missing: Vec<_> = ["listener", "durability", "identity", "callers"]
            .into_iter()
            .map(|field| {
                refusal(|value| {
                    value.as_object_mut().expect("object").remove(field);
                })
            })
            .collect();
        let unknown = refusal(|value| value["token"] = json!("sensitive-value"));
        let version = refusal(|value| value["schemaVersion"] = json!(2));
        let nobody = refusal(|value| value["callers"] = json!([]));
        let twice = refusal(|value| {
            let caller = value["callers"][0].clone();
            value["callers"] = json!([caller.clone(), caller]);
        });

        // Assert
        assert!(
            missing
                .iter()
                .all(|error| error.starts_with("the configuration file is invalid"))
        );
        assert!(unknown.starts_with("the configuration file is invalid"));
        assert!(!unknown.contains("sensitive-value"));
        assert_eq!(version, "schemaVersion must be 1");
        assert!(nobody.contains("at least one subject"));
        assert!(twice.contains("must be unique"));
    }

    #[test]
    fn administration_never_leaves_loopback() {
        // Act
        let public = refusal(|value| {
            value["admin"] = json!({"bind": "0.0.0.0:50052", "tokenFile": "admin-token"});
        });

        // Assert
        assert_eq!(public, "admin.bind must be a loopback address");
    }

    #[tokio::test]
    async fn identity_keys_need_https() {
        // Arrange
        let mut value = profile();
        value["identity"]["jwksUrl"] = json!("http://issuer.example/jwks.json");
        let profile = ServerProfile::from_json(&value.to_string()).expect("profile");

        // Act
        let result = profile.start().await;

        // Assert
        assert!(matches!(result, Err(ServerProfileError::Invalid(_))));
    }
}
