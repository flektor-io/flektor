use flektor_contracts::domain::workflow::WorkflowFunction;
use serde::{Deserialize, Serialize};
#[cfg(feature = "protocol")]
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::OnceLock;

#[cfg(feature = "protocol")]
use crate::client::HostOptions;
#[cfg(feature = "protocol")]
use url::Url;

const AUTHORING_PROFILE_VERSION: &str = "1.0.0";

/// Names the Host makes available to offline authoring validation.
///
/// Applications build this value deliberately. It contains names and limits only,
/// never binding configuration, credentials, or secret values.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuthoringProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bindings: Option<BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    secrets: Option<BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    catalog_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    built_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    operations: Option<BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    functions: Option<Vec<WorkflowFunction>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    connection_profiles: BTreeMap<String, BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    messaging: Option<AuthoringMessagingProfile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    egress: Option<AuthoringEgressProfile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    limits: Option<AuthoringProfileLimits>,
}

impl Default for AuthoringProfile {
    fn default() -> AuthoringProfile {
        Self {
            bindings: Some(BTreeSet::new()),
            secrets: Some(BTreeSet::new()),
            version: None,
            catalog_digest: None,
            built_at: None,
            operations: None,
            functions: None,
            connection_profiles: BTreeMap::new(),
            messaging: None,
            egress: None,
            limits: None,
        }
    }
}

/// Names of messaging resources and subscriptions visible to an authoring session.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuthoringMessagingProfile {
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    resources: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    subscriptions: BTreeMap<String, BTreeSet<String>>,
}

impl AuthoringMessagingProfile {
    /// Returns the declared messaging resources.
    pub fn resources(&self) -> &BTreeSet<String> {
        &self.resources
    }

    /// Returns subscriptions grouped by their messaging resource.
    pub fn subscriptions(&self) -> &BTreeMap<String, BTreeSet<String>> {
        &self.subscriptions
    }
}

/// Egress inventory. Exact origins are omitted unless the application opts in.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuthoringEgressProfile {
    origin_count: usize,
    origins_included: bool,
    allowed_origins: BTreeSet<String>,
}

impl AuthoringEgressProfile {
    /// Returns how many origins the Host allows.
    pub fn origin_count(&self) -> usize {
        self.origin_count
    }

    /// Returns whether normalized origins are included.
    pub fn origins_included(&self) -> bool {
        self.origins_included
    }

    /// Returns the normalized origin allowlist, when the application opted in.
    pub fn allowed_origins(&self) -> &BTreeSet<String> {
        &self.allowed_origins
    }
}

/// Host document limits relevant to authoring.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuthoringProfileLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    document_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    nodes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    depth: Option<u32>,
}

impl AuthoringProfileLimits {
    /// Returns the maximum workflow document size in bytes.
    pub fn document_bytes(&self) -> Option<u64> {
        self.document_bytes
    }

    /// Returns the maximum workflow node count.
    pub fn nodes(&self) -> Option<u64> {
        self.nodes
    }

    /// Returns the maximum workflow document depth.
    pub fn depth(&self) -> Option<u32> {
        self.depth
    }
}

/// Explicit inputs used when projecting Host configuration into an authoring profile.
#[cfg(feature = "protocol")]
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct AuthoringProfileBuildOptions {
    catalog_digest: String,
    operations: Option<BTreeSet<String>>,
    secret_aliases: Option<BTreeSet<String>>,
    include_egress_origins: bool,
    built_at: Option<String>,
    max_nodes: Option<u64>,
}

#[cfg(feature = "protocol")]
impl AuthoringProfileBuildOptions {
    /// Creates build options for the operation catalog used by the application.
    pub fn new(catalog_digest: impl Into<String>) -> Self {
        Self {
            catalog_digest: catalog_digest.into(),
            ..Self::default()
        }
    }

    /// Sets the exact operation allowlist. Omit it when the application cannot enumerate it.
    pub fn with_operations<I, S>(mut self, operations: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.operations = Some(operations.into_iter().map(Into::into).collect());
        self
    }

    /// Sets application-chosen aliases for secrets; values are never inferred from settings.
    pub fn with_secret_aliases<I, S>(mut self, aliases: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.secret_aliases = Some(aliases.into_iter().map(Into::into).collect());
        self
    }

    /// Includes normalized egress origins. The default exposes only their count.
    pub fn with_egress_origins(mut self) -> Self {
        self.include_egress_origins = true;
        self
    }

    /// Records an application-supplied RFC 3339 build timestamp.
    pub fn with_built_at(mut self, built_at: impl Into<String>) -> Self {
        self.built_at = Some(built_at.into());
        self
    }

    /// Adds the Host's node ceiling when the application owns one outside `HostOptions`.
    pub fn with_max_nodes(mut self, max_nodes: u64) -> Self {
        self.max_nodes = Some(max_nodes);
        self
    }
}

impl AuthoringProfile {
    /// Creates a legacy profile from available binding and secret names.
    ///
    /// Prefer `AuthoringProfileBuildOptions` with the Host-options builder for a versioned profile.
    pub fn new<B, S, BI, SI>(bindings: BI, secrets: SI) -> Self
    where
        B: Into<String>,
        S: Into<String>,
        BI: IntoIterator<Item = B>,
        SI: IntoIterator<Item = S>,
    {
        Self {
            bindings: Some(bindings.into_iter().map(Into::into).collect()),
            secrets: Some(secrets.into_iter().map(Into::into).collect()),
            ..Self::default()
        }
    }

    /// Starts a manually assembled, versioned authoring profile.
    pub fn builder(catalog_digest: impl Into<String>) -> AuthoringProfileBuilder {
        AuthoringProfileBuilder::new(catalog_digest)
    }

    /// Projects names and limits from typed Host options without copying setting values.
    #[cfg(feature = "protocol")]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub fn from_host_options(
        options: &HostOptions,
        build: AuthoringProfileBuildOptions,
    ) -> Result<Self, AuthoringProfileBuildError> {
        let mut profile = Self::builder(build.catalog_digest);
        if let Some(operations) = build.operations {
            profile = profile.operations(operations);
        }
        if let Some(aliases) = build.secret_aliases {
            profile = profile.secret_aliases(aliases);
        }
        if let Some(built_at) = build.built_at {
            profile = profile.built_at(built_at);
        }

        if let Some(connector_profile) = &options.plugins.connector_profile {
            for (connector, settings) in &connector_profile.provider_settings {
                let Some(settings) = settings.as_object() else {
                    continue;
                };
                if let Some(connection_profiles) = settings
                    .get("connectionProfiles")
                    .and_then(Value::as_object)
                {
                    for name in connection_profiles.keys() {
                        profile = profile.connection_profile(connector, name);
                    }
                }
                if (connector.contains("messaging") || connector.contains("kafka"))
                    && let Some(bindings) = settings.get("bindings").and_then(Value::as_object)
                {
                    for (resource, binding) in bindings {
                        profile = profile.messaging_resource(resource);
                        if let Some(subscriptions) =
                            binding.get("subscriptions").and_then(Value::as_object)
                        {
                            for subscription in subscriptions.keys() {
                                profile = profile.messaging_subscription(resource, subscription);
                            }
                        }
                    }
                }
            }
        }

        let allowed_origins = if build.include_egress_origins {
            Some(
                options
                    .security
                    .egress_origins
                    .iter()
                    .map(|origin| normalize_origin(origin))
                    .collect::<Result<Vec<_>, _>>()?,
            )
        } else {
            None
        };
        profile = profile.egress(options.security.egress_origins.len(), allowed_origins);

        let limits = options.limits.limits.runtime_limits.as_ref();
        profile = profile.limits(
            limits.map(|limits| limits.document_bytes as u64),
            build.max_nodes,
            limits.map(|limits| limits.max_depth as u32),
        );
        Ok(profile.build())
    }

    /// Returns the legacy generic binding names.
    pub fn binding_names(&self) -> &BTreeSet<String> {
        match &self.bindings {
            Some(names) => names,
            None => empty_names(),
        }
    }

    /// Returns secret names or application-selected aliases.
    pub fn secret_names(&self) -> &BTreeSet<String> {
        match &self.secrets {
            Some(names) => names,
            None => empty_names(),
        }
    }

    /// Reports whether the application supplied a complete secret-alias inventory.
    pub fn has_secret_inventory(&self) -> bool {
        self.secrets.is_some()
    }

    /// Reports whether the application supplied generic configuration binding names.
    pub fn has_binding_inventory(&self) -> bool {
        self.bindings.is_some()
    }

    /// Returns the profile format version, when it is versioned.
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Returns the operation-catalog digest, when it is versioned.
    pub fn catalog_digest(&self) -> Option<&str> {
        self.catalog_digest.as_deref()
    }

    /// Returns the application-supplied build timestamp, when present.
    pub fn built_at(&self) -> Option<&str> {
        self.built_at.as_deref()
    }

    /// Returns the profile's explicit operation allowlist, when supplied.
    pub fn operations(&self) -> Option<&BTreeSet<String>> {
        self.operations.as_ref()
    }

    /// Returns configured connection profile names grouped by connector.
    pub fn connection_profiles(&self) -> &BTreeMap<String, BTreeSet<String>> {
        &self.connection_profiles
    }

    /// Returns messaging resource and subscription names, when available.
    pub fn messaging(&self) -> Option<&AuthoringMessagingProfile> {
        self.messaging.as_ref()
    }

    /// Returns the deliberately scoped egress inventory, when available.
    pub fn egress(&self) -> Option<&AuthoringEgressProfile> {
        self.egress.as_ref()
    }

    /// Returns document limits included in the profile, when available.
    pub fn limits(&self) -> Option<&AuthoringProfileLimits> {
        self.limits.as_ref()
    }

    /// Returns application function versions included in the profile, when supplied.
    pub fn functions(&self) -> Option<&[WorkflowFunction]> {
        self.functions.as_deref()
    }
}

/// Builder for an application-authored profile that does not come from Host options.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct AuthoringProfileBuilder {
    profile: AuthoringProfile,
}

impl AuthoringProfileBuilder {
    fn new(catalog_digest: impl Into<String>) -> Self {
        let profile = AuthoringProfile {
            bindings: None,
            secrets: None,
            version: Some(AUTHORING_PROFILE_VERSION.into()),
            catalog_digest: Some(catalog_digest.into()),
            ..AuthoringProfile::default()
        };
        Self { profile }
    }

    /// Sets the exact operation allowlist used by this profile.
    pub fn operations<I, S>(mut self, operations: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.profile.operations = Some(operations.into_iter().map(Into::into).collect());
        self
    }

    /// Sets the exact application function versions available to offline authoring.
    pub fn functions<I>(mut self, functions: I) -> Self
    where
        I: IntoIterator<Item = WorkflowFunction>,
    {
        let mut functions = functions.into_iter().collect::<Vec<_>>();
        functions.sort_by(|left, right| left.name.cmp(&right.name));
        self.profile.functions = Some(functions);
        self
    }

    /// Adds a named connection profile under its connector identifier.
    pub fn connection_profile(
        mut self,
        connector: impl Into<String>,
        name: impl Into<String>,
    ) -> Self {
        self.profile
            .connection_profiles
            .entry(connector.into())
            .or_default()
            .insert(name.into());
        self
    }

    /// Adds a messaging resource name.
    pub fn messaging_resource(mut self, name: impl Into<String>) -> Self {
        self.profile
            .messaging
            .get_or_insert_with(AuthoringMessagingProfile::default)
            .resources
            .insert(name.into());
        self
    }

    /// Adds a subscription name under a messaging resource.
    pub fn messaging_subscription(
        mut self,
        resource: impl Into<String>,
        subscription: impl Into<String>,
    ) -> Self {
        self.profile
            .messaging
            .get_or_insert_with(AuthoringMessagingProfile::default)
            .subscriptions
            .entry(resource.into())
            .or_default()
            .insert(subscription.into());
        self
    }

    /// Adds an application-chosen secret alias.
    pub fn secret_alias(mut self, alias: impl Into<String>) -> Self {
        self.profile
            .secrets
            .get_or_insert_with(BTreeSet::new)
            .insert(alias.into());
        self
    }

    /// Sets the complete application-selected secret alias inventory.
    pub fn secret_aliases<I, S>(mut self, aliases: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.profile.secrets = Some(aliases.into_iter().map(Into::into).collect());
        self
    }

    /// Adds a legacy generic binding name.
    pub fn binding(mut self, name: impl Into<String>) -> Self {
        self.profile
            .bindings
            .get_or_insert_with(BTreeSet::new)
            .insert(name.into());
        self
    }

    /// Adds the count of allowed origins and optionally their normalized forms.
    pub fn egress<I, S>(mut self, origin_count: usize, allowed_origins: Option<I>) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let origins_included = allowed_origins.is_some();
        let allowed_origins = allowed_origins
            .map(|origins| origins.into_iter().map(Into::into).collect())
            .unwrap_or_default();
        self.profile.egress = Some(AuthoringEgressProfile {
            origin_count,
            origins_included,
            allowed_origins,
        });
        self
    }

    /// Sets the Host's document, node, and depth ceilings.
    pub fn limits(
        mut self,
        document_bytes: Option<u64>,
        nodes: Option<u64>,
        depth: Option<u32>,
    ) -> Self {
        self.profile.limits = Some(AuthoringProfileLimits {
            document_bytes,
            nodes,
            depth,
        });
        self
    }

    /// Records an application-supplied RFC 3339 build timestamp.
    pub fn built_at(mut self, built_at: impl Into<String>) -> Self {
        self.profile.built_at = Some(built_at.into());
        self
    }

    /// Finishes the profile.
    pub fn build(self) -> AuthoringProfile {
        self.profile
    }
}

/// Error returned when Host options cannot be projected safely into a profile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct AuthoringProfileBuildError;

impl Display for AuthoringProfileBuildError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("Host egress origins are invalid for an authoring profile")
    }
}

impl Error for AuthoringProfileBuildError {}

fn empty_names() -> &'static BTreeSet<String> {
    static NAMES: OnceLock<BTreeSet<String>> = OnceLock::new();
    NAMES.get_or_init(BTreeSet::new)
}

#[cfg(feature = "protocol")]
fn normalize_origin(value: &str) -> Result<String, AuthoringProfileBuildError> {
    let url = Url::parse(value).map_err(|_| AuthoringProfileBuildError)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(AuthoringProfileBuildError);
    }
    Ok(url.origin().ascii_serialization())
}
