use base64::{Engine as _, engine::general_purpose::STANDARD};
use clap::{Args, Subcommand};
use flektor_contracts::tls;
use flektor_host::plugin_manager::{
    ComponentArtifactIdentity, ComponentCache, ComponentCacheError, ComponentConsentRequest,
    ComponentLock, ComponentLockPackage, ComponentProject, ComponentRegistry,
    ComponentRegistrySourcePolicy, ComponentResolution, ComponentResolveError, ComponentResolver,
    ComponentTrustKey, LockedArtifactMode, PluginArtifact, PluginArtifactLane, PluginConsentKey,
    PluginConsentStore, PluginError, PluginIndexEntry, PluginInstaller, PluginPackageType,
    PluginPermissions, PluginTrustStore, RootStatus, TrustRoot, VerifiedPluginIndex,
};
use flektor_host::transport_impl::CONTRACT_VERSION;
use futures::{StreamExt, TryStreamExt, stream};
use reqwest::header::LOCATION;
use reqwest::redirect::Policy as RedirectPolicy;
use semver::{Version, VersionReq};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::env::var_os as EnvVarOs;
use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::str::from_utf8 as StrFromUtf8;
use std::sync::Arc;
use std::time::Duration;
use tokio::fs::canonicalize as FsCanonicalize;
use tokio::fs::read as FsRead;
use tokio::task::spawn_blocking as TaskSpawnBlocking;
use tokio::time::{Instant, timeout, timeout_at};
use url::Url;

use crate::operation_error::OperationError;
use crate::session::Session;
use crate::ui::console::{Confirmation, Console};

const MAX_INDEX_BYTES: u64 = 8 * 1024 * 1024;
const MAX_ARCHIVE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_REGISTRY_URLS: usize = 8;
const MAX_COMPONENTS: usize = 256;
const MAX_CONCURRENT_DOWNLOADS: usize = 4;
/// The renewed generation comes first. The index in a release is a snapshot that expires.
const DEFAULT_INDEX_URLS: [&str; 2] = [
    "https://flektor-io.github.io/flektor/plugin-registry/first-party/index.json",
    "https://github.com/flektor-io/flektor/releases/latest/download/index.json",
];
const INDEX_FETCH_BUDGET: Duration = Duration::from_secs(300);

#[derive(Clone, Debug, Subcommand)]
pub enum ComponentCommand {
    /// Download, check, and lock the components of a project
    Prepare(ComponentPrepareArgs),
    /// Check the prepared components against the lock file
    Verify(ComponentVerifyArgs),
}

impl ComponentCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Prepare(_) => "components prepare",
            Self::Verify(_) => "components verify",
        }
    }
}

#[derive(Clone, Debug, Args)]
pub struct ComponentPrepareArgs {
    /// Project file with the component requirements
    #[arg(
        id = "project_file",
        long = "project-file",
        value_name = "PROJECT_FILE",
        required = true
    )]
    pub project: PathBuf,
    /// Target triple to prepare; repeat it for more
    #[arg(long = "target", required = true)]
    pub targets: Vec<String>,
    /// Directory for the prepared bundle
    #[arg(long, required = true)]
    pub bundle: PathBuf,
    /// Directory for downloaded components
    #[arg(long)]
    pub cache: Option<PathBuf>,
    /// Lock file
    #[arg(long)]
    pub lock: Option<PathBuf>,
    /// Directory with the accepted permissions
    #[arg(long)]
    pub consent_store: Option<PathBuf>,
    /// Resolve the newest allowed versions again
    #[arg(long)]
    pub update: bool,
    /// Use only local sources
    #[arg(long)]
    pub offline: bool,
    /// Accept the permissions with this hash; repeat it for more
    #[arg(long = "accept-grants-hash", value_name = "SHA256")]
    pub accepted_grants: Vec<String>,
}

#[derive(Clone, Debug, Args)]
pub struct ComponentVerifyArgs {
    /// Project file with the component requirements
    #[arg(
        id = "project_file",
        long = "project-file",
        value_name = "PROJECT_FILE",
        required = true
    )]
    pub project: PathBuf,
    /// Lock file
    #[arg(long, required = true)]
    pub lock: PathBuf,
    /// Directory for downloaded components
    #[arg(long, required = true)]
    pub cache: PathBuf,
    /// Directory with the accepted permissions
    #[arg(long)]
    pub consent_store: Option<PathBuf>,
}

struct ComponentRegistrySource {
    id: String,
    index_urls: Vec<String>,
    roots: Vec<TrustRoot>,
}

#[derive(Clone)]
struct ComponentNetwork {
    client: reqwest::Client,
    #[cfg(test)]
    allow_loopback_http: bool,
}

/// Shares immutable verified registry metadata across bounded artifact tasks.
#[derive(Clone)]
struct ComponentArtifactSpec {
    package: ComponentLockPackage,
    index: Arc<VerifiedPluginIndex>,
    asset_name: String,
    urls: Vec<String>,
    allowed_origins: BTreeSet<String>,
}

struct ComponentArtifactGroup {
    digest: String,
    bytes: u64,
    specs: Vec<ComponentArtifactSpec>,
    urls: Vec<String>,
    allowed_origins: BTreeSet<String>,
}

impl ComponentRegistrySource {
    fn from_project(project: &ComponentProject, registry_id: &str) -> Result<Self, OperationError> {
        if registry_id == "official" {
            let roots = TrustRoot::first_party_roots().map_err(|_| Self::failure())?;
            return Ok(Self {
                id: registry_id.into(),
                index_urls: DEFAULT_INDEX_URLS.iter().map(|url| (*url).into()).collect(),
                roots,
            });
        }
        let registry = project
            .registries
            .iter()
            .find(|registry| registry.id == registry_id)
            .ok_or_else(Self::failure)?;
        let index_urls = Self::registry_urls(registry)?;
        let roots = Self::trust_roots(&registry.trust_keys)?;
        Ok(Self {
            id: registry.id.clone(),
            index_urls,
            roots,
        })
    }

    fn registry_urls(registry: &ComponentRegistry) -> Result<Vec<String>, OperationError> {
        let mut urls = vec![Self::validate_https_url(&registry.url)?];
        if registry.source_policy == ComponentRegistrySourcePolicy::RegistryOrMirrors {
            for mirror in &registry.mirrors {
                urls.push(Self::validate_https_url(mirror)?);
            }
        }
        if urls.len() > MAX_REGISTRY_URLS {
            return Err(Self::failure());
        }
        urls.dedup();
        Ok(urls)
    }

    fn trust_roots(keys: &[ComponentTrustKey]) -> Result<Vec<TrustRoot>, OperationError> {
        keys.iter()
            .map(|key| {
                let public_key = STANDARD
                    .decode(&key.public_key)
                    .map_err(|_| Self::failure())?;
                if public_key.len() != 32 {
                    return Err(Self::failure());
                }
                Ok(TrustRoot {
                    id: key.key_id.clone(),
                    public_key,
                    status: RootStatus::Active,
                    not_after: None,
                })
            })
            .collect()
    }

    fn validate_https_url(value: &str) -> Result<String, OperationError> {
        let url = Url::parse(value).map_err(|_| Self::failure())?;
        if url.scheme() != "https"
            || url.host_str().is_none_or(str::is_empty)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(Self::failure());
        }
        Ok(url.to_string())
    }

    fn failure() -> OperationError {
        OperationError::ComponentInvalid
    }
}

impl ComponentNetwork {
    fn new() -> Result<Self, OperationError> {
        tls::initialize_tls_provider().map_err(|_error| OperationError::ComponentInvalid)?;
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .redirect(RedirectPolicy::none())
            .no_gzip()
            .build()
            .map_err(|_| Self::failure())?;
        Ok(Self {
            client,
            #[cfg(test)]
            allow_loopback_http: false,
        })
    }

    async fn fetch_index_pair(
        &self,
        url: &str,
        allowed_origins: &BTreeSet<String>,
    ) -> Result<(Vec<u8>, Vec<u8>), OperationError> {
        let bytes = self.fetch(url, allowed_origins, MAX_INDEX_BYTES).await?;
        let signature = self
            .fetch(&format!("{url}.sig"), allowed_origins, 1024)
            .await?;
        Ok((bytes, signature))
    }

    async fn fetch_artifact(
        &self,
        urls: &[String],
        allowed_origins: &BTreeSet<String>,
        maximum_bytes: u64,
    ) -> Result<Vec<u8>, OperationError> {
        timeout(Duration::from_secs(300), async {
            for url in urls {
                if let Ok(bytes) = self.fetch(url, allowed_origins, maximum_bytes).await {
                    return Ok(bytes);
                }
            }
            Err(Self::failure())
        })
        .await
        .map_err(|_| Self::failure())?
    }

    async fn fetch(
        &self,
        address: &str,
        allowed_origins: &BTreeSet<String>,
        maximum_bytes: u64,
    ) -> Result<Vec<u8>, OperationError> {
        let initial = Url::parse(address).map_err(|_| Self::failure())?;
        self.validate_transport_url(&initial, false)?;
        let mut current = initial.clone();
        for redirect_count in 0..=5 {
            let response = self
                .client
                .get(current.clone())
                .send()
                .await
                .map_err(|_| Self::failure())?;
            if response.status().is_redirection() {
                if redirect_count == 5 {
                    return Err(Self::failure());
                }
                let location = response
                    .headers()
                    .get(LOCATION)
                    .and_then(|value| value.to_str().ok())
                    .ok_or_else(Self::failure)?;
                let next = current.join(location).map_err(|_| Self::failure())?;
                self.validate_transport_url(&next, true)?;
                if !Self::origin_allowed(&initial, &next, allowed_origins) {
                    return Err(Self::failure());
                }
                current = next;
                continue;
            }
            if !response.status().is_success()
                || response
                    .content_length()
                    .is_some_and(|length| length > maximum_bytes)
            {
                return Err(Self::failure());
            }
            let capacity = usize::try_from(response.content_length().unwrap_or(0))
                .map_err(|_| Self::failure())?;
            let mut bytes = Vec::with_capacity(capacity.min(maximum_bytes as usize));
            let mut chunks = response.bytes_stream();
            while let Some(chunk) = chunks.next().await {
                let chunk = chunk.map_err(|_| Self::failure())?;
                if (bytes.len() as u64).saturating_add(chunk.len() as u64) > maximum_bytes {
                    return Err(Self::failure());
                }
                bytes.extend_from_slice(&chunk);
            }
            if bytes.is_empty() {
                return Err(Self::failure());
            }
            return Ok(bytes);
        }
        Err(Self::failure())
    }

    fn origins(urls: &[String]) -> Result<BTreeSet<String>, OperationError> {
        let mut origins = BTreeSet::new();
        for value in urls {
            let url = Url::parse(value).map_err(|_| Self::failure())?;
            Self::validate_https(&url)?;
            origins.insert(url.origin().ascii_serialization());
            if Self::is_github_release_download(&url) {
                origins.insert("https://release-assets.githubusercontent.com".into());
                origins.insert("https://objects.githubusercontent.com".into());
            }
        }
        Ok(origins)
    }

    fn is_github_release_download(url: &Url) -> bool {
        url.host_str() == Some("github.com")
            && (url.path().contains("/releases/download/")
                || url.path().contains("/releases/latest/download/"))
    }

    fn origin_allowed(
        initial: &Url,
        destination: &Url,
        allowed_origins: &BTreeSet<String>,
    ) -> bool {
        allowed_origins.contains(&destination.origin().ascii_serialization())
            || (Self::is_github_release_download(initial)
                && matches!(
                    destination.host_str(),
                    Some("release-assets.githubusercontent.com" | "objects.githubusercontent.com")
                ))
    }

    fn validate_https(url: &Url) -> Result<(), OperationError> {
        if url.scheme() != "https"
            || url.host_str().is_none_or(str::is_empty)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(Self::failure());
        }
        Ok(())
    }

    fn validate_transport_url(&self, url: &Url, allow_query: bool) -> Result<(), OperationError> {
        let https = url.scheme() == "https";
        #[cfg(test)]
        let test_loopback_http = self.allow_loopback_http
            && url.scheme() == "http"
            && url.host_str() == Some("127.0.0.1");
        #[cfg(not(test))]
        let test_loopback_http = false;
        if (!https && !test_loopback_http)
            || url.host_str().is_none_or(str::is_empty)
            || !url.username().is_empty()
            || url.password().is_some()
            || (!allow_query && url.query().is_some())
            || url.fragment().is_some()
        {
            return Err(Self::failure());
        }
        Ok(())
    }

    fn failure() -> OperationError {
        OperationError::ComponentUnavailable
    }
}

pub async fn execute(
    session: &mut Session<'_, '_>,
    command: ComponentCommand,
) -> Result<Value, OperationError> {
    match command {
        ComponentCommand::Prepare(args) => ComponentCommands::prepare(session, args).await,
        ComponentCommand::Verify(args) => ComponentCommands::verify(args).await,
    }
}

struct ComponentCommands;

impl ComponentCommands {
    async fn prepare(
        session: &mut Session<'_, '_>,
        args: ComponentPrepareArgs,
    ) -> Result<Value, OperationError> {
        if args.update && args.offline || args.targets.is_empty() || args.targets.len() > 32 {
            return Err(Self::failure());
        }
        let project = Self::read_project(&args.project).await?;
        let cache_root = args.cache.unwrap_or_else(Self::default_cache_path);
        let consent_root = args
            .consent_store
            .unwrap_or_else(Self::default_consent_path);
        let lock_path = args.lock.unwrap_or_else(|| {
            args.project
                .parent()
                .unwrap_or(Path::new("."))
                .join("flektor.lock")
        });
        let existing_lock = if !args.update {
            Self::read_optional_lock(&lock_path).await?
        } else {
            None
        };
        let lock = if let Some(lock) = existing_lock {
            let mut requested_targets = args.targets.clone();
            requested_targets.sort();
            if lock.targets != requested_targets {
                return Err(Self::failure());
            }
            lock
        } else {
            if args.offline {
                return Err(Self::failure());
            }
            let indexes = Self::fetch_and_accept_indexes(&project, &cache_root).await?;
            let consent_store = PluginConsentStore::new(consent_root.clone());
            let resolution =
                Self::resolve(&project, &args.targets, indexes, &consent_store).await?;
            Self::approve_consents(
                session.console,
                &resolution.consent_requests,
                &args.accepted_grants,
                consent_store,
            )
            .await?;
            Self::write_lock_after_validation(
                &project,
                &resolution.lock,
                &consent_root,
                &lock_path,
                &cache_root,
                &args.bundle,
                true,
            )
            .await?;
            return Ok(json!({
                "status": "prepared",
                "project": args.project,
                "lock": lock_path,
                "bundle": args.bundle,
                "targets": resolution.lock.targets,
                "packages": resolution.lock.packages.len()
            }));
        };
        let consent_store = PluginConsentStore::new(consent_root.clone());
        let indexes = Self::verify_lock_indexes(&project, &lock, &cache_root).await?;
        let specs = Self::validate_lock_metadata(&project, &lock, &indexes)?;
        let requests =
            Self::locked_consent_requests(&project, &specs, consent_store.clone()).await?;
        Self::approve_consents(
            session.console,
            &requests,
            &args.accepted_grants,
            consent_store.clone(),
        )
        .await?;
        Self::validate_lock_consent(&project, &lock, consent_store, cache_root.clone()).await?;
        Self::prepare_locked_artifacts(&project, &lock, indexes, &cache_root, args.offline).await?;
        Self::export_bundle(&lock, &cache_root, &args.bundle).await?;
        Ok(json!({
            "status": "prepared",
            "project": args.project,
            "lock": lock_path,
            "bundle": args.bundle,
            "targets": lock.targets,
            "packages": lock.packages.len()
        }))
    }

    async fn verify(args: ComponentVerifyArgs) -> Result<Value, OperationError> {
        let project = Self::read_project(&args.project).await?;
        let lock = Self::read_lock(&args.lock).await?;
        let consent_root = args
            .consent_store
            .unwrap_or_else(Self::default_consent_path);
        let indexes = Self::verify_lock_indexes(&project, &lock, &args.cache).await?;
        Self::validate_lock_metadata(&project, &lock, &indexes)?;
        Self::validate_lock_consent(
            &project,
            &lock,
            PluginConsentStore::new(consent_root),
            args.cache.clone(),
        )
        .await?;
        Self::prepare_locked_artifacts(&project, &lock, indexes, &args.cache, true).await?;
        Ok(json!({
            "status": "verified",
            "projectDigest": lock.project_digest,
            "targets": lock.targets,
            "packages": lock.packages.len()
        }))
    }

    async fn read_project(path: &Path) -> Result<ComponentProject, OperationError> {
        let bytes = FsRead(path).await.map_err(|_| Self::failure())?;
        let text = StrFromUtf8(&bytes).map_err(|_| Self::failure())?;
        ComponentProject::parse_json(text).map_err(Self::plugin_error)
    }

    async fn read_lock(path: &Path) -> Result<ComponentLock, OperationError> {
        let bytes = FsRead(path).await.map_err(|_| Self::failure())?;
        let text = StrFromUtf8(&bytes).map_err(|_| Self::failure())?;
        ComponentLock::parse_json(text).map_err(Self::plugin_error)
    }

    async fn read_optional_lock(path: &Path) -> Result<Option<ComponentLock>, OperationError> {
        match FsRead(path).await {
            Ok(bytes) => {
                let text = StrFromUtf8(&bytes).map_err(|_| Self::failure())?;
                ComponentLock::parse_json(text)
                    .map(Some)
                    .map_err(Self::plugin_error)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(Self::failure()),
        }
    }

    async fn fetch_and_accept_indexes(
        project: &ComponentProject,
        cache_root: &Path,
    ) -> Result<Vec<VerifiedPluginIndex>, OperationError> {
        let registries = Self::registries_for_project(project);
        if registries.is_empty() || registries.len() > MAX_REGISTRY_URLS {
            return Err(Self::failure());
        }
        let sources = registries
            .iter()
            .map(|registry| ComponentRegistrySource::from_project(project, registry))
            .collect::<Result<Vec<_>, _>>()?;
        let network = ComponentNetwork::new()?;
        let cache_root = cache_root.to_path_buf();
        stream::iter(sources.into_iter().map(|source| {
            let network = network.clone();
            let cache_root = cache_root.clone();
            async move {
                let origins = ComponentNetwork::origins(&source.index_urls)?;
                Self::accept_current_index(&network, source, &origins, &cache_root).await
            }
        }))
        .buffer_unordered(MAX_CONCURRENT_DOWNLOADS)
        .try_collect()
        .await
    }

    /// Accepts the first source with a current generation.
    ///
    /// A source that is unavailable, expired, or older than the accepted sequence is skipped. Any
    /// other refusal, such as a bad signature or a conflicting generation, stops the search.
    async fn accept_current_index(
        network: &ComponentNetwork,
        source: ComponentRegistrySource,
        allowed_origins: &BTreeSet<String>,
        cache_root: &Path,
    ) -> Result<VerifiedPluginIndex, OperationError> {
        let deadline = Instant::now() + INDEX_FETCH_BUDGET;
        let mut refusal = Self::failure();
        for url in &source.index_urls {
            let Ok(Ok((bytes, signature))) =
                timeout_at(deadline, network.fetch_index_pair(url, allowed_origins)).await
            else {
                continue;
            };
            let accepted_at = chrono::Utc::now();
            let registry = source.id.clone();
            let roots = source.roots.clone();
            let cache_root = cache_root.to_path_buf();
            let accepted = Self::blocking(move || {
                let cache = ComponentCache::new(&cache_root).map_err(Self::cache_error)?;
                let ledger = cache.trust_ledger_path(&registry);
                let known_ledger =
                    ComponentCache::trust_ledger_path_at(Self::default_cache_path(), &registry);
                let mut trust = PluginTrustStore::with_sequence_ledger_and_known_revocations(
                    roots,
                    ledger,
                    [known_ledger],
                )
                .map_err(Self::plugin_error)?;
                let verified = match trust.verify_index(&registry, &bytes, &signature) {
                    Ok(verified) => verified,
                    Err(PluginError::Expired | PluginError::Rollback { .. }) => return Ok(None),
                    Err(error) => return Err(Self::plugin_error(error)),
                };
                cache
                    .store_verified_index(&verified, &bytes, accepted_at)
                    .map_err(Self::cache_error)?;
                Ok(Some(verified))
            })
            .await?;
            match accepted {
                Some(verified) => return Ok(verified),
                None => refusal = OperationError::ComponentTrust,
            }
        }
        Err(refusal)
    }

    fn registries_for_project(project: &ComponentProject) -> BTreeSet<String> {
        project
            .packages
            .iter()
            .map(|package| package.registry.as_deref().unwrap_or("official").to_owned())
            .chain(project.adapters.iter().filter_map(|adapter| {
                adapter
                    .package
                    .as_ref()
                    .map(|package| package.registry.as_deref().unwrap_or("official").to_owned())
            }))
            .collect::<BTreeSet<_>>()
    }

    async fn resolve(
        project: &ComponentProject,
        targets: &[String],
        indexes: Vec<VerifiedPluginIndex>,
        consent_store: &PluginConsentStore,
    ) -> Result<ComponentResolution, OperationError> {
        let project = project.clone();
        let targets = targets.to_vec();
        let consent_store = consent_store.clone();
        Self::blocking(move || {
            ComponentResolver::try_resolve(
                &project,
                &targets,
                &indexes,
                &consent_store,
                CONTRACT_VERSION,
                CONTRACT_VERSION,
            )
            .map_err(Self::resolve_error)
        })
        .await
    }

    /// Asks for every missing approval, then saves them together.
    ///
    /// The questions stay on the command's own task because the console owns standard input.
    async fn approve_consents(
        console: &mut Console<'_>,
        requests: &[ComponentConsentRequest],
        accepted_grants: &[String],
        consent_store: PluginConsentStore,
    ) -> Result<(), OperationError> {
        let mut consents = Vec::with_capacity(requests.len());
        let mut unapproved = Vec::new();
        for request in requests {
            let hash_is_enough =
                request.disclosure().is_none() && accepted_grants.contains(&request.grants_digest);
            if !hash_is_enough {
                // The permissions are part of the consent, so --quiet does not hide them.
                console.raw_message(&Self::consent_summary(request));
                if !console.terminal.interactive {
                    unapproved.push(request);
                    continue;
                }
                let accepted = console.confirm(&Confirmation {
                    title: "Accept this component with the permissions shown above",
                    details: &[],
                    typed: None,
                })?;
                if !accepted {
                    return Err(OperationError::Declined);
                }
            }
            consents.push(request.approve().map_err(Self::plugin_error)?);
        }
        if !unapproved.is_empty() {
            return Err(OperationError::ComponentConsentRequired {
                needs_terminal: unapproved
                    .iter()
                    .any(|request| request.disclosure().is_some()),
                grants: unapproved
                    .into_iter()
                    .map(|request| request.grants_digest.clone())
                    .collect(),
            });
        }
        Self::blocking(move || {
            for consent in &consents {
                consent_store.save(consent).map_err(Self::plugin_error)?;
            }
            Ok(())
        })
        .await
    }

    async fn locked_consent_requests(
        project: &ComponentProject,
        specs: &[ComponentArtifactSpec],
        consent_store: PluginConsentStore,
    ) -> Result<Vec<ComponentConsentRequest>, OperationError> {
        let project = project.clone();
        let specs = specs.to_vec();
        Self::blocking(move || {
            let permissions = Self::project_permissions(&project);
            let permissions_hash = permissions.normalized_hash().map_err(Self::plugin_error)?;
            let mut requests = Vec::new();
            for spec in &specs {
                let package = &spec.package;
                let version = Version::parse(&package.version).map_err(|_| Self::failure())?;
                let key = PluginConsentKey::new(
                    package.id.clone(),
                    version.major,
                    permissions_hash.clone(),
                )
                .map_err(Self::plugin_error)?;
                if consent_store
                    .find_component(
                        &package.registry,
                        &key,
                        &package.grants_digest,
                        &package.target,
                    )
                    .map_err(Self::plugin_error)?
                    .is_some()
                {
                    continue;
                }
                let entry = spec
                    .index
                    .index()
                    .packages
                    .iter()
                    .find(|entry| {
                        entry.package_id == package.id && entry.version == package.version
                    })
                    .ok_or_else(Self::failure)?;
                let artifact = entry
                    .artifacts
                    .iter()
                    .find(|artifact| artifact.asset_name == spec.asset_name)
                    .ok_or_else(Self::failure)?;
                requests.push(ComponentConsentRequest {
                    registry: package.registry.clone(),
                    key,
                    grants_digest: package.grants_digest.clone(),
                    consent_ref: package.consent_ref.clone(),
                    package_id: package.id.clone(),
                    version: package.version.clone(),
                    target: package.target.clone(),
                    permissions: artifact.permissions.clone(),
                });
            }
            Ok(requests)
        })
        .await
    }

    fn consent_summary(request: &ComponentConsentRequest) -> String {
        let mut lines = vec![
            format!("Component: {}@{}", request.package_id, request.version),
            format!("Target: {}", request.target),
            "Permissions:".to_owned(),
        ];
        let header = lines.len();
        for (name, values) in [
            ("network", &request.permissions.network),
            ("filesystem read", &request.permissions.filesystem_read),
            ("filesystem write", &request.permissions.filesystem_write),
            ("environment", &request.permissions.environment),
            ("secrets", &request.permissions.secrets),
        ] {
            if !values.is_empty() {
                lines.push(format!("  {name}: {}", values.join(", ")));
            }
        }
        if request.permissions.subprocess {
            lines.push("  subprocess: enabled".into());
        }
        if lines.len() == header {
            lines.push("  none".into());
        }
        lines.push(format!("Grants hash: {}", request.grants_digest));
        if let Some(disclosure) = request.disclosure() {
            lines.push(disclosure.statement().into());
        }
        lines.join("\n")
    }

    async fn verify_lock_indexes(
        project: &ComponentProject,
        lock: &ComponentLock,
        cache_root: &Path,
    ) -> Result<BTreeMap<String, Arc<VerifiedPluginIndex>>, OperationError> {
        let mut registry_digests = BTreeMap::new();
        for package in &lock.packages {
            if registry_digests
                .insert(
                    package.registry.clone(),
                    package.signed_metadata.payload_digest.clone(),
                )
                .is_some_and(|existing| existing != package.signed_metadata.payload_digest)
            {
                return Err(Self::failure());
            }
        }

        let project = project.clone();
        let cache_root = cache_root.to_path_buf();
        stream::iter(registry_digests.into_iter().map(|(registry, digest)| {
            let project = project.clone();
            let cache_root = cache_root.clone();
            async move {
                Self::blocking(move || {
                    let cache = ComponentCache::new(&cache_root).map_err(Self::cache_error)?;
                    let record = cache
                        .load_registry_index(&digest)
                        .map_err(Self::cache_error)?;
                    if record.registry_id != registry {
                        return Err(Self::failure());
                    }
                    let source = ComponentRegistrySource::from_project(&project, &registry)?;
                    let known_ledger =
                        ComponentCache::trust_ledger_path_at(Self::default_cache_path(), &registry);
                    let mut trust = PluginTrustStore::with_sequence_ledger_and_known_revocations(
                        source.roots,
                        cache.trust_ledger_path(&registry),
                        [known_ledger],
                    )
                    .map_err(Self::plugin_error)?;
                    let verified = trust
                        .verify_index_for_offline_reuse(
                            &registry,
                            &record.bytes,
                            &record.signature,
                            record.accepted_at,
                        )
                        .map_err(Self::plugin_error)?;
                    if verified.payload_digest() != digest
                        || verified.signed_by() != record.signed_by
                        || verified.index().sequence != record.sequence
                    {
                        return Err(Self::failure());
                    }
                    Ok((digest, Arc::new(verified)))
                })
                .await
            }
        }))
        .buffer_unordered(MAX_CONCURRENT_DOWNLOADS)
        .try_collect()
        .await
    }

    fn validate_lock_metadata(
        project: &ComponentProject,
        lock: &ComponentLock,
        indexes: &BTreeMap<String, Arc<VerifiedPluginIndex>>,
    ) -> Result<Vec<ComponentArtifactSpec>, OperationError> {
        if lock.packages.len() > MAX_COMPONENTS {
            return Err(Self::failure());
        }
        let mut specs = Vec::with_capacity(lock.packages.len());
        for package in &lock.packages {
            let index = indexes
                .get(&package.signed_metadata.payload_digest)
                .ok_or_else(Self::failure)?;
            if index.registry_id() != package.registry
                || index.signed_by() != package.signed_metadata.key_id
                || index.index().sequence != package.sequence
                || index.payload_digest() != package.signed_metadata.payload_digest
                || STANDARD.encode(index.signature_bytes()) != package.signed_metadata.signature
            {
                return Err(Self::failure());
            }
            let entry = index
                .index()
                .packages
                .iter()
                .find(|entry| entry.package_id == package.id && entry.version == package.version)
                .ok_or_else(Self::failure)?;
            let is_adapter_package = project.adapters.iter().any(|adapter| {
                adapter
                    .package
                    .as_ref()
                    .is_some_and(|request| request.id == package.id)
            });
            if (is_adapter_package && entry.metadata.package_type != PluginPackageType::Adapter)
                || (!is_adapter_package
                    && entry.metadata.package_type == PluginPackageType::Adapter)
                || entry.metadata.adapter_descriptor != package.adapter_descriptor
            {
                return Err(Self::failure());
            }

            let artifact = entry
                .artifacts
                .iter()
                .filter(|artifact| {
                    artifact.profile == project.execution_policy
                        && (artifact.target_triple.as_deref() == Some(package.target.as_str())
                            || (artifact.lane == PluginArtifactLane::Wasm
                                && artifact.target_triple.is_none()))
                })
                .find(|artifact| Self::artifact_matches_lock(artifact, package))
                .ok_or_else(Self::failure)?;
            Self::validate_artifact_permissions(project, &artifact.permissions)?;
            Self::validate_locked_dependencies(lock, package, entry)?;
            let source = ComponentRegistrySource::from_project(project, &package.registry)?;
            let mut urls = vec![ComponentRegistrySource::validate_https_url(
                &artifact.download_url,
            )?];
            if package.registry == "official"
                || source.index_urls.len() > 1
                || source.id == "official"
                || project.registries.iter().any(|registry| {
                    registry.id == package.registry
                        && registry.source_policy
                            == ComponentRegistrySourcePolicy::RegistryOrMirrors
                })
            {
                for mirror in &artifact.mirror_urls {
                    urls.push(ComponentRegistrySource::validate_https_url(mirror)?);
                }
            }
            if urls.len() > MAX_REGISTRY_URLS {
                return Err(Self::failure());
            }
            urls.dedup();
            let allowed_origins = ComponentNetwork::origins(&urls)?;
            specs.push(ComponentArtifactSpec {
                package: package.clone(),
                index: index.clone(),
                asset_name: artifact.asset_name.clone(),
                urls,
                allowed_origins,
            });
        }
        Ok(specs)
    }

    fn artifact_matches_lock(artifact: &PluginArtifact, package: &ComponentLockPackage) -> bool {
        let mode_matches = matches!(
            (artifact.lane, package.mode),
            (PluginArtifactLane::Native, LockedArtifactMode::Native)
                | (PluginArtifactLane::Wasm, LockedArtifactMode::Wasm)
        );
        mode_matches
            && artifact.download_url == package.url
            && artifact.compressed_size == package.bytes
            && artifact.sha256 == package.archive_sha256
            && artifact.executable_path == package.entrypoint
            && artifact.executable_sha256 == package.entrypoint_sha256
            && artifact.operator_descriptors_digest == package.descriptor_digest
            && artifact.capabilities == package.provider_authorities
    }

    fn validate_artifact_permissions(
        project: &ComponentProject,
        required: &PluginPermissions,
    ) -> Result<(), OperationError> {
        let granted = Self::project_permissions(project)
            .normalized()
            .map_err(Self::plugin_error)?;
        let required = required.normalized().map_err(Self::plugin_error)?;
        if !required
            .network
            .iter()
            .all(|value| granted.network.contains(value))
            || !required
                .filesystem_read
                .iter()
                .all(|value| granted.filesystem_read.contains(value))
            || !required
                .filesystem_write
                .iter()
                .all(|value| granted.filesystem_write.contains(value))
            || !required
                .environment
                .iter()
                .all(|value| granted.environment.contains(value))
            || !required
                .secrets
                .iter()
                .all(|value| granted.secrets.contains(value))
            || required.subprocess && !granted.subprocess
        {
            return Err(Self::failure());
        }
        Ok(())
    }

    fn project_permissions(project: &ComponentProject) -> PluginPermissions {
        PluginPermissions {
            network: project.permissions.network.clone(),
            filesystem_read: project.permissions.filesystem_read.clone(),
            filesystem_write: project.permissions.filesystem_write.clone(),
            environment: project.permissions.environment.clone(),
            subprocess: project.permissions.subprocess,
            secrets: project.permissions.secrets.clone(),
        }
    }

    fn validate_locked_dependencies(
        lock: &ComponentLock,
        package: &ComponentLockPackage,
        entry: &PluginIndexEntry,
    ) -> Result<(), OperationError> {
        let mut expected = Vec::with_capacity(entry.metadata.dependencies.len());
        for dependency in &entry.metadata.dependencies {
            let requirement = VersionReq::parse(&dependency.version_compatibility)
                .map_err(|_| Self::failure())?;
            let locked = lock
                .packages
                .iter()
                .find(|candidate| {
                    candidate.id == dependency.package_id
                        && candidate.target == package.target
                        && candidate.registry == package.registry
                })
                .ok_or_else(Self::failure)?;
            let version = Version::parse(&locked.version).map_err(|_| Self::failure())?;
            if !requirement.matches(&version) {
                return Err(Self::failure());
            }
            expected.push(format!(
                "{}@{}#{}",
                locked.id, locked.version, locked.target
            ));
        }
        expected.sort();
        let mut actual = package.dependencies.clone();
        actual.sort();
        if actual != expected {
            return Err(Self::failure());
        }
        Ok(())
    }

    async fn validate_lock_consent(
        project: &ComponentProject,
        lock: &ComponentLock,
        consent_store: PluginConsentStore,
        cache_root: PathBuf,
    ) -> Result<(), OperationError> {
        let project = project.clone();
        let lock = lock.clone();
        Self::blocking(move || {
            let _cache = ComponentCache::new(cache_root).map_err(Self::cache_error)?;
            lock.validate_against(&project, &consent_store)
                .map_err(Self::plugin_error)
        })
        .await
    }

    async fn prepare_locked_artifacts(
        project: &ComponentProject,
        lock: &ComponentLock,
        indexes: BTreeMap<String, Arc<VerifiedPluginIndex>>,
        cache_root: &Path,
        offline: bool,
    ) -> Result<(), OperationError> {
        let specs = Self::validate_lock_metadata(project, lock, &indexes)?;
        let groups = Self::group_artifacts(specs)?;
        let network = if offline {
            None
        } else {
            Some(ComponentNetwork::new()?)
        };
        stream::iter(groups.into_values().map(|group| {
            let network = network.as_ref().map(|network| network.client.clone());
            let cache_root = cache_root.to_path_buf();
            async move {
                let digest = group.digest.clone();
                let bytes_limit = group.bytes;
                let load_root = cache_root.clone();
                let cached = TaskSpawnBlocking(move || {
                    ComponentCache::new(&load_root)
                        .map_err(Self::cache_error)?
                        .load_artifact(&digest, bytes_limit)
                        .map(|artifact| artifact.bytes().to_vec())
                        .map_err(Self::cache_error)
                })
                .await
                .map_err(|_| Self::failure())?;
                let bytes = match cached {
                    Ok(bytes) => bytes,
                    Err(OperationError::ComponentUnavailable) if offline => {
                        return Err(OperationError::ComponentUnavailable);
                    }
                    Err(_) => {
                        let Some(client) = network else {
                            return Err(Self::failure());
                        };
                        let network = ComponentNetwork {
                            client,
                            #[cfg(test)]
                            allow_loopback_http: false,
                        };
                        network
                            .fetch_artifact(&group.urls, &group.allowed_origins, bytes_limit)
                            .await?
                    }
                };
                let verify_root = cache_root.clone();
                TaskSpawnBlocking(move || {
                    let cache = ComponentCache::new(&verify_root).map_err(Self::cache_error)?;
                    let installer = PluginInstaller::new(verify_root.join("verify-staging"));
                    for spec in &group.specs {
                        installer
                            .verify_indexed_tar_zst(&spec.index, &spec.asset_name, &bytes)
                            .map_err(Self::plugin_error)?;
                        cache
                            .store_artifact(
                                &spec.package.archive_sha256,
                                spec.package.bytes,
                                &ComponentArtifactIdentity {
                                    package_id: spec.package.id.clone(),
                                    version: spec.package.version.clone(),
                                    target: spec.package.target.clone(),
                                },
                                &bytes,
                            )
                            .map_err(Self::cache_error)?;
                    }
                    Ok(())
                })
                .await
                .map_err(|_| Self::failure())?
            }
        }))
        .buffer_unordered(MAX_CONCURRENT_DOWNLOADS)
        .try_collect::<Vec<_>>()
        .await?;
        Ok(())
    }

    fn group_artifacts(
        specs: Vec<ComponentArtifactSpec>,
    ) -> Result<BTreeMap<String, ComponentArtifactGroup>, OperationError> {
        let mut groups = BTreeMap::new();
        for spec in specs {
            if spec.package.bytes == 0 || spec.package.bytes > MAX_ARCHIVE_BYTES {
                return Err(Self::failure());
            }
            let entry = groups
                .entry(spec.package.archive_sha256.clone())
                .or_insert_with(|| ComponentArtifactGroup {
                    digest: spec.package.archive_sha256.clone(),
                    bytes: spec.package.bytes,
                    specs: Vec::new(),
                    urls: Vec::new(),
                    allowed_origins: BTreeSet::new(),
                });
            if entry.bytes != spec.package.bytes {
                return Err(Self::failure());
            }
            for url in &spec.urls {
                if !entry.urls.contains(url) {
                    entry.urls.push(url.clone());
                }
            }
            entry
                .allowed_origins
                .extend(spec.allowed_origins.iter().cloned());
            entry.specs.push(spec);
        }
        Ok(groups)
    }

    async fn export_bundle(
        lock: &ComponentLock,
        cache_root: &Path,
        bundle_root: &Path,
    ) -> Result<(), OperationError> {
        if Self::same_path(cache_root, bundle_root).await? {
            return Err(Self::failure());
        }
        let cache_root = cache_root.to_path_buf();
        let bundle_root = bundle_root.to_path_buf();
        let lock = lock.clone();
        let registries = lock
            .packages
            .iter()
            .map(|package| package.registry.clone())
            .collect::<BTreeSet<_>>();
        Self::blocking(move || {
            let cache = ComponentCache::new(&cache_root).map_err(Self::cache_error)?;
            let bundle = ComponentCache::new(&bundle_root).map_err(Self::cache_error)?;
            cache
                .export_lock(&bundle, &lock)
                .map_err(Self::cache_error)?;
            for registry in registries {
                cache
                    .export_trust_ledger(&bundle, &registry)
                    .map_err(Self::cache_error)?;
            }
            lock.write_atomic(&bundle_root.join("flektor.lock"))
                .map_err(Self::plugin_error)
        })
        .await?;
        Ok(())
    }

    async fn write_lock_after_validation(
        project: &ComponentProject,
        lock: &ComponentLock,
        consent_root: &Path,
        lock_path: &Path,
        cache_root: &Path,
        bundle_root: &Path,
        write_project_lock: bool,
    ) -> Result<(), OperationError> {
        let consent_store = PluginConsentStore::new(consent_root);
        Self::validate_lock_consent(project, lock, consent_store, cache_root.to_path_buf()).await?;
        Self::prepare_locked_artifacts(
            project,
            lock,
            Self::verify_lock_indexes(project, lock, cache_root).await?,
            cache_root,
            false,
        )
        .await?;
        Self::export_bundle(lock, cache_root, bundle_root).await?;
        if !write_project_lock {
            return Ok(());
        }
        let lock = lock.clone();
        let path = lock_path.to_path_buf();
        Self::blocking(move || lock.write_atomic(&path).map_err(Self::plugin_error)).await
    }

    async fn blocking<T, F>(operation: F) -> Result<T, OperationError>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, OperationError> + Send + 'static,
    {
        TaskSpawnBlocking(operation)
            .await
            .map_err(|_| Self::failure())?
    }

    async fn same_path(left: &Path, right: &Path) -> Result<bool, OperationError> {
        let current_dir = FsCanonicalize(".").await.map_err(|_| Self::failure())?;
        let left = Self::normalize_path(left, &current_dir).await?;
        let right = Self::normalize_path(right, &current_dir).await?;
        Ok(left == right)
    }

    async fn normalize_path(path: &Path, current_dir: &Path) -> Result<PathBuf, OperationError> {
        if let Ok(canonical) = FsCanonicalize(path).await {
            return Ok(canonical);
        }
        Ok(if path.is_absolute() {
            path.to_path_buf()
        } else {
            current_dir.join(path)
        })
    }

    fn user_directory(
        variable: impl Fn(&'static str) -> Option<OsString>,
        configured: &'static str,
        default: &str,
    ) -> PathBuf {
        variable(configured)
            .map(PathBuf::from)
            .or_else(|| {
                variable("HOME")
                    .or_else(|| variable("USERPROFILE"))
                    .map(|home| PathBuf::from(home).join(default))
            })
            .unwrap_or_else(|| PathBuf::from(".flektor"))
    }

    fn default_cache_path() -> PathBuf {
        Self::user_directory(EnvVarOs, "XDG_CACHE_HOME", ".cache")
            .join("flektor")
            .join("components")
    }

    fn default_consent_path() -> PathBuf {
        Self::user_directory(EnvVarOs, "XDG_STATE_HOME", ".local/state")
            .join("flektor")
            .join("component-consent")
    }

    fn cache_error(error: ComponentCacheError) -> OperationError {
        match error {
            ComponentCacheError::Missing => OperationError::ComponentUnavailable,
            ComponentCacheError::Plugin(error) => Self::plugin_error(error),
            _ => OperationError::ComponentInvalid,
        }
    }

    fn resolve_error(error: ComponentResolveError) -> OperationError {
        match error {
            ComponentResolveError::MissingPermissions {
                package_id,
                missing,
                ..
            } => OperationError::ComponentPermissionsMissing {
                package_id,
                missing: Self::permission_declaration(&missing),
            },
            error => Self::plugin_error(error.into()),
        }
    }

    /// Writes permissions the way a project file declares them, without the empty ones.
    fn permission_declaration(permissions: &PluginPermissions) -> Value {
        let lists = [
            ("network", &permissions.network),
            ("filesystemRead", &permissions.filesystem_read),
            ("filesystemWrite", &permissions.filesystem_write),
            ("environment", &permissions.environment),
            ("secrets", &permissions.secrets),
        ];
        let mut declared = lists
            .into_iter()
            .filter(|(_, values)| !values.is_empty())
            .map(|(name, values)| (name.to_owned(), json!(values)))
            .collect::<Map<_, _>>();
        if permissions.subprocess {
            declared.insert("subprocess".into(), Value::Bool(true));
        }
        Value::Object(declared)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    fn plugin_error(error: PluginError) -> OperationError {
        match error {
            PluginError::Signature
            | PluginError::RegistryMismatch
            | PluginError::RootRevoked
            | PluginError::RootExpired
            | PluginError::Expired
            | PluginError::Rollback { .. }
            | PluginError::SequenceConflict { .. } => OperationError::ComponentTrust,
            PluginError::PackageUnavailable { .. }
            | PluginError::OperatorUnavailable { .. }
            | PluginError::PinUsageUnavailable => OperationError::ComponentUnavailable,
            PluginError::UnsupportedTarget { .. } | PluginError::AmbiguousArtifact { .. } => {
                OperationError::ComponentIncompatible
            }
            _ => OperationError::ComponentInvalid,
        }
    }

    fn failure() -> OperationError {
        OperationError::ComponentInvalid
    }
}

#[cfg(test)]
mod tests {
    use reqwest::redirect::Policy as RedirectPolicy;
    use ring::rand::SystemRandom as RandSystemRandom;
    use ring::signature::Ed25519KeyPair as SignatureEd25519KeyPair;
    use std::collections::BTreeSet;
    use std::env::temp_dir as EnvTempDir;
    use std::ffi::OsString;
    use std::io::ErrorKind;
    use std::path::PathBuf;
    use std::process::id as ProcessId;
    use std::slice::from_ref as SliceFromRef;
    use std::sync::Arc;
    use std::time::Duration;

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use chrono::{Duration as ChronoDuration, Utc};
    use clap::Parser;
    use flektor_contracts::tls;
    use flektor_host::plugin_manager::{
        ComponentCacheError, ComponentExecutionPolicy, ComponentLockPackage, ComponentProject,
        ComponentResolveError, ComponentSignedMetadata, LockedArtifactMode, PluginArtifact,
        PluginArtifactLane, PluginArtifactMode, PluginConsentStore, PluginError, PluginIndex,
        PluginIndexEntry, PluginPackageMetadata, PluginPackageType, PluginPermissions,
        PluginProvenance, PluginTrustStore, RootStatus, TrustRoot, VerifiedPluginIndex,
    };
    use ring::signature::KeyPair;
    use serde_json::Value;
    use sha2::{Digest, Sha256};
    use std::fs;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;
    use url::Url;

    use super::{
        ComponentArtifactSpec, ComponentCommands, ComponentNetwork, ComponentRegistrySource,
        DEFAULT_INDEX_URLS,
    };
    use crate::host_error::CliExitCode;
    use crate::operation_error::OperationError;
    use crate::operations::{Cli, CliCommand};
    use crate::ui::console::Console;
    use crate::ui::terminal::Terminal;

    #[test]
    fn user_directory_uses_the_windows_profile_without_a_home_variable() {
        // Arrange
        let variable = |name| (name == "USERPROFILE").then(|| OsString::from("profile"));

        // Act
        let directory = ComponentCommands::user_directory(variable, "XDG_CACHE_HOME", ".cache");

        // Assert
        assert_eq!(directory, PathBuf::from("profile").join(".cache"));
    }

    #[test]
    fn user_directory_prefers_the_configured_directory_and_then_home() {
        // Arrange
        let all = |name| Some(OsString::from(name));
        let without_configured = |name| (name != "XDG_CACHE_HOME").then(|| OsString::from(name));

        // Act
        let configured = ComponentCommands::user_directory(all, "XDG_CACHE_HOME", ".cache");
        let home =
            ComponentCommands::user_directory(without_configured, "XDG_CACHE_HOME", ".cache");

        // Assert
        assert_eq!(configured, PathBuf::from("XDG_CACHE_HOME"));
        assert_eq!(home, PathBuf::from("HOME").join(".cache"));
    }

    fn fixture_network() -> ComponentNetwork {
        fixture_network_with_timeout(Duration::from_secs(30))
    }

    fn fixture_network_with_timeout(request_timeout: Duration) -> ComponentNetwork {
        tls::initialize_tls_provider().expect("install the TLS provider");
        let client = reqwest::Client::builder()
            .timeout(request_timeout)
            .redirect(RedirectPolicy::none())
            .build()
            .expect("fixture client");
        ComponentNetwork {
            client,
            allow_loopback_http: true,
        }
    }

    #[test]
    fn adapter_only_project_includes_declared_and_default_registries() {
        // Arrange
        let project = ComponentProject::parse_json(
            r#"{
                "schemaVersion": 1,
                "runtime": {"version": "1.0.0", "profile": "runtime"},
                "packages": [],
                "executionPolicy": "trusted-native",
                "permissions": {},
                "registries": [{
                    "id": "private",
                    "url": "https://registry.example",
                    "trustKeys": [{
                        "keyId": "root",
                        "publicKey": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
                    }],
                    "sourcePolicy": "registry-only"
                }],
                "hostProfile": {"id": "durable-production", "version": 1},
                "adapters": [{
                    "instance": "persistence",
                    "bindings": ["ExecutionAuthority", "InternalQueue"],
                    "package": {
                        "id": "flektor-adapter-postgres",
                        "version": "1.0.0",
                        "registry": "private"
                    }
                }, {
                    "instance": "distributed-control",
                    "bindings": ["DistributedControl"],
                    "package": {"id": "flektor-adapter-redis", "version": "1.0.0"}
                }, {
                    "instance": "objects",
                    "bindings": ["Objects"],
                    "package": {"id": "flektor-adapter-s3", "version": "1.0.0"}
                }, {
                    "instance": "catalogs",
                    "bindings": ["Catalogs"],
                    "package": {"id": "flektor-adapter-catalogs", "version": "1.0.0"}
                }]
            }"#,
        )
        .expect("valid adapter-only project");

        // Act
        let registries = ComponentCommands::registries_for_project(&project);

        // Assert
        assert_eq!(
            registries,
            BTreeSet::from(["official".to_owned(), "private".to_owned()])
        );
    }

    fn verified_test_index(packages: Vec<PluginIndexEntry>) -> Arc<VerifiedPluginIndex> {
        let now = Utc::now();
        let index = PluginIndex::for_registry(
            "official",
            "v1.0.0",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            now,
            now + ChronoDuration::hours(1),
            packages,
        )
        .expect("valid empty test index");
        let bytes = serde_json::to_vec(&index).expect("serialize test index");
        let key_pkcs8 = SignatureEd25519KeyPair::generate_pkcs8(&RandSystemRandom::new())
            .expect("generated signing key");
        let key_pair =
            SignatureEd25519KeyPair::from_pkcs8(key_pkcs8.as_ref()).expect("parsed signing key");
        let signature = key_pair.sign(&bytes);
        let verified = PluginTrustStore::new(vec![TrustRoot {
            id: "test-root".into(),
            public_key: key_pair.public_key().as_ref().to_vec(),
            status: RootStatus::Active,
            not_after: None,
        }])
        .verify_index("official", &bytes, signature.as_ref())
        .expect("signed test index");
        Arc::new(verified)
    }

    fn consent_test_entry(package_id: &str) -> PluginIndexEntry {
        let digest = format!("sha256:{}", "a".repeat(64));
        PluginIndexEntry {
            package_id: package_id.into(),
            namespace: package_id.replace('.', "_"),
            version: "1.0.0".into(),
            engine_compatibility: "^1.0.0".into(),
            protocol_compatibility: "^1.0.0".into(),
            metadata: PluginPackageMetadata {
                package_type: PluginPackageType::Connector,
                license: "MIT".into(),
                provenance: PluginProvenance::new(
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "https://github.com/flektor-io/flektor",
                    "flektor-cli-test/1",
                )
                .expect("valid test provenance"),
                contract_compatibility: "^1.0.0".into(),
                abi_compatibility: "^1.0.0".into(),
                dependencies: Vec::new(),
                adapter_descriptor: None,
            },
            artifacts: vec![PluginArtifact {
                lane: PluginArtifactLane::Native,
                profile: ComponentExecutionPolicy::TrustedNative,
                mode: PluginArtifactMode::Sidecar,
                target_triple: Some("x86_64-unknown-linux-gnu".into()),
                executable_path: "bin/operator".into(),
                executable_sha256: digest.clone(),
                asset_name: format!("{package_id}-1.0.0.tar.zst"),
                download_url: "https://packages.example/demo.tar.zst".into(),
                mirror_urls: Vec::new(),
                sha256: digest.clone(),
                compressed_size: 16,
                unpacked_size: 32,
                capabilities: Vec::new(),
                permissions: PluginPermissions::default(),
                operator_descriptors_digest: digest.clone(),
            }],
            permissions_hash: PluginPermissions::default()
                .normalized_hash()
                .expect("default grants digest"),
            operator_descriptors_digest: digest,
            operator_kinds: Vec::new(),
        }
    }

    #[tokio::test]
    async fn the_cli_resolves_packages_with_the_published_compatibility_ranges() {
        // Arrange
        let catalog: Value = serde_json::from_str(include_str!(
            "../../../../plugins/manager/publication-catalog.json"
        ))
        .expect("publication catalog");
        let range = |field: &str| catalog[field].as_str().expect("range").to_owned();
        let mut entry = consent_test_entry("demo.connector");
        entry.engine_compatibility = range("engineCompatibility");
        entry.protocol_compatibility = range("protocolCompatibility");
        entry.metadata.contract_compatibility = range("contractCompatibility");
        entry.metadata.abi_compatibility = range("abiCompatibility");
        let index = Arc::unwrap_or_clone(verified_test_index(vec![entry]));
        let consent_store = PluginConsentStore::new(EnvTempDir().join(format!(
            "flektor-component-ranges-{}-{}",
            ProcessId(),
            uuid::Uuid::new_v4()
        )));

        // Act
        let resolution = ComponentCommands::resolve(
            &consent_test_project(),
            &["x86_64-unknown-linux-gnu".to_owned()],
            vec![index],
            &consent_store,
        )
        .await
        .expect("resolve with the published ranges");

        // Assert
        assert_eq!(resolution.consent_requests.len(), 1);
    }

    fn consent_test_project() -> ComponentProject {
        ComponentProject::parse_json(
            r#"{
                "schemaVersion": 1,
                "runtime": {"version": "1.0.0", "profile": "runtime"},
                "packages": [{"id": "demo.connector", "version": "1.0.0"}],
                "executionPolicy": "trusted-native",
                "permissions": {}
            }"#,
        )
        .expect("valid test project")
    }

    fn consent_artifact_spec() -> ComponentArtifactSpec {
        let entry = consent_test_entry("demo.connector");
        let index = verified_test_index(vec![entry.clone()]);
        let permissions = serde_json::json!({
            "executionPolicy": "trusted-native",
            "packageId": "demo.connector",
            "permissions": {
                "environment": [],
                "filesystemRead": [],
                "filesystemWrite": [],
                "network": [],
                "secrets": [],
                "subprocess": false
            },
            "target": "x86_64-unknown-linux-gnu"
        });
        let grants_digest = format!(
            "sha256:{}",
            hex::encode(Sha256::digest(
                serde_json::to_vec(&permissions).expect("serialize test grants")
            ))
        );
        let artifact = &entry.artifacts[0];
        let artifact_name = artifact.asset_name.clone();
        let download_url = artifact.download_url.clone();
        let archive_digest = artifact.sha256.clone();
        let entrypoint = artifact.executable_path.clone();
        let entrypoint_digest = artifact.executable_sha256.clone();
        let descriptor_digest = artifact.operator_descriptors_digest.clone();
        let artifact_bytes = artifact.compressed_size;
        let capabilities = artifact.capabilities.clone();
        ComponentArtifactSpec {
            package: ComponentLockPackage {
                id: entry.package_id.clone(),
                registry: "official".into(),
                version: entry.version.clone(),
                target: "x86_64-unknown-linux-gnu".into(),
                mode: LockedArtifactMode::Native,
                url: download_url.clone(),
                bytes: artifact_bytes,
                archive_sha256: archive_digest,
                entrypoint,
                entrypoint_sha256: entrypoint_digest,
                descriptor_digest,
                dependencies: Vec::new(),
                signed_metadata: ComponentSignedMetadata {
                    key_id: index.signed_by().into(),
                    payload_digest: index.payload_digest().into(),
                    signature: STANDARD.encode(index.signature_bytes()),
                },
                sequence: index.index().sequence,
                grants_digest,
                consent_ref: "test-consent".into(),
                provider_authorities: capabilities,
                adapter_descriptor: None,
            },
            index,
            asset_name: artifact_name,
            urls: vec![download_url],
            allowed_origins: BTreeSet::from(["https://packages.example".into()]),
        }
    }

    struct ConsentRun {
        outcome: Result<(), OperationError>,
        messages: String,
        recorded: bool,
    }

    async fn approve_consent(
        target: &str,
        interactive: bool,
        answer: &str,
        accepted_grants: &[&str],
    ) -> ConsentRun {
        let project = consent_test_project();
        let mut spec = consent_artifact_spec();
        spec.package.target = target.into();
        let directory = EnvTempDir().join(format!(
            "flektor-component-consent-{}-{}",
            ProcessId(),
            uuid::Uuid::new_v4()
        ));
        fs::create_dir_all(&directory).expect("create consent store directory");
        let consent_store = PluginConsentStore::new(&directory);
        let requests = ComponentCommands::locked_consent_requests(
            &project,
            SliceFromRef(&spec),
            consent_store.clone(),
        )
        .await
        .expect("missing approvals");
        let accepted_grants = accepted_grants
            .iter()
            .map(|hash| match *hash {
                "exact" => spec.package.grants_digest.clone(),
                other => other.to_owned(),
            })
            .collect::<Vec<_>>();
        let (mut out, mut messages) = (Vec::new(), Vec::new());
        let mut input = answer.as_bytes();
        let terminal = Terminal {
            interactive,
            ..Terminal::piped()
        };
        let mut console = Console::new(terminal, &mut out, &mut messages, &mut input);
        let outcome = ComponentCommands::approve_consents(
            &mut console,
            &requests,
            &accepted_grants,
            consent_store.clone(),
        )
        .await;
        let remaining =
            ComponentCommands::locked_consent_requests(&project, &[spec], consent_store)
                .await
                .expect("remaining approvals");
        fs::remove_dir_all(directory).expect("remove consent store directory");
        assert_eq!(requests.len(), 1);
        ConsentRun {
            outcome,
            messages: String::from_utf8(messages).expect("text"),
            recorded: remaining.is_empty(),
        }
    }

    const FOREIGN_TARGET: &str = if cfg!(target_os = "macos") {
        "x86_64-pc-windows-msvc"
    } else {
        "aarch64-apple-darwin"
    };

    #[test]
    fn missing_permissions_are_written_as_the_project_declares_them() {
        // Arrange
        let missing = PluginPermissions {
            network: vec!["host-mediated:network.egress".into()],
            subprocess: true,
            ..PluginPermissions::default()
        };

        // Act
        let error = ComponentCommands::resolve_error(ComponentResolveError::MissingPermissions {
            package_id: "demo.connector".into(),
            target: FOREIGN_TARGET.into(),
            missing: Box::new(missing),
        });

        // Assert
        assert_eq!(error.code(), "COMPONENT_PERMISSIONS_MISSING");
        assert_eq!(
            error.to_string(),
            "component demo.connector needs permissions that the project does not grant"
        );
        assert_eq!(
            error.hint().as_deref(),
            Some(
                r#"Add them to "permissions" in the project file: {"network":["host-mediated:network.egress"],"subprocess":true}"#
            )
        );
    }

    #[tokio::test]
    async fn the_exact_grants_hash_approves_a_component_without_a_terminal() {
        // Act
        let exact = approve_consent(FOREIGN_TARGET, false, "", &["exact"]).await;
        let other = approve_consent(FOREIGN_TARGET, false, "", &["sha256:other"]).await;

        // Assert
        assert!(exact.outcome.is_ok() && exact.recorded);
        assert!(!other.recorded);
        let error = other.outcome.expect_err("another hash approves nothing");
        assert_eq!(error.code(), "COMPONENT_CONSENT_REQUIRED");
        assert!(
            error
                .hint()
                .is_some_and(|hint| hint.contains("--accept-grants-hash sha256:"))
        );
        assert!(other.messages.contains("Component: demo.connector@"));
    }

    #[tokio::test]
    async fn a_person_accepts_or_declines_a_component_in_the_terminal() {
        // Act
        let accepted = approve_consent(FOREIGN_TARGET, true, "y\n", &[]).await;
        let declined = approve_consent(FOREIGN_TARGET, true, "\n", &[]).await;

        // Assert
        assert!(accepted.outcome.is_ok() && accepted.recorded);
        assert!(matches!(declined.outcome, Err(OperationError::Declined)));
        assert!(!declined.recorded);
    }

    #[cfg(any(target_os = "macos", target_os = "windows"))]
    #[tokio::test]
    async fn a_host_without_isolation_needs_the_interactive_acknowledgement() {
        // Arrange
        let target = if cfg!(target_os = "macos") {
            "aarch64-apple-darwin"
        } else {
            "x86_64-pc-windows-msvc"
        };

        // Act
        let by_hash = approve_consent(target, false, "", &["exact"]).await;
        let by_person = approve_consent(target, true, "y\n", &["exact"]).await;

        // Assert
        assert!(!by_hash.recorded);
        assert!(matches!(
            by_hash.outcome,
            Err(OperationError::ComponentConsentRequired {
                needs_terminal: true,
                ..
            })
        ));
        assert!(by_person.outcome.is_ok() && by_person.recorded);
        assert!(
            by_person
                .messages
                .contains("no resource or filesystem isolation")
        );
    }

    fn artifact_spec(package_id: &str, index: Arc<VerifiedPluginIndex>) -> ComponentArtifactSpec {
        ComponentArtifactSpec {
            package: ComponentLockPackage {
                id: package_id.into(),
                registry: "official".into(),
                version: "1.0.0".into(),
                target: "x86_64-unknown-linux-gnu".into(),
                mode: LockedArtifactMode::Native,
                url: "https://packages.example/shared.tar.zst".into(),
                bytes: 4,
                archive_sha256: format!("sha256:{}", "a".repeat(64)),
                entrypoint: "bin/operator".into(),
                entrypoint_sha256: format!("sha256:{}", "b".repeat(64)),
                descriptor_digest: format!("sha256:{}", "c".repeat(64)),
                dependencies: Vec::new(),
                signed_metadata: ComponentSignedMetadata {
                    key_id: "test-root".into(),
                    payload_digest: index.payload_digest().into(),
                    signature: String::new(),
                },
                sequence: index.index().sequence,
                grants_digest: format!("sha256:{}", "d".repeat(64)),
                consent_ref: "test-consent".into(),
                provider_authorities: Vec::new(),
                adapter_descriptor: None,
            },
            index,
            asset_name: "shared.tar.zst".into(),
            urls: vec!["https://packages.example/shared.tar.zst".into()],
            allowed_origins: BTreeSet::from(["https://packages.example".into()]),
        }
    }

    async fn fixture_listener() -> Option<TcpListener> {
        match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => Some(listener),
            Err(error) if error.kind() == ErrorKind::PermissionDenied => {
                eprintln!("loopback fixture skipped: this environment denies local socket binding");
                None
            }
            Err(error) => panic!("fixture listener failed: {error}"),
        }
    }

    async fn serve_responses(responses: Vec<&'static str>) -> Option<(String, JoinHandle<()>)> {
        let listener = fixture_listener().await?;
        let port = listener.local_addr().expect("fixture address").port();
        let server = tokio::spawn(async move {
            for response in responses {
                let (mut stream, _) = listener.accept().await.expect("accept fixture request");
                let mut request = [0; 4096];
                let _ = stream.read(&mut request).await.expect("read request");
                stream
                    .write_all(response.as_bytes())
                    .await
                    .expect("write fixture response");
            }
        });
        Some((format!("http://127.0.0.1:{port}/index.json"), server))
    }

    /// Serves signed index pairs by origin name: `/<name>/index.json` and its `.sig`.
    async fn serve_indexes(pairs: Vec<(&'static str, Vec<u8>, Vec<u8>)>) -> Option<String> {
        let listener = fixture_listener().await?;
        let port = listener.local_addr().expect("fixture address").port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0; 4096];
                let length = stream.read(&mut request).await.expect("read request");
                let request = String::from_utf8_lossy(&request[..length]).into_owned();
                let path = request.split_whitespace().nth(1).unwrap_or_default();
                let body = pairs.iter().find_map(|(name, index, signature)| {
                    if path == format!("/{name}/index.json") {
                        Some(index)
                    } else if path == format!("/{name}/index.json.sig") {
                        Some(signature)
                    } else {
                        None
                    }
                });
                let (status, body) = match body {
                    Some(body) => ("200 OK", body.as_slice()),
                    None => ("404 Not Found", b"missing".as_slice()),
                };
                let head = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(head.as_bytes()).await.expect("write head");
                stream.write_all(body).await.expect("write body");
            }
        });
        Some(format!("http://127.0.0.1:{port}"))
    }

    const SELECTION_REGISTRY: &str = "selection-fixture";

    fn signed_index(
        key: &SignatureEd25519KeyPair,
        sequence: u64,
        valid_for: ChronoDuration,
    ) -> (Vec<u8>, Vec<u8>) {
        let expires_at = Utc::now() + valid_for;
        let mut index = PluginIndex::for_registry(
            SELECTION_REGISTRY,
            "v1.0.0",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            expires_at - ChronoDuration::days(30),
            expires_at,
            Vec::new(),
        )
        .expect("valid index");
        index.sequence = sequence;
        let bytes = serde_json::to_vec(&index).expect("serialize index");
        let signature = key.sign(&bytes).as_ref().to_vec();
        (bytes, signature)
    }

    #[tokio::test]
    async fn index_selection_skips_stale_sources_and_stops_on_integrity_failures() {
        // Arrange
        let pkcs8 = SignatureEd25519KeyPair::generate_pkcs8(&RandSystemRandom::new())
            .expect("generated signing key");
        let key = SignatureEd25519KeyPair::from_pkcs8(pkcs8.as_ref()).expect("signing key");
        let month = ChronoDuration::days(29);
        let (current, current_signature) = signed_index(&key, 7, month);
        let (conflict, conflict_signature) =
            signed_index(&key, 7, month - ChronoDuration::hours(1));
        let (older, older_signature) = signed_index(&key, 6, month);
        let (expired, expired_signature) = signed_index(&key, 5, ChronoDuration::hours(-1));
        let Some(base) = serve_indexes(vec![
            ("current", current.clone(), current_signature),
            ("conflict", conflict, conflict_signature),
            ("older", older, older_signature),
            ("expired", expired, expired_signature),
            ("forged", current, vec![0; 64]),
        ])
        .await
        else {
            return;
        };
        let cache = EnvTempDir().join(format!("flektor-index-selection-{}", ProcessId()));
        let network = fixture_network();
        let select = async |names: &[&str]| {
            let source = ComponentRegistrySource {
                id: SELECTION_REGISTRY.into(),
                index_urls: names
                    .iter()
                    .map(|name| format!("{base}/{name}/index.json"))
                    .collect(),
                roots: vec![TrustRoot {
                    id: "selection-root".into(),
                    public_key: key.public_key().as_ref().to_vec(),
                    status: RootStatus::Active,
                    not_after: None,
                }],
            };
            ComponentCommands::accept_current_index(
                &network,
                source,
                &BTreeSet::from([base.clone()]),
                &cache,
            )
            .await
            .map(|verified| verified.index().sequence)
        };

        // Act
        let only_expired = select(&["expired"]).await;
        let after_expired = select(&["missing", "expired", "current"]).await;
        let only_older = select(&["older"]).await;
        let after_older = select(&["older", "current"]).await;
        let after_forged = select(&["forged", "current"]).await;
        let after_conflict = select(&["conflict", "current"]).await;
        let only_missing = select(&["missing"]).await;
        let removed = fs::remove_dir_all(&cache);

        // Assert
        assert!(matches!(only_expired, Err(OperationError::ComponentTrust)));
        assert_eq!(after_expired.expect("skip the expired source"), 7);
        assert!(matches!(only_older, Err(OperationError::ComponentTrust)));
        assert_eq!(after_older.expect("skip the older source"), 7);
        assert!(matches!(after_forged, Err(OperationError::ComponentTrust)));
        assert!(matches!(
            after_conflict,
            Err(OperationError::ComponentTrust)
        ));
        assert!(matches!(
            only_missing,
            Err(OperationError::ComponentInvalid)
        ));
        assert!(removed.is_ok());
    }

    #[test]
    fn official_index_prefers_the_renewed_generation_over_the_release_snapshot() {
        // Arrange
        let hosts = DEFAULT_INDEX_URLS.map(|url| {
            Url::parse(url)
                .expect("default index URL")
                .host_str()
                .map(str::to_owned)
        });

        // Act
        let order = hosts.each_ref().map(Option::as_deref);

        // Assert
        assert_eq!(order, [Some("flektor-io.github.io"), Some("github.com")]);
    }

    #[test]
    fn registry_sources_require_https_without_credentials_or_query_data() {
        // Arrange
        let accepted = "https://registry.example/index.json";
        let rejected = [
            "http://registry.example/index.json",
            "https://user:secret@registry.example/index.json",
            "https://registry.example/index.json?token=secret",
            "https://registry.example/index.json#fragment",
        ];

        // Act
        let accepted_result = ComponentRegistrySource::validate_https_url(accepted);
        let rejected_results = rejected
            .iter()
            .map(|address| ComponentRegistrySource::validate_https_url(address))
            .collect::<Vec<_>>();

        // Assert
        assert!(accepted_result.is_ok());
        assert!(rejected_results.iter().all(Result::is_err));
    }

    #[test]
    fn redirects_are_limited_to_signed_or_known_release_asset_origins() {
        // Arrange
        let registry = Url::parse("https://registry.example/index.json").expect("registry URL");
        let trusted =
            Url::parse("https://registry.example/packages/item.tar.zst").expect("trusted URL");
        let untrusted =
            Url::parse("https://other.example/packages/item.tar.zst").expect("untrusted URL");
        let allowed = ComponentNetwork::origins(&[
            "https://registry.example/index.json".into(),
            "https://mirror.example/index.json".into(),
        ])
        .expect("trusted origins");
        let release =
            Url::parse("https://github.com/flektor-io/flektor/releases/download/v1/index.json")
                .expect("release URL");
        let latest_release =
            Url::parse("https://github.com/flektor-io/flektor/releases/latest/download/index.json")
                .expect("latest release URL");
        let release_asset = Url::parse("https://release-assets.githubusercontent.com/asset")
            .expect("release asset URL");
        let signed_redirect =
            Url::parse("https://registry.example/package?token=redacted").expect("redirect URL");

        // Act
        let trusted_allowed = ComponentNetwork::origin_allowed(&registry, &trusted, &allowed);
        let untrusted_allowed = ComponentNetwork::origin_allowed(&registry, &untrusted, &allowed);
        let release_allowed = ComponentNetwork::origin_allowed(&release, &release_asset, &allowed);
        let latest_release_allowed =
            ComponentNetwork::origin_allowed(&latest_release, &release_asset, &allowed);
        let signed_redirect_valid =
            fixture_network().validate_transport_url(&signed_redirect, true);

        // Assert
        assert!(trusted_allowed);
        assert!(!untrusted_allowed);
        assert!(release_allowed);
        assert!(latest_release_allowed);
        assert!(signed_redirect_valid.is_ok());
    }

    #[tokio::test]
    async fn local_fixture_download_rejects_content_larger_than_its_signed_limit() {
        // Arrange
        let response = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata";
        let Some((url, server)) = serve_responses(vec![response]).await else {
            return;
        };
        let origin = Url::parse(&url)
            .expect("fixture URL")
            .origin()
            .ascii_serialization();
        let allowed = BTreeSet::from([origin]);

        // Act
        let result = fixture_network().fetch(&url, &allowed, 3).await;
        server.await.expect("fixture server");

        // Assert
        assert!(matches!(result, Err(OperationError::ComponentUnavailable)));
    }

    #[tokio::test]
    async fn local_fixture_download_enforces_the_request_timeout() {
        // Arrange
        let Some(listener) = fixture_listener().await else {
            return;
        };
        let port = listener.local_addr().expect("fixture address").port();
        let (accepted_sender, accepted_receiver) = oneshot::channel();
        let (release_sender, release_receiver) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept fixture request");
            let mut request = [0; 4096];
            let _ = stream
                .read(&mut request)
                .await
                .expect("read fixture request");
            let _ = accepted_sender.send(());
            let _ = release_receiver.await;
        });
        let url = format!("http://127.0.0.1:{port}/index.json");
        let allowed = BTreeSet::from([format!("http://127.0.0.1:{port}")]);

        // Act
        let result = fixture_network_with_timeout(Duration::from_millis(50))
            .fetch(&url, &allowed, 4)
            .await;
        accepted_receiver.await.expect("request reached fixture");
        let _ = release_sender.send(());
        server.await.expect("fixture server");

        // Assert
        assert!(matches!(result, Err(OperationError::ComponentUnavailable)));
    }

    #[tokio::test]
    async fn local_fixture_download_follows_only_an_approved_redirect_origin() {
        // Arrange
        let responses = vec![
            "HTTP/1.1 302 Found\r\nLocation: /package?sig=opaque\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata",
        ];
        let Some((url, server)) = serve_responses(responses).await else {
            return;
        };
        let origin = Url::parse(&url)
            .expect("fixture URL")
            .origin()
            .ascii_serialization();
        let allowed = BTreeSet::from([origin]);

        // Act
        let result = fixture_network().fetch(&url, &allowed, 4).await;
        server.await.expect("fixture server");

        // Assert
        assert_eq!(result.expect("redirected package bytes"), b"data");
    }

    #[tokio::test]
    async fn local_fixture_download_rejects_an_unapproved_redirect_before_connecting() {
        // Arrange
        let response = "HTTP/1.1 302 Found\r\nLocation: https://untrusted.invalid/package\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let Some((url, server)) = serve_responses(vec![response]).await else {
            return;
        };
        let origin = Url::parse(&url)
            .expect("fixture URL")
            .origin()
            .ascii_serialization();
        let allowed = BTreeSet::from([origin]);

        // Act
        let result = fixture_network().fetch(&url, &allowed, 4).await;
        server.await.expect("fixture server");

        // Assert
        assert!(matches!(result, Err(OperationError::ComponentUnavailable)));
    }

    #[tokio::test]
    async fn cancelling_a_local_fixture_download_drops_the_in_flight_request() {
        // Arrange
        let Some(listener) = fixture_listener().await else {
            return;
        };
        let port = listener.local_addr().expect("fixture address").port();
        let (accepted_sender, accepted_receiver) = oneshot::channel();
        let (release_sender, release_receiver) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept fixture request");
            let mut request = [0; 4096];
            let _ = stream.read(&mut request).await.expect("read request");
            let _ = accepted_sender.send(());
            let _ = release_receiver.await;
        });
        let url = format!("http://127.0.0.1:{port}/index.json");
        let allowed = BTreeSet::from([format!("http://127.0.0.1:{port}")]);
        let network = fixture_network();

        // Act
        let request = tokio::spawn(async move { network.fetch(&url, &allowed, 4).await });
        accepted_receiver.await.expect("request reached fixture");
        request.abort();
        let result = request.await;
        let _ = release_sender.send(());
        server.await.expect("fixture server");

        // Assert
        assert!(result.expect_err("cancelled task").is_cancelled());
    }

    #[test]
    fn identical_locked_artifacts_share_one_bounded_download_group() {
        // Arrange
        let index = verified_test_index(Vec::new());
        let specs = vec![
            artifact_spec("demo.connector-a", Arc::clone(&index)),
            artifact_spec("demo.connector-b", index),
        ];

        // Act
        let groups = ComponentCommands::group_artifacts(specs).expect("artifact groups");

        // Assert
        assert_eq!(groups.len(), 1);
        let group = groups.values().next().expect("shared artifact group");
        assert_eq!(group.specs.len(), 2);
        assert_eq!(group.urls.len(), 1);
    }

    #[test]
    fn components_prepare_is_a_local_command_with_explicit_targets_and_output() {
        // Arrange
        let arguments = [
            "flektorctl",
            "components",
            "prepare",
            "--project-file",
            "flektor.json",
            "--target",
            "x86_64-unknown-linux-gnu",
            "--bundle",
            "bundle",
        ];

        // Act
        let parsed = Cli::try_parse_from(arguments);

        // Assert
        assert!(matches!(
            parsed.map(|cli| cli.command),
            Ok(CliCommand::Components { .. })
        ));
    }

    #[test]
    fn component_failures_preserve_missing_trust_and_compatibility_categories() {
        // Arrange
        let missing = ComponentCommands::cache_error(ComponentCacheError::Missing);
        let revoked = ComponentCommands::plugin_error(PluginError::RootRevoked);
        let unsupported = ComponentCommands::plugin_error(PluginError::UnsupportedTarget {
            package_id: "demo.connector".into(),
            target_triple: "wasm32-wasi".into(),
        });

        // Act
        let codes = [
            missing.exit_code(),
            revoked.exit_code(),
            unsupported.exit_code(),
        ];

        // Assert
        assert!(matches!(&missing, OperationError::ComponentUnavailable));
        assert!(matches!(&revoked, OperationError::ComponentTrust));
        assert!(matches!(
            &unsupported,
            OperationError::ComponentIncompatible
        ));
        assert_eq!(
            codes,
            [
                CliExitCode::Unavailable,
                CliExitCode::Conflict,
                CliExitCode::Usage
            ]
        );
    }
}
