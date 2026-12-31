//! The one resolver of the Host secret references.
//!
//! A reference selects its source by scheme: `env:NAME` reads the environment, and `file:name` and
//! `vault:path#field` read an asynchronous [`SecretProvider`]. A reference without a scheme names an
//! environment variable.
//!
//! [`SecretHandleResolver`] is synchronous, so an asynchronous reference is resolved by
//! [`CompositeSecretResolver::prepare`] before an adapter connects and is kept fresh by
//! [`SecretRefreshResource`]. Neither a reference target nor a value reaches an error or a log.

use std::collections::BTreeMap;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{ResourceLifecycle, SecretError, SecretProvider, SecretString};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval};

/// The schemes that an asynchronous provider can serve.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum SecretScheme {
    File,
    Vault,
}

impl SecretScheme {
    const ALL: [Self; 2] = [Self::File, Self::Vault];

    fn prefix(self) -> &'static str {
        match self {
            Self::File => "file:",
            Self::Vault => "vault:",
        }
    }

    /// Returns the scheme of an asynchronous reference and the name that its provider reads.
    pub fn split(reference: &str) -> Option<(Self, &str)> {
        Self::ALL.into_iter().find_map(|scheme| {
            reference
                .strip_prefix(scheme.prefix())
                .map(|name| (scheme, name))
        })
    }
}

/// Resolves environment references directly and asynchronous references from prepared values.
#[derive(Default)]
pub struct CompositeSecretResolver {
    environment: Option<Arc<dyn SecretHandleResolver>>,
    providers: BTreeMap<SecretScheme, Arc<dyn SecretProvider>>,
    prepared: RwLock<BTreeMap<String, PreparedSecret>>,
}

/// The last value of one asynchronous reference. It has no value after it became unusable.
struct PreparedSecret {
    value: Option<SecretString>,
    fetched_at: Instant,
}

impl CompositeSecretResolver {
    /// How long a value survives while its source cannot be reached.
    const MAX_STALENESS: Duration = Duration::from_secs(300);

    /// Creates a resolver without sources. Every reference fails until a source is added.
    pub fn new() -> Self {
        Self::default()
    }

    /// Serves `env:` references, and references without a scheme, with `environment`.
    #[must_use]
    pub fn with_environment(mut self, environment: Arc<dyn SecretHandleResolver>) -> Self {
        self.environment = Some(environment);
        self
    }

    /// Serves the references of `scheme` with `provider`.
    #[must_use]
    pub fn with_provider(
        mut self,
        scheme: SecretScheme,
        provider: Arc<dyn SecretProvider>,
    ) -> Self {
        self.providers.insert(scheme, provider);
        self
    }

    /// Reports whether a source can serve the reference.
    pub fn serves(&self, reference: &str) -> bool {
        match SecretScheme::split(reference) {
            Some((scheme, _)) => self.providers.contains_key(&scheme),
            None => self.environment.is_some(),
        }
    }

    /// Resolves the asynchronous references so that the synchronous trait can serve them.
    pub async fn prepare<'a>(
        &self,
        references: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), SecretError> {
        for reference in references {
            if SecretScheme::split(reference).is_some() {
                let value = self.fetch(reference).await?;
                self.store(reference.to_owned(), value);
            }
        }
        Ok(())
    }

    /// Resolves every prepared reference again.
    ///
    /// A source that cannot be reached leaves the previous value in place for at most five
    /// minutes. A denied or missing secret drops the value at once.
    pub async fn refresh(&self) -> Result<(), SecretError> {
        let references: Vec<String> = self
            .prepared
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        let mut outcome = Ok(());
        for reference in references {
            match self.fetch(&reference).await {
                Ok(value) => self.store(reference, value),
                Err(error) => {
                    self.expire(&reference, &error);
                    outcome = Err(error);
                }
            }
        }
        outcome
    }

    /// Reports whether any reference needs a refresh.
    pub fn has_prepared_references(&self) -> bool {
        !self
            .prepared
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    async fn fetch(&self, reference: &str) -> Result<SecretString, SecretError> {
        let (scheme, name) = SecretScheme::split(reference)
            .ok_or_else(|| SecretError::InvalidFormat("secret scheme is not supported".into()))?;
        let provider = self
            .providers
            .get(&scheme)
            .ok_or_else(|| SecretError::Provider("secret source is not configured".into()))?;
        provider.resolve(name).await
    }

    fn store(&self, reference: String, value: SecretString) {
        self.prepared
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                reference,
                PreparedSecret {
                    value: Some(value),
                    fetched_at: Instant::now(),
                },
            );
    }

    fn expire(&self, reference: &str, error: &SecretError) {
        let mut prepared = self
            .prepared
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(secret) = prepared.get_mut(reference)
            && (matches!(error, SecretError::Denied | SecretError::NotFound(_))
                || secret.fetched_at.elapsed() >= Self::MAX_STALENESS)
        {
            secret.value = None;
        }
    }

    fn prepared_value(&self, reference: &str) -> Result<Vec<u8>, OperatorError> {
        self.prepared
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(reference)
            .and_then(|secret| secret.value.as_ref())
            // The neutral resolver transfers ownership of secret bytes to the selected provider.
            .map(|value| value.expose().as_bytes().to_vec())
            .ok_or_else(Self::unauthorized)
    }

    fn unauthorized() -> OperatorError {
        OperatorError::capability_unauthorized("secret handle")
    }
}

impl SecretHandleResolver for CompositeSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if SecretScheme::split(handle).is_some() {
            return self.prepared_value(handle);
        }
        self.environment
            .as_ref()
            .ok_or_else(Self::unauthorized)?
            .resolve(handle)
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        // Organization allowlists cover environment references only, so other schemes fail closed.
        if SecretScheme::split(handle).is_some() {
            return Err(Self::unauthorized());
        }
        self.environment
            .as_ref()
            .ok_or_else(Self::unauthorized)?
            .resolve_for_organization(organization, handle)
    }
}

#[async_trait]
impl SecretProvider for CompositeSecretResolver {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        if SecretScheme::split(name).is_some() {
            return self.fetch(name).await;
        }
        let bytes = SecretHandleResolver::resolve(self, name)
            .map_err(|_| SecretError::Provider("secret is unavailable".into()))?;
        String::from_utf8(bytes)
            .map(SecretString::new)
            .map_err(|_| SecretError::InvalidFormat("secret is not UTF-8".into()))
    }
}

impl Debug for CompositeSecretResolver {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("CompositeSecretResolver")
            .field("environment", &self.environment.is_some())
            .field("schemes", &self.providers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

/// Keeps the prepared references current and reports the Host not ready when that fails.
pub struct SecretRefreshResource {
    resolver: Arc<CompositeSecretResolver>,
    period: Duration,
    healthy: Arc<AtomicBool>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl SecretRefreshResource {
    const PERIOD: Duration = Duration::from_secs(30);

    /// Creates the refresh of a resolver that has prepared references.
    pub fn for_resolver(resolver: &Arc<CompositeSecretResolver>) -> Option<Self> {
        resolver
            .has_prepared_references()
            .then(|| Self::new(Arc::clone(resolver), Self::PERIOD))
    }

    /// Creates the resource. The refresh begins when the Host starts it.
    pub fn new(resolver: Arc<CompositeSecretResolver>, period: Duration) -> Self {
        Self {
            resolver,
            period: period.max(Duration::from_secs(1)),
            healthy: Arc::new(AtomicBool::new(true)),
            task: Mutex::new(None),
        }
    }

    fn stop(&self) {
        if let Some(task) = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            task.abort();
        }
    }
}

#[async_trait]
impl ResourceLifecycle for SecretRefreshResource {
    fn start(&self) -> Result<(), CoreError> {
        let runtime = Handle::try_current().map_err(|_| CoreError::CapabilityUnavailable {
            capability: "secret refresh runtime".into(),
        })?;
        let resolver = Arc::clone(&self.resolver);
        let healthy = Arc::clone(&self.healthy);
        let period = self.period;
        let task = runtime.spawn(async move {
            let mut ticks = interval(period);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            ticks.tick().await;
            loop {
                ticks.tick().await;
                healthy.store(resolver.refresh().await.is_ok(), Ordering::Release);
            }
        });
        self.stop();
        *self.task.lock().unwrap_or_else(PoisonError::into_inner) = Some(task);
        Ok(())
    }

    fn name(&self) -> &str {
        "secret-refresh"
    }

    fn quiesce(&self) {
        self.stop();
    }

    async fn health(&self) -> Result<(), CoreError> {
        if self.healthy.load(Ordering::Acquire) {
            return Ok(());
        }
        Err(CoreError::Store {
            reason: "secret refresh failed".into(),
        })
    }
}

impl Drop for SecretRefreshResource {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests;
