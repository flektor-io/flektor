use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout_at as TimeTimeoutAt;

use crate::domain::runtime::RequestFingerprint;
use crate::domain::workflow::{
    DefinitionArtifact, DefinitionDigest, DefinitionProvenance, DefinitionSignature,
};
use crate::domain::workflow::{RemoteCanonicalizer, RemoteResolutionContext, RemoteResolverPort};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteReferenceType {
    Git,
    Oci,
    Http,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteReference {
    pub reference_type: RemoteReferenceType,
    pub source_ref: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub parameters: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_digest: Option<DefinitionDigest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<String>,
}

impl RemoteReference {
    pub fn validate(&self) -> Result<(), RemoteResolveError> {
        if self.source_ref.trim().is_empty()
            || safe_source_ref(&self.source_ref).is_none()
            || self
                .entrypoint
                .as_ref()
                .is_some_and(|value| value.trim().is_empty())
            || self.parameters.keys().any(|key| key.trim().is_empty())
        {
            return Err(RemoteResolveError::InvalidContent);
        }
        Ok(())
    }

    pub fn sanitized(&self) -> Result<Self, RemoteResolveError> {
        self.validate()?;
        let mut sanitized = self.clone();
        sanitized.source_ref =
            safe_source_ref(&self.source_ref).ok_or(RemoteResolveError::Unauthorized)?;
        Ok(sanitized)
    }

    pub fn is_immutable(&self) -> bool {
        self.expected_digest.is_some()
            || self
                .revision_hint
                .as_deref()
                .is_some_and(is_immutable_revision)
            || self
                .source_ref
                .rsplit_once('@')
                .is_some_and(|(_, revision)| is_immutable_revision(revision))
    }
}

fn is_immutable_revision(revision: &str) -> bool {
    (revision.len() == 40 && revision.bytes().all(|byte| byte.is_ascii_hexdigit()))
        || revision.strip_prefix("sha256:").is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        })
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedRemote {
    pub bytes: Vec<u8>,
    pub immutable_reference: String,
    pub resolved_revision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolver: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<DefinitionSignature>,
}

impl ResolvedRemote {
    pub fn artifact(&self, imported_by: impl Into<String>) -> DefinitionArtifact {
        let mut artifact = DefinitionArtifact::stage(
            self.bytes.clone(),
            DefinitionProvenance {
                source: "remote".into(),
                source_ref: self.source_ref.as_deref().and_then(safe_source_ref),
                immutable_reference: safe_source_ref(&self.immutable_reference),
                resolved_revision: Some(self.resolved_revision.clone()),
                entrypoint: self.entrypoint.clone(),
                resolver: self.resolver.clone(),
                imported_by: Some(imported_by.into()),
            },
        );
        artifact.signature.clone_from(&self.signature);
        artifact
    }
}

#[cfg(feature = "remote-url")]
fn safe_source_ref(source_ref: &str) -> Option<String> {
    let Ok(mut url) = url::Url::parse(source_ref) else {
        return Some(source_ref.to_owned());
    };
    if !url.username().is_empty() || url.password().is_some() {
        return None;
    }
    url.set_query(None);
    url.set_fragment(None);
    Some(url.to_string())
}

#[cfg(not(feature = "remote-url"))]
fn safe_source_ref(source_ref: &str) -> Option<String> {
    (!source_ref.contains("://")).then(|| source_ref.to_owned())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum RemoteResolveError {
    #[error("remote reference was not found")]
    NotFound,
    #[error("remote reference is unauthorized")]
    Unauthorized,
    #[error("remote content is invalid")]
    InvalidContent,
    #[error("remote content digest mismatched")]
    DigestMismatch,
    #[error("remote network failure (retryable: {retryable})")]
    Network { retryable: bool },
    #[error("remote resolution timed out")]
    Timeout,
    #[error("remote resolution was cancelled")]
    Cancelled,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteCacheMode {
    #[default]
    Auto,
    Always,
    Never,
}

impl RemoteResolveError {
    pub fn retryable(self) -> bool {
        matches!(self, Self::Network { retryable: true } | Self::Timeout)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteRetryPolicy {
    #[serde(default = "default_retry_attempts")]
    pub max_attempts: u8,
    #[serde(default)]
    pub initial_backoff_ms: u64,
    #[serde(default = "default_retry_backoff_ms")]
    pub max_backoff_ms: u64,
}

const fn default_retry_attempts() -> u8 {
    1
}

const fn default_retry_backoff_ms() -> u64 {
    5_000
}

impl Default for RemoteRetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: default_retry_attempts(),
            initial_backoff_ms: 0,
            max_backoff_ms: default_retry_backoff_ms(),
        }
    }
}

impl RemoteRetryPolicy {
    fn validate(&self) -> Result<(), RemoteResolveError> {
        if self.max_attempts == 0 || self.initial_backoff_ms > self.max_backoff_ms {
            return Err(RemoteResolveError::InvalidContent);
        }
        Ok(())
    }

    fn delay(&self, retry_index: u8) -> Duration {
        let multiplier = 1_u64
            .checked_shl(u32::from(retry_index))
            .unwrap_or(u64::MAX);
        let delay = self.initial_backoff_ms.saturating_mul(multiplier);
        Duration::from_millis(delay.min(self.max_backoff_ms))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteResolutionPolicy {
    #[serde(default = "default_cache_ttl_seconds")]
    pub mutable_cache_ttl_seconds: u64,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: usize,
    #[serde(default)]
    pub allowed_sources: Vec<String>,
    #[serde(default)]
    pub policy_identity: String,
    #[serde(default = "default_max_entries")]
    pub max_entries: usize,
    #[serde(default)]
    pub cache_mode: RemoteCacheMode,
    #[serde(default)]
    pub require_immutable: bool,
    #[serde(default)]
    pub retry: RemoteRetryPolicy,
}

const fn default_cache_ttl_seconds() -> u64 {
    60
}

const fn default_max_bytes() -> usize {
    16 * 1024 * 1024
}

const fn default_max_entries() -> usize {
    1024
}

impl Default for RemoteResolutionPolicy {
    fn default() -> Self {
        Self {
            mutable_cache_ttl_seconds: default_cache_ttl_seconds(),
            max_bytes: default_max_bytes(),
            allowed_sources: Vec::new(),
            policy_identity: String::new(),
            max_entries: default_max_entries(),
            cache_mode: RemoteCacheMode::Auto,
            require_immutable: false,
            retry: RemoteRetryPolicy::default(),
        }
    }
}

impl RemoteResolutionPolicy {
    fn validate(&self) -> Result<(), RemoteResolveError> {
        if self.max_bytes == 0
            || (self.cache_mode != RemoteCacheMode::Never && self.max_entries == 0)
        {
            return Err(RemoteResolveError::InvalidContent);
        }
        self.retry.validate()?;
        Ok(())
    }

    fn allows(&self, reference: &RemoteReference) -> bool {
        self.allowed_sources.is_empty()
            || self.allowed_sources.iter().any(|source| {
                reference.source_ref == *source
                    || reference
                        .source_ref
                        .strip_prefix(source)
                        .is_some_and(|suffix| source.ends_with('/') || suffix.starts_with('/'))
            })
    }

    fn cache_identity(&self) -> String {
        let mut allowed_sources = self.allowed_sources.clone();
        allowed_sources.sort();
        format!(
            "{}|ttl={}|max_bytes={}|allowed_sources={allowed_sources:?}|max_entries={}|cache_mode={:?}|require_immutable={}|retry_attempts={}|retry_initial_ms={}|retry_max_ms={}",
            self.policy_identity,
            self.mutable_cache_ttl_seconds,
            self.max_bytes,
            self.max_entries,
            self.cache_mode,
            self.require_immutable,
            self.retry.max_attempts,
            self.retry.initial_backoff_ms,
            self.retry.max_backoff_ms,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd)]
struct RemoteCacheKey {
    reference_type: RemoteReferenceTypeKey,
    source_ref: String,
    parameters: BTreeMap<String, String>,
    expected_digest: Option<DefinitionDigest>,
    revision_hint: Option<String>,
    entrypoint: Option<String>,
    policy_identity: String,
    canonicalized: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Ord, PartialOrd)]
enum RemoteReferenceTypeKey {
    Git,
    Oci,
    Http,
}

impl From<RemoteReferenceType> for RemoteReferenceTypeKey {
    fn from(value: RemoteReferenceType) -> Self {
        match value {
            RemoteReferenceType::Git => Self::Git,
            RemoteReferenceType::Oci => Self::Oci,
            RemoteReferenceType::Http => Self::Http,
        }
    }
}

#[derive(Clone, Debug)]
struct CacheEntry {
    resolved: ResolvedRemote,
    stored_at: Duration,
}

#[derive(Clone, Copy)]
struct RemoteResolutionInput<'input, 'context> {
    resolver: &'input dyn RemoteResolverPort,
    reference: &'input RemoteReference,
    policy: &'input RemoteResolutionPolicy,
    context: &'input RemoteResolutionContext<'context>,
    canonicalizer: Option<&'input RemoteCanonicalizer>,
}

pub trait RemoteResolutionClock: Send + Sync {
    fn now(&self) -> Duration;
}

impl<T> RemoteResolutionClock for Arc<T>
where
    T: RemoteResolutionClock + ?Sized,
{
    fn now(&self) -> Duration {
        self.as_ref().now()
    }
}

pub struct RemoteResolverCache<C> {
    clock: C,
    entries: Mutex<BTreeMap<RemoteCacheKey, CacheEntry>>,
    inflight: Mutex<BTreeMap<RemoteCacheKey, Arc<Semaphore>>>,
}

struct InFlightGuard<'a, C> {
    cache: &'a RemoteResolverCache<C>,
    key: RemoteCacheKey,
}

impl<C> Drop for InFlightGuard<'_, C> {
    fn drop(&mut self) {
        if let Some(signal) = self
            .cache
            .inflight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.key)
        {
            signal.close();
        }
    }
}

impl<C> RemoteResolverCache<C>
where
    C: RemoteResolutionClock,
{
    pub fn new(clock: C) -> Self {
        Self {
            clock,
            entries: Mutex::new(BTreeMap::new()),
            inflight: Mutex::new(BTreeMap::new()),
        }
    }

    fn key_with_canonicalization(
        reference: &RemoteReference,
        policy: &RemoteResolutionPolicy,
        canonicalized: bool,
    ) -> RemoteCacheKey {
        RemoteCacheKey {
            reference_type: reference.reference_type.into(),
            source_ref: reference.source_ref.clone(),
            parameters: reference.parameters.clone(),
            expected_digest: reference.expected_digest.clone(),
            revision_hint: reference.revision_hint.clone(),
            entrypoint: reference.entrypoint.clone(),
            policy_identity: policy.cache_identity(),
            canonicalized,
        }
    }

    pub async fn resolve(
        &self,
        resolver: &dyn RemoteResolverPort,
        reference: &RemoteReference,
        policy: &RemoteResolutionPolicy,
        fingerprint: Option<&RequestFingerprint>,
    ) -> Result<ResolvedRemote, RemoteResolveError> {
        self.resolve_with_context(
            resolver,
            reference,
            policy,
            &RemoteResolutionContext {
                fingerprint,
                deadline: None,
                credential_reference: None,
            },
        )
        .await
    }

    pub async fn resolve_with_context(
        &self,
        resolver: &dyn RemoteResolverPort,
        reference: &RemoteReference,
        policy: &RemoteResolutionPolicy,
        context: &RemoteResolutionContext<'_>,
    ) -> Result<ResolvedRemote, RemoteResolveError> {
        self.resolve_with_context_inner(RemoteResolutionInput {
            resolver,
            reference,
            policy,
            context,
            canonicalizer: None,
        })
        .await
    }

    pub async fn resolve_canonicalized(
        &self,
        resolver: &dyn RemoteResolverPort,
        reference: &RemoteReference,
        policy: &RemoteResolutionPolicy,
        context: &RemoteResolutionContext<'_>,
        canonicalizer: &RemoteCanonicalizer,
    ) -> Result<ResolvedRemote, RemoteResolveError> {
        self.resolve_with_context_inner(RemoteResolutionInput {
            resolver,
            reference,
            policy,
            context,
            canonicalizer: Some(canonicalizer),
        })
        .await
    }

    async fn resolve_with_context_inner(
        &self,
        input: RemoteResolutionInput<'_, '_>,
    ) -> Result<ResolvedRemote, RemoteResolveError> {
        let reference = input.reference;
        let policy = input.policy;
        let context = input.context;
        let canonicalizer = input.canonicalizer;
        reference.validate()?;
        policy.validate()?;
        if policy.require_immutable && !reference.is_immutable() {
            return Err(RemoteResolveError::InvalidContent);
        }
        if !policy.allows(reference) {
            return Err(RemoteResolveError::Unauthorized);
        }
        let key = Self::key_with_canonicalization(reference, policy, canonicalizer.is_some());
        loop {
            let now = self.clock.now();
            if policy.cache_mode != RemoteCacheMode::Never
                && let Some(entry) = self
                    .entries
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(&key)
                && (policy.cache_mode == RemoteCacheMode::Always
                    || reference.is_immutable()
                    || now.saturating_sub(entry.stored_at)
                        < Duration::from_secs(policy.mutable_cache_ttl_seconds))
            {
                return Ok(entry.resolved.clone());
            }

            if policy.cache_mode == RemoteCacheMode::Never {
                return self.resolve_uncached(input).await;
            }

            let (leader, signal) = {
                let mut inflight = self.inflight.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some(signal) = inflight.get(&key) {
                    (false, Arc::clone(signal))
                } else {
                    let signal = Arc::new(Semaphore::new(0));
                    inflight.insert(key.clone(), Arc::clone(&signal));
                    (true, signal)
                }
            };
            if !leader {
                let wait = signal.acquire_owned();
                match context.deadline {
                    Some(deadline) => match TimeTimeoutAt(deadline.into(), wait).await {
                        Ok(Ok(_permit)) => {}
                        Ok(Err(_closed)) => continue,
                        Err(_elapsed) => return Err(RemoteResolveError::Timeout),
                    },
                    None => {
                        let _ = wait.await;
                    }
                }
                continue;
            }

            let guard = InFlightGuard {
                cache: self,
                key: key.clone(),
            };
            let result = self.resolve_with_retries(input).await;
            if let Ok(resolved) = &result {
                let now = self.clock.now();
                let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
                entries.insert(
                    key,
                    CacheEntry {
                        resolved: resolved.clone(),
                        stored_at: now,
                    },
                );
                while entries.len() > policy.max_entries {
                    let oldest = entries
                        .iter()
                        .min_by(|(left_key, left), (right_key, right)| {
                            left.stored_at
                                .cmp(&right.stored_at)
                                .then_with(|| left_key.cmp(right_key))
                        })
                        .map(|(entry_key, _)| entry_key.clone());
                    if let Some(oldest) = oldest {
                        entries.remove(&oldest);
                    } else {
                        break;
                    }
                }
            }
            drop(guard);
            return result;
        }
    }

    async fn resolve_uncached(
        &self,
        input: RemoteResolutionInput<'_, '_>,
    ) -> Result<ResolvedRemote, RemoteResolveError> {
        let RemoteResolutionInput {
            resolver,
            reference,
            policy,
            context,
            canonicalizer,
        } = input;
        if context
            .deadline
            .is_some_and(|deadline| deadline <= Instant::now())
        {
            return Err(RemoteResolveError::Timeout);
        }
        let result = resolver.resolve_with_context(reference, context);
        let mut resolved = match context.deadline {
            Some(deadline) => TimeTimeoutAt(deadline.into(), result)
                .await
                .map_err(|_| RemoteResolveError::Timeout)??,
            None => result.await?,
        };
        if let Some(canonicalizer) = canonicalizer {
            resolved.bytes = canonicalizer(&resolved.bytes)?;
        }
        let Some(immutable_reference) = safe_source_ref(&resolved.immutable_reference) else {
            return Err(RemoteResolveError::Unauthorized);
        };
        resolved.immutable_reference = immutable_reference;
        resolved.source_ref = resolved.source_ref.as_deref().and_then(safe_source_ref);
        if resolved.bytes.len() > policy.max_bytes
            || resolved.immutable_reference.trim().is_empty()
            || resolved.resolved_revision.trim().is_empty()
        {
            return Err(RemoteResolveError::InvalidContent);
        }
        if let Some(expected) = &reference.expected_digest {
            let actual = DefinitionDigest::from_canonical_bytes(&resolved.bytes);
            if &actual != expected {
                return Err(RemoteResolveError::DigestMismatch);
            }
        }
        if let Some(expected) = reference
            .revision_hint
            .as_deref()
            .and_then(|value| value.strip_prefix("sha256:"))
        {
            let actual = DefinitionDigest::from_canonical_bytes(&resolved.bytes);
            if actual.as_str() != format!("sha256:{expected}") {
                return Err(RemoteResolveError::DigestMismatch);
            }
        }
        Ok(resolved)
    }

    async fn resolve_with_retries(
        &self,
        input: RemoteResolutionInput<'_, '_>,
    ) -> Result<ResolvedRemote, RemoteResolveError> {
        for retry_index in 0..input.policy.retry.max_attempts {
            let result = self.resolve_uncached(input).await;
            if !matches!(&result, Err(error) if error.retryable())
                || retry_index + 1 == input.policy.retry.max_attempts
            {
                return result;
            }
            let delay = input.policy.retry.delay(retry_index);
            if delay.is_zero() {
                TaskYieldNow().await;
                continue;
            }
            let sleep = TimeSleep(delay);
            match input.context.deadline {
                Some(deadline) => {
                    TimeTimeoutAt(deadline.into(), sleep)
                        .await
                        .map_err(|_| RemoteResolveError::Timeout)?;
                }
                None => sleep.await,
            }
        }
        Err(RemoteResolveError::Network { retryable: false })
    }

    pub fn invalidate(&self, reference: &RemoteReference, policy: &RemoteResolutionPolicy) -> bool {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let raw = entries
            .remove(&Self::key_with_canonicalization(reference, policy, false))
            .is_some();
        let canonicalized = entries
            .remove(&Self::key_with_canonicalization(reference, policy, true))
            .is_some();
        raw || canonicalized
    }

    pub fn clear(&self) {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }
}

#[cfg(test)]
#[cfg(feature = "remote-url")]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc as SyncArc;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};
    use tokio::task::yield_now as TaskYieldNow;

    use async_trait::async_trait;
    use serde_json::Value;

    use super::RemoteCacheMode;
    use crate::domain::runtime::RequestFingerprint;
    use crate::domain::workflow::DefinitionDigest;
    use crate::domain::workflow::{
        RemoteReference, RemoteReferenceType, RemoteResolutionClock, RemoteResolutionContext,
        RemoteResolutionPolicy, RemoteResolveError, RemoteResolverCache, RemoteResolverPort,
        RemoteRetryPolicy, ResolvedRemote,
    };
    use tokio::sync::Notify;

    struct TestClock(AtomicU64);

    impl TestClock {
        fn advance(&self, seconds: u64) {
            self.0.fetch_add(seconds, Ordering::SeqCst);
        }
    }

    impl RemoteResolutionClock for TestClock {
        fn now(&self) -> Duration {
            Duration::from_secs(self.0.load(Ordering::SeqCst))
        }
    }

    struct TestResolver {
        calls: AtomicUsize,
        bytes: Vec<u8>,
    }

    struct MovingTagResolver {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl RemoteResolverPort for TestResolver {
        async fn resolve(
            &self,
            _reference: &RemoteReference,
            _fingerprint: Option<&RequestFingerprint>,
        ) -> Result<ResolvedRemote, RemoteResolveError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(ResolvedRemote {
                bytes: self.bytes.clone(),
                immutable_reference: "https://example.invalid/repo@sha256:abc".into(),
                resolved_revision: "abc".into(),
                source_ref: Some("https://example.invalid/repo".into()),
                entrypoint: None,
                resolver: Some("test".into()),
                signature: None,
            })
        }
    }

    #[async_trait]
    impl RemoteResolverPort for MovingTagResolver {
        async fn resolve(
            &self,
            _reference: &RemoteReference,
            _fingerprint: Option<&RequestFingerprint>,
        ) -> Result<ResolvedRemote, RemoteResolveError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let (bytes, revision) = if call == 0 {
                (b"first-definition".to_vec(), "commit-1")
            } else {
                (b"second-definition".to_vec(), "commit-2")
            };
            Ok(ResolvedRemote {
                bytes,
                immutable_reference: format!("https://example.invalid/repo@{revision}"),
                resolved_revision: revision.into(),
                source_ref: Some("https://example.invalid/repo".into()),
                entrypoint: None,
                resolver: Some("test".into()),
                signature: None,
            })
        }
    }

    struct FlakyResolver {
        calls: AtomicUsize,
        failures: usize,
    }

    #[async_trait]
    impl RemoteResolverPort for FlakyResolver {
        async fn resolve(
            &self,
            _reference: &RemoteReference,
            _fingerprint: Option<&RequestFingerprint>,
        ) -> Result<ResolvedRemote, RemoteResolveError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call < self.failures {
                return Err(RemoteResolveError::Network { retryable: true });
            }
            Ok(ResolvedRemote {
                bytes: b"definition".to_vec(),
                immutable_reference: "https://example.invalid/repo@sha256:abc".into(),
                resolved_revision: "abc".into(),
                source_ref: Some("https://example.invalid/repo".into()),
                entrypoint: None,
                resolver: Some("test".into()),
                signature: None,
            })
        }
    }

    struct BlockingResolver {
        calls: AtomicUsize,
        started: Notify,
        release: Notify,
    }

    #[async_trait]
    impl RemoteResolverPort for BlockingResolver {
        async fn resolve(
            &self,
            _reference: &RemoteReference,
            _fingerprint: Option<&RequestFingerprint>,
        ) -> Result<ResolvedRemote, RemoteResolveError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            self.release.notified().await;
            Ok(ResolvedRemote {
                bytes: b"definition".to_vec(),
                immutable_reference: "https://example.invalid/repo@sha256:abc".into(),
                resolved_revision: "abc".into(),
                source_ref: Some("https://example.invalid/repo".into()),
                entrypoint: None,
                resolver: Some("test".into()),
                signature: None,
            })
        }
    }

    #[test]
    fn immutable_references_bypass_mutable_cache_policy() {
        // Arrange
        let git = RemoteReference {
            reference_type: RemoteReferenceType::Git,
            source_ref: "https://example.invalid/repo".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: Some("0123456789abcdef0123456789abcdef01234567".into()),
            entrypoint: None,
        };
        let tag = RemoteReference {
            revision_hint: Some("main".into()),
            ..git.clone()
        };
        let oci_digest = RemoteReference {
            reference_type: RemoteReferenceType::Oci,
            source_ref: "oci://registry.example.invalid/workflow@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: Some("workflow".into()),
        };
        let oci_tag = RemoteReference {
            source_ref: "oci://registry.example.invalid/workflow:latest".into(),
            ..oci_digest.clone()
        };
        let git_commit = RemoteReference {
            source_ref: "git://example.invalid/repo@0123456789abcdef0123456789abcdef01234567"
                .into(),
            revision_hint: None,
            ..git.clone()
        };

        // Act
        let immutable = git.is_immutable();
        let mutable = tag.is_immutable();
        let immutable_oci = oci_digest.is_immutable();
        let mutable_oci = oci_tag.is_immutable();
        let immutable_git = git_commit.is_immutable();

        // Assert
        assert!(immutable);
        assert!(!mutable);
        assert!(immutable_oci);
        assert!(!mutable_oci);
        assert!(immutable_git);
        assert!(oci_digest.validate().is_ok());
    }

    #[test]
    fn malformed_content_digest_is_not_treated_as_immutable() {
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Oci,
            source_ref: "registry.example.invalid/workflow".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: Some("sha256:abc".into()),
            entrypoint: None,
        };

        assert!(!reference.is_immutable());
    }

    #[test]
    fn expected_digest_makes_a_reference_immutable() {
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/workflow".into(),
            parameters: BTreeMap::new(),
            expected_digest: Some(DefinitionDigest::from_canonical_bytes(b"definition")),
            revision_hint: None,
            entrypoint: None,
        };

        assert!(reference.is_immutable());
        assert!(reference.validate().is_ok());
    }

    #[test]
    #[cfg(feature = "remote-url")]
    fn sanitized_reference_removes_url_query_and_fragment() {
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/workflow?token=secret#entry".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };

        let sanitized = reference.sanitized().expect("sanitized reference");

        assert_eq!(sanitized.source_ref, "https://example.invalid/workflow");
    }

    #[test]
    #[cfg(feature = "remote-url")]
    fn credential_bearing_source_refs_are_rejected_at_validation() {
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://user:secret@example.invalid/workflow".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };

        assert_eq!(
            reference.validate(),
            Err(RemoteResolveError::InvalidContent)
        );
    }

    #[test]
    #[cfg(not(feature = "remote-url"))]
    fn url_references_fail_closed_without_the_remote_url_feature() {
        // Arrange
        let url_reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/workflow?token=secret".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let opaque_reference = RemoteReference {
            source_ref: "workflow:orders@1.0.0".into(),
            reference_type: RemoteReferenceType::Git,
            ..url_reference.clone()
        };

        // Act
        let url_result = url_reference.validate();
        let opaque_result = opaque_reference.validate();

        // Assert
        assert_eq!(url_result, Err(RemoteResolveError::InvalidContent));
        assert!(opaque_result.is_ok());
    }

    #[test]
    fn remote_errors_classify_retryability_without_message_parsing() {
        let cases = [
            (RemoteResolveError::NotFound, false),
            (RemoteResolveError::Unauthorized, false),
            (RemoteResolveError::InvalidContent, false),
            (RemoteResolveError::DigestMismatch, false),
            (RemoteResolveError::Network { retryable: true }, true),
            (RemoteResolveError::Network { retryable: false }, false),
            (RemoteResolveError::Timeout, true),
            (RemoteResolveError::Cancelled, false),
        ];

        for (error, expected) in cases {
            assert_eq!(error.retryable(), expected);
        }
    }

    #[test]
    fn remote_errors_round_trip_as_typed_values() {
        let errors = [
            RemoteResolveError::NotFound,
            RemoteResolveError::Unauthorized,
            RemoteResolveError::InvalidContent,
            RemoteResolveError::DigestMismatch,
            RemoteResolveError::Network { retryable: true },
            RemoteResolveError::Timeout,
            RemoteResolveError::Cancelled,
        ];

        for error in errors {
            let encoded = serde_json::to_value(error).expect("serialize error");
            let decoded: RemoteResolveError =
                serde_json::from_value(encoded).expect("deserialize error");
            assert_eq!(decoded, error);
        }
    }

    #[tokio::test]
    async fn mutable_entries_are_reused_until_ttl_expiry() {
        let clock = SyncArc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Git,
            source_ref: "https://example.invalid/repo".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: Some("main".into()),
            entrypoint: None,
        };

        let first = cache
            .resolve(
                &resolver,
                &reference,
                &RemoteResolutionPolicy::default(),
                None,
            )
            .await
            .expect("first resolution");
        let second = cache
            .resolve(
                &resolver,
                &reference,
                &RemoteResolutionPolicy::default(),
                None,
            )
            .await
            .expect("cache hit");

        assert_eq!(first, second);
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
        assert_eq!(cache.len(), 1);
    }

    #[tokio::test]
    async fn a_retryable_resolution_uses_the_bounded_retry_policy() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = FlakyResolver {
            calls: AtomicUsize::new(0),
            failures: 2,
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy {
            retry: RemoteRetryPolicy {
                max_attempts: 3,
                initial_backoff_ms: 0,
                max_backoff_ms: 0,
            },
            ..RemoteResolutionPolicy::default()
        };

        let result = cache.resolve(&resolver, &reference, &policy, None).await;

        assert!(result.is_ok());
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_production_policy_rejects_mutable_references_before_resolution() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Git,
            source_ref: "https://example.invalid/repo".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: Some("main".into()),
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy {
            require_immutable: true,
            ..RemoteResolutionPolicy::default()
        };

        let result = cache.resolve(&resolver, &reference, &policy, None).await;

        assert_eq!(result, Err(RemoteResolveError::InvalidContent));
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn mutable_entries_are_resolved_again_after_ttl_expiry() {
        let clock = SyncArc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock.clone());
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy {
            mutable_cache_ttl_seconds: 10,
            ..RemoteResolutionPolicy::default()
        };

        cache
            .resolve(&resolver, &reference, &policy, None)
            .await
            .expect("first resolution");
        clock.advance(10);
        cache
            .resolve(&resolver, &reference, &policy, None)
            .await
            .expect("expired resolution");

        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_moved_mutable_tag_does_not_change_an_existing_resolution() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = MovingTagResolver {
            calls: AtomicUsize::new(0),
        };
        let cache = RemoteResolverCache::new(clock.clone());
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Git,
            source_ref: "https://example.invalid/repo".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: Some("main".into()),
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy {
            mutable_cache_ttl_seconds: 10,
            ..RemoteResolutionPolicy::default()
        };

        let first = cache
            .resolve(&resolver, &reference, &policy, None)
            .await
            .expect("first resolution");
        let execution_binding = first.clone();
        clock.advance(10);
        let second = cache
            .resolve(&resolver, &reference, &policy, None)
            .await
            .expect("resolution after tag move");

        assert_eq!(execution_binding, first);
        assert_ne!(first.bytes, second.bytes);
        assert_ne!(
            DefinitionDigest::from_canonical_bytes(&first.bytes),
            DefinitionDigest::from_canonical_bytes(&second.bytes)
        );
        assert_eq!(first.resolved_revision, "commit-1");
        assert_eq!(second.resolved_revision, "commit-2");
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn immutable_entries_bypass_ttl_expiry() {
        let clock = SyncArc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock.clone());
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Oci,
            source_ref: "registry.example.invalid/workflow".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: Some("0123456789abcdef0123456789abcdef01234567".into()),
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy {
            mutable_cache_ttl_seconds: 1,
            ..RemoteResolutionPolicy::default()
        };

        cache
            .resolve(&resolver, &reference, &policy, None)
            .await
            .expect("first resolution");
        clock.advance(100);
        cache
            .resolve(&resolver, &reference, &policy, None)
            .await
            .expect("immutable cache hit");

        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn concurrent_cache_misses_share_one_resolution() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let cache = Arc::new(RemoteResolverCache::new(clock));
        let resolver = Arc::new(BlockingResolver {
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            release: Notify::new(),
        });
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy::default();
        let started = resolver.started.notified();
        let first = {
            let cache = Arc::clone(&cache);
            let resolver = Arc::clone(&resolver);
            let reference = reference.clone();
            let policy = policy.clone();
            tokio::spawn(async move { cache.resolve(&*resolver, &reference, &policy, None).await })
        };
        started.await;
        let second = {
            let cache = Arc::clone(&cache);
            let resolver = Arc::clone(&resolver);
            let reference = reference.clone();
            let policy = policy.clone();
            tokio::spawn(async move { cache.resolve(&*resolver, &reference, &policy, None).await })
        };
        TaskYieldNow().await;

        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
        resolver.release.notify_waiters();
        assert!(first.await.expect("first task").is_ok());
        assert!(second.await.expect("second task").is_ok());
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cancelling_a_resolution_releases_waiters_for_a_new_attempt() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let cache = Arc::new(RemoteResolverCache::new(clock));
        let resolver = Arc::new(BlockingResolver {
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            release: Notify::new(),
        });
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy::default();
        let started = resolver.started.notified();
        let first = {
            let cache = Arc::clone(&cache);
            let resolver = Arc::clone(&resolver);
            let reference = reference.clone();
            let policy = policy.clone();
            tokio::spawn(async move { cache.resolve(&*resolver, &reference, &policy, None).await })
        };
        started.await;
        first.abort();
        assert!(first.await.expect_err("cancelled task").is_cancelled());

        let started = resolver.started.notified();
        let second = {
            let cache = Arc::clone(&cache);
            let resolver = Arc::clone(&resolver);
            let reference = reference.clone();
            let policy = policy.clone();
            tokio::spawn(async move { cache.resolve(&*resolver, &reference, &policy, None).await })
        };
        started.await;
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
        resolver.release.notify_waiters();
        assert!(second.await.expect("second task").is_ok());
    }

    #[tokio::test]
    async fn expired_deadline_returns_timeout_without_invoking_the_resolver() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let context = RemoteResolutionContext {
            fingerprint: None,
            deadline: Some(Instant::now() - Duration::from_secs(1)),
            credential_reference: None,
        };

        let result = cache
            .resolve_with_context(
                &resolver,
                &reference,
                &RemoteResolutionPolicy::default(),
                &context,
            )
            .await;

        assert_eq!(result, Err(RemoteResolveError::Timeout));
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn deadline_applies_while_waiting_for_an_inflight_resolution() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let cache = Arc::new(RemoteResolverCache::new(clock));
        let resolver = Arc::new(BlockingResolver {
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            release: Notify::new(),
        });
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy::default();
        let started = resolver.started.notified();
        let first = {
            let cache = Arc::clone(&cache);
            let resolver = Arc::clone(&resolver);
            let reference = reference.clone();
            let policy = policy.clone();
            tokio::spawn(async move { cache.resolve(&*resolver, &reference, &policy, None).await })
        };
        started.await;
        let context = RemoteResolutionContext {
            fingerprint: None,
            deadline: Some(Instant::now() - Duration::from_secs(1)),
            credential_reference: None,
        };

        let result = cache
            .resolve_with_context(&*resolver, &reference, &policy, &context)
            .await;

        assert_eq!(result, Err(RemoteResolveError::Timeout));
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
        resolver.release.notify_waiters();
        assert!(first.await.expect("first task").is_ok());
    }

    #[tokio::test]
    async fn never_cache_skips_reads_and_writes() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy {
            cache_mode: RemoteCacheMode::Never,
            ..RemoteResolutionPolicy::default()
        };

        cache
            .resolve(&resolver, &reference, &policy, None)
            .await
            .expect("first resolution");
        cache
            .resolve(&resolver, &reference, &policy, None)
            .await
            .expect("second resolution");

        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
        assert!(cache.is_empty());
    }

    #[tokio::test]
    async fn cache_invalidation_removes_a_resolved_entry() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy::default();

        cache
            .resolve(&resolver, &reference, &policy, None)
            .await
            .expect("resolution");

        assert!(cache.invalidate(&reference, &policy));
        assert!(cache.is_empty());
    }

    #[tokio::test]
    async fn resolver_parameters_are_part_of_the_cache_key() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let mut first = RemoteReference {
            reference_type: RemoteReferenceType::Git,
            source_ref: "https://example.invalid/repo".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: Some("main".into()),
            entrypoint: Some("workflow.json".into()),
        };
        first.parameters.insert("path".into(), "one.json".into());
        let mut second = first.clone();
        second.parameters.insert("path".into(), "two.json".into());
        let policy = RemoteResolutionPolicy::default();

        cache
            .resolve(&resolver, &first, &policy, None)
            .await
            .expect("first resolution");
        cache
            .resolve(&resolver, &second, &policy, None)
            .await
            .expect("second resolution");

        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
        assert_eq!(cache.len(), 2);
    }

    #[tokio::test]
    async fn policy_identity_is_part_of_the_cache_key() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let first_policy = RemoteResolutionPolicy {
            policy_identity: "tenant-a".into(),
            ..RemoteResolutionPolicy::default()
        };
        let second_policy = RemoteResolutionPolicy {
            policy_identity: "tenant-b".into(),
            ..RemoteResolutionPolicy::default()
        };

        cache
            .resolve(&resolver, &reference, &first_policy, None)
            .await
            .expect("first resolution");
        cache
            .resolve(&resolver, &reference, &second_policy, None)
            .await
            .expect("second resolution");

        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
        assert_eq!(cache.len(), 2);
    }

    #[tokio::test]
    async fn policy_limits_are_part_of_the_cache_key() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let first_policy = RemoteResolutionPolicy::default();
        let second_policy = RemoteResolutionPolicy {
            max_bytes: 1,
            ..RemoteResolutionPolicy::default()
        };

        cache
            .resolve(&resolver, &reference, &first_policy, None)
            .await
            .expect("first resolution");
        let result = cache
            .resolve(&resolver, &reference, &second_policy, None)
            .await;

        assert_eq!(result, Err(RemoteResolveError::InvalidContent));
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
        assert_eq!(cache.len(), 1);
    }

    #[tokio::test]
    async fn cache_evicts_old_entries_at_the_configured_bound() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let first = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/first".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let second = RemoteReference {
            source_ref: "https://example.invalid/second".into(),
            ..first.clone()
        };
        let policy = RemoteResolutionPolicy {
            max_entries: 1,
            ..RemoteResolutionPolicy::default()
        };

        cache
            .resolve(&resolver, &first, &policy, None)
            .await
            .expect("first resolution");
        cache
            .resolve(&resolver, &second, &policy, None)
            .await
            .expect("second resolution");

        assert_eq!(cache.len(), 1);
        assert!(cache.invalidate(&second, &policy));
        assert!(!cache.invalidate(&first, &policy));
    }

    #[tokio::test]
    async fn policy_allowlist_rejects_out_of_scope_references() {
        let clock = SyncArc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://untrusted.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy {
            allowed_sources: vec!["https://trusted.invalid/".into()],
            ..RemoteResolutionPolicy::default()
        };

        let result = cache.resolve(&resolver, &reference, &policy, None).await;

        assert_eq!(result, Err(RemoteResolveError::Unauthorized));
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn policy_allowlist_does_not_match_a_longer_untrusted_prefix() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://trusted.invalid.evil/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: None,
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy {
            allowed_sources: vec!["https://trusted.invalid".into()],
            ..RemoteResolutionPolicy::default()
        };

        let result = cache.resolve(&resolver, &reference, &policy, None).await;

        assert_eq!(result, Err(RemoteResolveError::Unauthorized));
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn claimed_sha256_revision_is_verified_before_caching() {
        let clock = SyncArc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: None,
            revision_hint: Some(
                "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
            ),
            entrypoint: None,
        };

        let result = cache
            .resolve(
                &resolver,
                &reference,
                &RemoteResolutionPolicy::default(),
                None,
            )
            .await;

        assert_eq!(result, Err(RemoteResolveError::DigestMismatch));
        assert!(cache.is_empty());
    }

    #[tokio::test]
    async fn expected_digest_is_verified_before_caching() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: b"definition".to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: Some(DefinitionDigest::from_canonical_bytes(b"wrong")),
            revision_hint: None,
            entrypoint: None,
        };

        let result = cache
            .resolve(
                &resolver,
                &reference,
                &RemoteResolutionPolicy::default(),
                None,
            )
            .await;

        assert_eq!(result, Err(RemoteResolveError::DigestMismatch));
        assert!(cache.is_empty());
    }

    #[tokio::test]
    async fn canonicalized_resolution_verifies_and_caches_the_canonical_digest() {
        let clock = Arc::new(TestClock(AtomicU64::new(0)));
        let resolver = TestResolver {
            calls: AtomicUsize::new(0),
            bytes: br#"{"b":2,"a":1}"#.to_vec(),
        };
        let cache = RemoteResolverCache::new(clock);
        let reference = RemoteReference {
            reference_type: RemoteReferenceType::Http,
            source_ref: "https://example.invalid/definition".into(),
            parameters: BTreeMap::new(),
            expected_digest: Some(DefinitionDigest::from_canonical_bytes(br#"{"a":1,"b":2}"#)),
            revision_hint: None,
            entrypoint: None,
        };
        let policy = RemoteResolutionPolicy::default();
        let context = RemoteResolutionContext {
            fingerprint: None,
            deadline: None,
            credential_reference: None,
        };
        let canonicalizer = |bytes: &[u8]| {
            let value: Value =
                serde_json::from_slice(bytes).map_err(|_| RemoteResolveError::InvalidContent)?;
            let canonical = match value {
                Value::Object(object) => {
                    let mut entries = object.into_iter().collect::<Vec<_>>();
                    entries.sort_by(|left, right| left.0.cmp(&right.0));
                    Value::Object(entries.into_iter().collect())
                }
                value => value,
            };
            serde_json::to_vec(&canonical).map_err(|_| RemoteResolveError::InvalidContent)
        };

        let first = cache
            .resolve_canonicalized(&resolver, &reference, &policy, &context, &canonicalizer)
            .await
            .expect("canonical resolution");
        let second = cache
            .resolve_canonicalized(&resolver, &reference, &policy, &context, &canonicalizer)
            .await
            .expect("cached canonical resolution");

        assert_eq!(first.bytes, br#"{"a":1,"b":2}"#);
        assert_eq!(second.bytes, first.bytes);
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn resolved_remote_builds_remote_provenance() {
        let resolved = ResolvedRemote {
            bytes: b"definition".to_vec(),
            immutable_reference: "commit:abc".into(),
            resolved_revision: "abc".into(),
            source_ref: Some("git://example.invalid/repo".into()),
            entrypoint: Some("workflow".into()),
            resolver: Some("git".into()),
            signature: None,
        };

        let artifact = resolved.artifact("publisher");

        assert_eq!(artifact.provenance.source, "remote");
        assert_eq!(
            artifact.provenance.source_ref.as_deref(),
            Some("git://example.invalid/repo")
        );
        assert_eq!(artifact.provenance.entrypoint.as_deref(), Some("workflow"));
        assert_eq!(artifact.provenance.resolver.as_deref(), Some("git"));
        assert_eq!(
            artifact.provenance.immutable_reference.as_deref(),
            Some("commit:abc")
        );
        assert_eq!(
            artifact.provenance.resolved_revision.as_deref(),
            Some("abc")
        );
        assert_eq!(
            artifact.provenance.imported_by.as_deref(),
            Some("publisher")
        );
    }

    #[test]
    fn remote_provenance_does_not_retain_url_credentials_or_query_data() {
        let credentialed = ResolvedRemote {
            bytes: b"definition".to_vec(),
            immutable_reference: "https://example.invalid/workflow@etag".into(),
            resolved_revision: "etag".into(),
            source_ref: Some(
                "https://user:secret@example.invalid/workflow?token=secret#part".into(),
            ),
            entrypoint: None,
            resolver: Some("http".into()),
            signature: None,
        };

        let artifact = credentialed.artifact("publisher");

        assert_eq!(artifact.provenance.source_ref, None);
    }
}
