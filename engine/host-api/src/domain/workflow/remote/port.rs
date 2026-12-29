use crate::domain::runtime::RequestFingerprint;
use crate::domain::workflow::{RemoteReference, RemoteResolveError, ResolvedRemote};
use async_trait::async_trait;
use std::time::Instant;

pub type RemoteCanonicalizer = dyn Fn(&[u8]) -> Result<Vec<u8>, RemoteResolveError> + Send + Sync;

#[async_trait]
pub trait RemoteResolverPort: Send + Sync {
    async fn resolve(
        &self,
        reference: &RemoteReference,
        fingerprint: Option<&RequestFingerprint>,
    ) -> Result<ResolvedRemote, RemoteResolveError>;

    async fn resolve_with_context(
        &self,
        reference: &RemoteReference,
        context: &RemoteResolutionContext<'_>,
    ) -> Result<ResolvedRemote, RemoteResolveError> {
        self.resolve(reference, context.fingerprint).await
    }
}

/// Request-scoped context supplied to [`RemoteResolverPort`] implementations.
pub struct RemoteResolutionContext<'a> {
    pub fingerprint: Option<&'a RequestFingerprint>,
    pub deadline: Option<Instant>,
    pub credential_reference: Option<&'a str>,
}
