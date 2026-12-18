use std::{collections::HashMap, time::Instant};

use flektor_contracts::domain::context::PrincipalKind;
use flektor_contracts::ports::VerifiedIdentity;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

const MAX_PRINCIPAL_BUCKETS: usize = 4096;
const TOKEN_REFILL_PERIOD_SECONDS: f64 = 60.0;

#[derive(Default)]
pub(super) struct VisibilityQueryRateLimiter {
    state: Mutex<RateLimitState>,
}

#[derive(Default)]
struct RateLimitState {
    principals: HashMap<[u8; 32], TokenBucket>,
    overflow: Option<TokenBucket>,
}

struct TokenBucket {
    tokens: f64,
    refilled_at: Instant,
}

impl TokenBucket {
    fn full(capacity: usize, now: Instant) -> Self {
        Self {
            tokens: capacity as f64,
            refilled_at: now,
        }
    }

    fn take(&mut self, capacity: usize, now: Instant) -> bool {
        let refill = now
            .saturating_duration_since(self.refilled_at)
            .as_secs_f64()
            * capacity as f64
            / TOKEN_REFILL_PERIOD_SECONDS;
        self.tokens = (self.tokens + refill).min(capacity as f64);
        self.refilled_at = now;
        if self.tokens < 1.0 {
            return false;
        }
        self.tokens -= 1.0;
        true
    }
}

impl VisibilityQueryRateLimiter {
    pub(super) async fn acquire(
        &self,
        identity: &VerifiedIdentity,
        requests_per_minute: usize,
    ) -> bool {
        self.acquire_at(identity, requests_per_minute, Instant::now())
            .await
    }

    async fn acquire_at(
        &self,
        identity: &VerifiedIdentity,
        requests_per_minute: usize,
        now: Instant,
    ) -> bool {
        let principal_key = Self::principal_key(identity);
        let mut state = self.state.lock().await;
        if let Some(bucket) = state.principals.get_mut(&principal_key) {
            return bucket.take(requests_per_minute, now);
        }
        if state.principals.len() < MAX_PRINCIPAL_BUCKETS {
            let mut bucket = TokenBucket::full(requests_per_minute, now);
            let accepted = bucket.take(requests_per_minute, now);
            state.principals.insert(principal_key, bucket);
            return accepted;
        }
        let bucket = state
            .overflow
            .get_or_insert_with(|| TokenBucket::full(requests_per_minute, now));
        bucket.take(requests_per_minute, now)
    }

    fn principal_key(identity: &VerifiedIdentity) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"flektor.visibility.query-principal.v1\0");
        Self::update_component(&mut digest, identity.issuer.as_bytes());
        Self::update_component(&mut digest, identity.principal.subject.as_bytes());
        Self::update_component(
            &mut digest,
            match identity.principal.kind {
                PrincipalKind::System => b"system",
                PrincipalKind::User => b"user",
                PrincipalKind::Service => b"service",
                PrincipalKind::Delegated => b"delegated",
            },
        );
        match identity.principal.on_behalf_of.as_deref() {
            Some(on_behalf_of) => {
                digest.update([1]);
                Self::update_component(&mut digest, on_behalf_of.as_bytes());
            }
            None => digest.update([0]),
        }
        digest.finalize().into()
    }

    fn update_component(digest: &mut Sha256, value: &[u8]) {
        digest.update(u64::try_from(value.len()).unwrap_or(u64::MAX).to_be_bytes());
        digest.update(value);
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use flektor_contracts::domain::context::{Principal, PrincipalKind};
    use flektor_contracts::ports::VerifiedIdentity;

    use super::{MAX_PRINCIPAL_BUCKETS, VisibilityQueryRateLimiter};

    fn identity(subject: &str) -> VerifiedIdentity {
        VerifiedIdentity {
            principal: Principal {
                subject: subject.into(),
                kind: PrincipalKind::User,
                on_behalf_of: None,
            },
            issuer: "visibility-test-issuer".into(),
            key_id: "test-key".into(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
        }
    }

    #[tokio::test]
    async fn rate_limit_is_per_principal_and_refills_over_time() {
        // Arrange
        let limiter = VisibilityQueryRateLimiter::default();
        let now = Instant::now();
        let first = identity("first");
        let second = identity("second");

        // Act
        let first_results = [
            limiter.acquire_at(&first, 1, now).await,
            limiter.acquire_at(&first, 1, now).await,
            limiter
                .acquire_at(&first, 1, now + Duration::from_secs(60))
                .await,
        ];
        let second_result = limiter.acquire_at(&second, 1, now).await;

        // Assert
        assert_eq!(first_results, [true, false, true]);
        assert!(second_result);
    }

    #[test]
    fn absent_and_empty_delegation_fields_have_distinct_principal_keys() {
        // Arrange
        let without_delegation = identity("same-subject");
        let mut empty_delegation = identity("same-subject");
        empty_delegation.principal.on_behalf_of = Some(String::new());

        // Act
        let first_key = VisibilityQueryRateLimiter::principal_key(&without_delegation);
        let second_key = VisibilityQueryRateLimiter::principal_key(&empty_delegation);

        // Assert
        assert_ne!(first_key, second_key);
    }

    #[tokio::test]
    async fn principal_buckets_and_unknown_principals_remain_bounded() {
        // Arrange
        let limiter = VisibilityQueryRateLimiter::default();
        let now = Instant::now();

        // Act
        for index in 0..MAX_PRINCIPAL_BUCKETS {
            assert!(
                limiter
                    .acquire_at(&identity(&format!("principal-{index}")), 1, now)
                    .await
            );
        }
        let overflow_first = limiter.acquire_at(&identity("overflow-a"), 1, now).await;
        let overflow_second = limiter.acquire_at(&identity("overflow-b"), 1, now).await;
        let stored_principals = limiter.state.lock().await.principals.len();

        // Assert
        assert!(overflow_first);
        assert!(!overflow_second);
        assert_eq!(stored_principals, MAX_PRINCIPAL_BUCKETS);
    }
}
