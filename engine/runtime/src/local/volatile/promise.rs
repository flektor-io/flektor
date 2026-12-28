use super::*;
use crate::contracts::ports::AwakeableTokenDeliveryKey;
use crate::telemetry::Metrics;

pub struct VolatilePromiseStore {
    promises: Mutex<BTreeMap<PromiseRef, DurablePromise>>,
    composition: Mutex<Option<PromiseComposition>>,
    awakeable_escrow: Mutex<BTreeMap<AwakeableTokenDeliveryKey, VolatileAwakeableEscrow>>,
    clock: Arc<dyn Clock>,
    claim_store: Option<Arc<VolatileExecutionStore>>,
}

struct VolatileAwakeableEscrow {
    promise: PromiseRef,
    expires_in: Option<Duration>,
    token: PromiseToken,
    acknowledged: bool,
}

impl VolatilePromiseStore {
    pub fn new() -> Arc<Self> {
        Self::new_with_queue(VolatileJobQueue::new(64), None)
    }

    pub fn new_with_claim_store(claim_store: Arc<VolatileExecutionStore>) -> Arc<Self> {
        Self::new_with_claim_store_and_queue(claim_store, VolatileJobQueue::new(64), None)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Keep the compatibility constructor signature while queue composition remains external"
    )]
    pub fn new_with_queue(
        queue: Arc<VolatileJobQueue>,
        clock: Option<Arc<dyn Clock>>,
    ) -> Arc<Self> {
        let _ = queue;
        Arc::new(Self {
            promises: Mutex::new(BTreeMap::new()),
            composition: Mutex::new(None),
            awakeable_escrow: Mutex::new(BTreeMap::new()),
            clock: clock.unwrap_or_else(|| Arc::new(SystemClock)),
            claim_store: None,
        })
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Keep the compatibility constructor signature while queue composition remains external"
    )]
    pub fn new_with_claim_store_and_queue(
        claim_store: Arc<VolatileExecutionStore>,
        queue: Arc<VolatileJobQueue>,
        clock: Option<Arc<dyn Clock>>,
    ) -> Arc<Self> {
        let _ = queue;
        Arc::new(Self {
            promises: Mutex::new(BTreeMap::new()),
            composition: Mutex::new(None),
            awakeable_escrow: Mutex::new(BTreeMap::new()),
            clock: clock.unwrap_or_else(|| Arc::new(SystemClock)),
            claim_store: Some(claim_store),
        })
    }

    pub fn set_composition_outcome(&self, composition: PromiseComposition) {
        *self
            .composition
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(composition);
    }

    /// Removes the execution's promises and awakeable escrow and returns how many were released.
    pub fn remove_execution(&self, execution: &ExecutionRef) -> usize {
        let promises_removed = {
            let mut promises = self.promises.lock().unwrap_or_else(PoisonError::into_inner);
            let before = promises.len();
            promises.retain(|promise, _| &promise.execution != execution);
            before - promises.len()
        };
        let escrow_removed = {
            let mut escrow = self
                .awakeable_escrow
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let before = escrow.len();
            escrow.retain(|key, entry| {
                &key.execution != execution && &entry.promise.execution != execution
            });
            before - escrow.len()
        };
        promises_removed + escrow_removed
    }

    #[must_use]
    pub fn execution_len(&self, execution: &ExecutionRef) -> usize {
        let promises = self
            .promises
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .filter(|promise| &promise.execution == execution)
            .count();
        let escrow = self
            .awakeable_escrow
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(key, entry)| {
                &key.execution == execution || &entry.promise.execution == execution
            })
            .count();
        promises + escrow
    }
}

fn validate_owned_promise_claim(
    context: &NodeContext,
    claim: &NodeClaim,
    promise: &PromiseRef,
) -> Result<(), CoreError> {
    if claim.execution != promise.execution
        || claim.execution != context.execution.execution
        || claim.invocation_id != context.execution.invocation_id
        || claim.owner_id.trim().is_empty()
        || claim.fencing_token.0 == 0
    {
        return Err(CoreError::ExecutionConflict);
    }
    Ok(())
}

#[async_trait]
impl DurablePromisePort for VolatilePromiseStore {
    async fn create(
        &self,
        _context: &NodeContext,
        promise: PromiseRef,
        expires_in: Option<Duration>,
    ) -> Result<(DurablePromise, Option<PromiseToken>), CoreError> {
        if let Some(existing) = self
            .promises
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&promise)
            .cloned()
        {
            return Ok((existing, None));
        }
        let token = PromiseToken::generate();
        let created = DurablePromise::new(promise.clone(), &token, self.clock.now(), expires_in)?;
        self.promises
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(promise, created.clone());
        Ok((created, Some(token)))
    }

    async fn await_promise(
        &self,
        _context: &NodeContext,
        _promise: &PromiseRef,
        _timeout: Option<Duration>,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn resolve(
        &self,
        _context: &NodeContext,
        token: &PromiseToken,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        let mut promises = self.promises.lock().unwrap_or_else(PoisonError::into_inner);
        let promise = promises
            .values_mut()
            .find(|promise| promise.token_digest == token.digest())
            .ok_or(CoreError::PromiseUnauthorized)?;
        let now = self.clock.now();
        let receipt = promise.resolve(value, now)?;
        Metrics::promise_settled(promise, &receipt, now);
        Ok(receipt)
    }

    async fn resolve_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        promise: &PromiseRef,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        validate_owned_promise_claim(context, claim, promise)?;
        if context.execution.execution != promise.execution {
            return Err(CoreError::PromiseUnauthorized);
        }
        self.claim_store
            .as_ref()
            .ok_or(CoreError::ExecutionConflict)?
            .with_active_claim(
                claim,
                || self.clock.now(),
                |claim_expires_at| {
                    let mut promises = self.promises.lock().unwrap_or_else(PoisonError::into_inner);
                    let mut updated = promises
                        .get(promise)
                        .cloned()
                        .ok_or(CoreError::PromiseNotFound)?;
                    let now = self.clock.now();
                    let receipt = updated.resolve(value, now)?;
                    if claim_expires_at <= self.clock.now() {
                        return Err(CoreError::ExecutionConflict);
                    }
                    Metrics::promise_settled(&updated, &receipt, now);
                    promises.insert(promise.clone(), updated);
                    Ok(receipt)
                },
            )
    }

    async fn reject_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        promise: &PromiseRef,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        validate_owned_promise_claim(context, claim, promise)?;
        if context.execution.execution != promise.execution {
            return Err(CoreError::PromiseUnauthorized);
        }
        self.claim_store
            .as_ref()
            .ok_or(CoreError::ExecutionConflict)?
            .with_active_claim(
                claim,
                || self.clock.now(),
                |claim_expires_at| {
                    let mut promises = self.promises.lock().unwrap_or_else(PoisonError::into_inner);
                    let mut updated = promises
                        .get(promise)
                        .cloned()
                        .ok_or(CoreError::PromiseNotFound)?;
                    let now = self.clock.now();
                    let receipt = updated.reject_idempotent(error, now)?;
                    if claim_expires_at <= self.clock.now() {
                        return Err(CoreError::ExecutionConflict);
                    }
                    Metrics::promise_settled(&updated, &receipt, now);
                    promises.insert(promise.clone(), updated);
                    Ok(receipt)
                },
            )
    }

    async fn create_awakeable_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        key: &AwakeableTokenDeliveryKey,
        promise: PromiseRef,
        expires_in: Option<Duration>,
    ) -> Result<(), CoreError> {
        validate_owned_promise_claim(context, claim, &promise)?;
        if key.execution != promise.execution
            || key.execution != context.execution.execution
            || key.invocation_id != context.execution.invocation_id
        {
            return Err(CoreError::ExecutionConflict);
        }
        self.claim_store
            .as_ref()
            .ok_or(CoreError::ExecutionConflict)?
            .with_active_claim(
                claim,
                || self.clock.now(),
                |claim_expires_at| {
                    let mut escrow = self
                        .awakeable_escrow
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    if let Some(existing) = escrow.get(key) {
                        return if existing.promise == promise && existing.expires_in == expires_in {
                            Ok(())
                        } else {
                            Err(CoreError::PromiseConflict)
                        };
                    }
                    let mut promises = self.promises.lock().unwrap_or_else(PoisonError::into_inner);
                    if promises.contains_key(&promise) {
                        return Err(CoreError::PromiseConflict);
                    }
                    let token = PromiseToken::generate();
                    let now = self.clock.now();
                    let durable = DurablePromise::new(promise.clone(), &token, now, expires_in)?;
                    if claim_expires_at <= self.clock.now() {
                        return Err(CoreError::ExecutionConflict);
                    }
                    promises.insert(promise.clone(), durable);
                    escrow.insert(
                        key.clone(),
                        VolatileAwakeableEscrow {
                            promise,
                            expires_in,
                            token,
                            acknowledged: false,
                        },
                    );
                    Ok(())
                },
            )
    }

    async fn recover_awakeable_token_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        key: &AwakeableTokenDeliveryKey,
    ) -> Result<PromiseToken, CoreError> {
        if key.execution != context.execution.execution
            || key.invocation_id != context.execution.invocation_id
        {
            return Err(CoreError::ExecutionConflict);
        }
        if claim.execution != key.execution || claim.invocation_id != key.invocation_id {
            return Err(CoreError::ExecutionConflict);
        }
        self.claim_store
            .as_ref()
            .ok_or(CoreError::ExecutionConflict)?
            .with_active_claim(
                claim,
                || self.clock.now(),
                |claim_expires_at| {
                    let escrow = self
                        .awakeable_escrow
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    let delivery = escrow.get(key).ok_or(CoreError::PromiseNotFound)?;
                    if delivery.promise.execution != key.execution
                        || claim_expires_at <= self.clock.now()
                    {
                        return Err(CoreError::ExecutionConflict);
                    }
                    // Ack stops external redelivery; replay still needs this protected result.
                    let _was_acknowledged = delivery.acknowledged;
                    Ok(delivery.token.clone())
                },
            )
    }

    async fn acknowledge_awakeable_delivery(
        &self,
        context: &NodeContext,
        key: &AwakeableTokenDeliveryKey,
    ) -> Result<(), CoreError> {
        if key.execution != context.execution.execution
            || key.invocation_id != context.execution.invocation_id
        {
            return Err(CoreError::ExecutionConflict);
        }
        self.awakeable_escrow
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(key)
            .ok_or(CoreError::PromiseNotFound)?
            .acknowledged = true;
        Ok(())
    }

    async fn resolve_external(
        &self,
        _context: &NodeContext,
        token: &PromiseToken,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        let mut promises = self.promises.lock().unwrap_or_else(PoisonError::into_inner);
        let promise = promises
            .values_mut()
            .find(|promise| promise.token_digest == token.digest())
            .ok_or(CoreError::PromiseUnauthorized)?;
        let now = self.clock.now();
        let receipt = promise.resolve_external(value, now)?;
        Metrics::promise_settled(promise, &receipt, now);
        Ok(receipt)
    }

    async fn reject(
        &self,
        _context: &NodeContext,
        token: &PromiseToken,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        let mut promises = self.promises.lock().unwrap_or_else(PoisonError::into_inner);
        let promise = promises
            .values_mut()
            .find(|promise| promise.token_digest == token.digest())
            .ok_or(CoreError::PromiseUnauthorized)?;
        let now = self.clock.now();
        let receipt = promise.reject(error, now)?;
        Metrics::promise_settled(promise, &receipt, now);
        Ok(receipt)
    }

    async fn reject_external(
        &self,
        _context: &NodeContext,
        token: &PromiseToken,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        let mut promises = self.promises.lock().unwrap_or_else(PoisonError::into_inner);
        let promise = promises
            .values_mut()
            .find(|promise| promise.token_digest == token.digest())
            .ok_or(CoreError::PromiseUnauthorized)?;
        let now = self.clock.now();
        let receipt = promise.reject_external(error, now)?;
        Metrics::promise_settled(promise, &receipt, now);
        Ok(receipt)
    }

    async fn resolve_external_idempotent(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        _idempotency_key: &str,
        _content_digest: &str,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        self.resolve_external(context, token, value).await
    }

    async fn reject_external_idempotent(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        _idempotency_key: &str,
        _content_digest: &str,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        self.reject_external(context, token, error).await
    }

    async fn peek(
        &self,
        _context: &NodeContext,
        promise: &PromiseRef,
    ) -> Result<Option<PromiseView>, CoreError> {
        Ok(self
            .promises
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(promise)
            .map(DurablePromise::view))
    }

    async fn cancel(
        &self,
        _context: &NodeContext,
        promise: &PromiseRef,
        reason: &str,
    ) -> Result<bool, CoreError> {
        Ok(self
            .promises
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(promise)
            .is_some_and(|promise| promise.cancel(reason, self.clock.now())))
    }

    async fn await_composition(
        &self,
        _context: &NodeContext,
        _composition: PromiseCombinator,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn peek_composition(
        &self,
        _context: &NodeContext,
        composition: &PromiseCombinator,
    ) -> Result<Option<PromiseComposition>, CoreError> {
        Ok(self
            .composition
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .filter(|record| &record.composition == composition)
            .cloned())
    }
}
