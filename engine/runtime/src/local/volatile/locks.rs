use super::*;

pub struct VolatileLockPort {
    locks: Mutex<BTreeMap<String, (ExecutionRef, String, FencingToken)>>,
    ids: AtomicU64,
}

impl VolatileLockPort {
    pub fn new(_queue: Arc<VolatileJobQueue>) -> Arc<Self> {
        Arc::new(Self {
            locks: Mutex::new(BTreeMap::new()),
            ids: AtomicU64::new(0),
        })
    }
}

#[async_trait]
impl LockPort for VolatileLockPort {
    async fn acquire_or_wait(
        &self,
        _context: &NodeContext,
        request: LockAcquireRequest,
    ) -> Result<LockAcquireResult, CoreError> {
        let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        if locks.contains_key(&request.lock_key) {
            return Ok(LockAcquireResult::Waiting {
                wait_id: format!("lock-wait-{}", self.ids.fetch_add(1, Ordering::Relaxed)),
                expires_at: None,
            });
        }
        let fencing_token = FencingToken::INITIAL.next();
        locks.insert(
            request.lock_key,
            (
                request.execution,
                request.owner_token,
                fencing_token.clone(),
            ),
        );
        Ok(LockAcquireResult::Acquired {
            fencing_token,
            revision: 1,
            expires_at: request.ttl.and_then(|ttl| {
                ChronoDuration::from_std(ttl)
                    .ok()
                    .and_then(|ttl| Utc::now().checked_add_signed(ttl))
            }),
        })
    }

    async fn release(
        &self,
        _context: &NodeContext,
        lock_key: &str,
        _owner_token: &str,
        _fencing_token: &FencingToken,
    ) -> Result<(), CoreError> {
        self.locks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(lock_key);
        Ok(())
    }

    async fn release_owner(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<usize, CoreError> {
        let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        let before = locks.len();
        locks.retain(|_, (owner, _, _)| owner != execution);
        Ok(before - locks.len())
    }

    async fn cancel_wait(&self, _context: &NodeContext, _wait_id: &str) -> Result<(), CoreError> {
        Ok(())
    }
}
