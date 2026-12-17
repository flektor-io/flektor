use std::{collections::BTreeMap, fmt, str::from_utf8, sync::Mutex, time::Duration};
use tokio::runtime::Handle as RuntimeHandle;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::{
    context::{ExecutionRef, InvocationId, NodeContext, ProductScope, TransitionId},
    error::CoreError,
    node::{CombinatorLeaf, CombinatorLimits, PromiseCombinator, PromiseRef, WakeReason},
    state::{
        DurablePromise, ErrorEvent, Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, NodeClaim,
        PromiseComposition, PromiseReceipt, PromiseState, PromiseToken, PromiseView, Waiter,
        WakePayload,
    },
};
use flektor_contracts::ports::{AwakeableTokenDeliveryKey, DurablePromisePort, ResourceLifecycle};
use flektor_contracts::telemetry::Metrics;
use ring::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    rand::{SecureRandom, SystemRandom},
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, Row, Transaction, types::Json};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{sleep, timeout},
};
use zeroize::Zeroizing;

use crate::storage_postgres_implementation::{PostgresJobOutbox, PostgresStorage};

pub const DEFAULT_PROMISE_MAX_TTL: Duration = Duration::from_secs(24 * 60 * 60);
pub const MAX_PROMISE_MAX_TTL: Duration = Duration::from_secs(365 * 24 * 60 * 60);
pub const DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION: u32 = 1_000;
pub const DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE: u32 = 100_000;
pub const MAX_POSTGRES_PROMISE_EXPIRY_BATCH: usize = 256;
pub const MAX_POSTGRES_PROMISE_WAKE_BATCH: usize = 256;
const PROMISE_WAKE_POLL_INTERVAL: Duration = Duration::from_millis(100);
const PROMISE_AEAD_NONCE_BYTES: usize = 12;

/// Authenticated-encryption key for replayable awakeable bearer escrow.
///
/// The key must be supplied by the Host from its secret manager and shared by all
/// Host instances that can replay the same PostgreSQL authority. Rotating it
/// requires decrypting and re-encrypting outstanding escrow records.
pub struct PromiseEscrowKey(Zeroizing<[u8; 32]>);

impl PromiseEscrowKey {
    /// Creates an escrow key from exactly 32 secret bytes.
    #[must_use]
    pub fn new(key: [u8; 32]) -> Self {
        Self(Zeroizing::new(key))
    }

    fn encrypt(&self, token: &PromiseToken, aad: &[u8]) -> Result<Vec<u8>, CoreError> {
        let key = UnboundKey::new(&AES_256_GCM, self.0.as_ref())
            .map(LessSafeKey::new)
            .map_err(|_| CoreError::Store {
                reason: "awakeable escrow encryption failed".into(),
            })?;
        let random = SystemRandom::new();
        let mut nonce = [0_u8; PROMISE_AEAD_NONCE_BYTES];
        random.fill(&mut nonce).map_err(|_| CoreError::Store {
            reason: "awakeable escrow encryption failed".into(),
        })?;
        let mut ciphertext = Zeroizing::new(token.as_str().as_bytes().to_vec());
        key.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(aad),
            &mut *ciphertext,
        )
        .map_err(|_| CoreError::Store {
            reason: "awakeable escrow encryption failed".into(),
        })?;
        let mut encrypted = Vec::with_capacity(nonce.len() + ciphertext.len());
        encrypted.extend_from_slice(&nonce);
        encrypted.extend_from_slice(&ciphertext);
        Ok(encrypted)
    }

    fn decrypt(&self, encrypted: &[u8], aad: &[u8]) -> Result<PromiseToken, CoreError> {
        if encrypted.len() <= PROMISE_AEAD_NONCE_BYTES {
            return Err(CoreError::Store {
                reason: "awakeable escrow decryption failed".into(),
            });
        }
        let mut nonce = [0_u8; PROMISE_AEAD_NONCE_BYTES];
        nonce.copy_from_slice(&encrypted[..PROMISE_AEAD_NONCE_BYTES]);
        let key = UnboundKey::new(&AES_256_GCM, self.0.as_ref())
            .map(LessSafeKey::new)
            .map_err(|_| CoreError::Store {
                reason: "awakeable escrow decryption failed".into(),
            })?;
        let mut ciphertext = Zeroizing::new(encrypted[PROMISE_AEAD_NONCE_BYTES..].to_vec());
        let plaintext = key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(aad),
                &mut ciphertext,
            )
            .map_err(|_| CoreError::Store {
                reason: "awakeable escrow decryption failed".into(),
            })?;
        let token = from_utf8(plaintext).map_err(|_| CoreError::Store {
            reason: "awakeable escrow decryption failed".into(),
        })?;
        PromiseToken::parse(token)
    }
}

impl fmt::Debug for PromiseEscrowKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PromiseEscrowKey(*****)")
    }
}

/// Operational limits applied by the PostgreSQL promise provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PromiseLimits {
    pub max_ttl: Duration,
    pub max_pending_per_execution: u32,
    pub max_pending_per_scope: u32,
}

impl PromiseLimits {
    /// Validates configured limits against the provider's hard safety bounds.
    pub fn new(
        max_ttl: Duration,
        max_pending_per_execution: u32,
        max_pending_per_scope: u32,
    ) -> Result<Self, CoreError> {
        if max_ttl.is_zero() || max_ttl > MAX_PROMISE_MAX_TTL {
            return Err(CoreError::PromiseLimitExceeded {
                max: MAX_PROMISE_MAX_TTL.as_secs() as usize,
            });
        }
        if max_pending_per_execution == 0
            || max_pending_per_execution > DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION
        {
            return Err(CoreError::PromiseLimitExceeded {
                max: DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION as usize,
            });
        }
        if max_pending_per_scope == 0
            || max_pending_per_scope > DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE
        {
            return Err(CoreError::PromiseLimitExceeded {
                max: DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE as usize,
            });
        }
        Ok(Self {
            max_ttl,
            max_pending_per_execution,
            max_pending_per_scope,
        })
    }
}

impl Default for PromiseLimits {
    fn default() -> Self {
        Self {
            max_ttl: DEFAULT_PROMISE_MAX_TTL,
            max_pending_per_execution: DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION,
            max_pending_per_scope: DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE,
        }
    }
}

/// PostgreSQL implementation of the durable promise and awakeable contract.
pub struct PostgresPromiseStore {
    storage: PostgresStorage,
    limits: PromiseLimits,
    escrow_key: PromiseEscrowKey,
}

struct PromiseWakeTask {
    cancellation: watch::Sender<bool>,
    handle: JoinHandle<Result<(), CoreError>>,
}

/// Host-managed consumer that moves durable promise wakes into the PostgreSQL job outbox.
///
/// Each wake job and its delivered marker commit in one transaction. The internal job outbox
/// relay can then publish the job independently, including after a Host restart.
pub struct PostgresPromiseWakeResource {
    storage: PostgresStorage,
    task: Mutex<Option<PromiseWakeTask>>,
}

impl PostgresPromiseWakeResource {
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self {
            storage,
            task: Mutex::new(None),
        }
    }

    /// Dispatches one bounded page, which is also useful for deterministic service checks.
    pub async fn dispatch_pending(&self, limit: usize) -> Result<usize, CoreError> {
        Self::dispatch_pending_on(&self.storage, limit).await
    }

    async fn dispatch_pending_on(
        storage: &PostgresStorage,
        limit: usize,
    ) -> Result<usize, CoreError> {
        if limit > MAX_POSTGRES_PROMISE_WAKE_BATCH {
            return Err(CoreError::InvalidCommand {
                reason: "promise wake batch exceeds the configured bound".into(),
            });
        }
        if limit == 0 {
            return Ok(0);
        }
        let limit = i64::try_from(limit).map_err(|_| CoreError::InvalidCommand {
            reason: "promise wake batch exceeds the configured bound".into(),
        })?;
        let mut transaction = storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "SELECT wake_id, organization_id, project_id, environment,
                    waiter_execution_id, waiter_run_id, waiter_invocation_id,
                    created_at
             FROM flektor_promise_wake_outbox
             WHERE delivered_at IS NULL
             ORDER BY created_at, wake_id
             LIMIT $1 FOR UPDATE SKIP LOCKED",
        )
        .bind(limit)
        .fetch_all(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let mut dispatched = 0;
        for row in rows {
            let wake_id: i64 = row.try_get("wake_id").map_err(PostgresStorage::core_sqlx)?;
            let scope = ProductScope {
                organization_id: row
                    .try_get("organization_id")
                    .map_err(PostgresStorage::core_sqlx)?,
                project_id: row
                    .try_get("project_id")
                    .map_err(PostgresStorage::core_sqlx)?,
                environment: row
                    .try_get("environment")
                    .map_err(PostgresStorage::core_sqlx)?,
            };
            scope.validate()?;
            let execution = ExecutionRef::new(
                row.try_get::<String, _>("waiter_execution_id")
                    .map_err(PostgresStorage::core_sqlx)?,
                row.try_get::<String, _>("waiter_run_id")
                    .map_err(PostgresStorage::core_sqlx)?,
            )?;
            let invocation_id: String = row
                .try_get("waiter_invocation_id")
                .map_err(PostgresStorage::core_sqlx)?;
            let created_at: DateTime<Utc> = row
                .try_get("created_at")
                .map_err(PostgresStorage::core_sqlx)?;
            let view = storage
                .load_view_on(&mut transaction, &execution, false)
                .await?;
            let Some(view) = view else {
                Self::mark_wake_delivered(&mut transaction, wake_id, Utc::now()).await?;
                continue;
            };
            if view.execution != execution || view.metadata.scope != scope {
                return Err(CoreError::ExecutionConflict);
            }
            let Some(pending_node) =
                view.pending_invocations
                    .iter()
                    .find_map(|(pending_node, pending_invocation)| {
                        (pending_invocation == &invocation_id).then_some(pending_node)
                    })
            else {
                Self::mark_wake_delivered(&mut transaction, wake_id, Utc::now()).await?;
                continue;
            };
            if view.status.is_terminal() {
                Self::mark_wake_delivered(&mut transaction, wake_id, Utc::now()).await?;
                continue;
            }
            let Some(node) = view
                .definition
                .nodes
                .iter()
                .find(|node| node.id == *pending_node)
            else {
                Self::mark_wake_delivered(&mut transaction, wake_id, Utc::now()).await?;
                continue;
            };
            let wake_identity = format!("promise-wake-{wake_id}");
            let job = Job {
                schema_version: NORMALIZED_SCHEMA_VERSION,
                execution,
                invocation_id: InvocationId::new(invocation_id)?,
                namespace: view.metadata.namespace.clone(),
                environment: view.metadata.environment.clone(),
                enqueued_at: Some(created_at),
                generation: view.generation,
                definition_hash: view.definition_hash,
                transition_id: TransitionId::new(wake_identity)?,
                node: JobNodeRef::try_from(node)?,
                kind: JobKind::Wake {
                    reason: WakeReason::Promise,
                    payload: WakePayload::default(),
                },
            };
            PostgresJobOutbox::enqueue_on(
                &mut transaction,
                &scope,
                &job,
                Duration::ZERO,
                created_at,
            )
            .await?;
            Self::mark_wake_delivered(&mut transaction, wake_id, Utc::now()).await?;
            dispatched += 1;
        }
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(dispatched)
    }

    async fn mark_wake_delivered(
        transaction: &mut Transaction<'_, Postgres>,
        wake_id: i64,
        delivered_at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "UPDATE flektor_promise_wake_outbox SET delivered_at = $2
             WHERE wake_id = $1 AND delivered_at IS NULL",
        )
        .bind(wake_id)
        .bind(delivered_at)
        .execute(&mut **transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn run(
        storage: PostgresStorage,
        mut cancellation: watch::Receiver<bool>,
    ) -> Result<(), CoreError> {
        loop {
            tokio::select! {
                changed = cancellation.changed() => {
                    if changed.is_err() || *cancellation.borrow() {
                        return Ok(());
                    }
                }
                () = sleep(PROMISE_WAKE_POLL_INTERVAL) => {}
            }
            Self::dispatch_pending_on(&storage, MAX_POSTGRES_PROMISE_WAKE_BATCH).await?;
        }
    }
}

#[async_trait]
impl ResourceLifecycle for PostgresPromiseWakeResource {
    fn start(&self) -> Result<(), CoreError> {
        let runtime = RuntimeHandle::try_current().map_err(|_| CoreError::Store {
            reason: "promise wake runtime is unavailable".into(),
        })?;
        let mut task = self.task.lock().map_err(|_| CoreError::Store {
            reason: "promise wake resource state is unavailable".into(),
        })?;
        if task.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "promise wake resource is already started".into(),
            });
        }
        let (cancellation, receiver) = watch::channel(false);
        let storage = self.storage.clone();
        let handle = runtime.spawn(Self::run(storage, receiver));
        *task = Some(PromiseWakeTask {
            cancellation,
            handle,
        });
        Ok(())
    }

    fn name(&self) -> &str {
        "postgres-promise-wake-consumer"
    }

    fn quiesce(&self) {
        if let Ok(task) = self.task.lock()
            && let Some(task) = task.as_ref()
        {
            task.cancellation.send_replace(true);
        }
    }

    async fn health(&self) -> Result<(), CoreError> {
        let task = self.task.lock().map_err(|_| CoreError::Store {
            reason: "promise wake resource state is unavailable".into(),
        })?;
        if task.as_ref().is_some_and(|task| !task.handle.is_finished()) {
            Ok(())
        } else {
            Err(CoreError::Store {
                reason: "promise wake consumer is unavailable".into(),
            })
        }
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        let task = self
            .task
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "promise wake resource state is unavailable".into(),
            })?
            .take();
        let Some(mut task) = task else {
            return Ok(());
        };
        task.cancellation.send_replace(true);
        match timeout(deadline, &mut task.handle).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(CoreError::Store {
                reason: "promise wake consumer task failed".into(),
            }),
            Err(_) => {
                task.handle.abort();
                let _ = task.handle.await;
                Err(CoreError::Store {
                    reason: "promise wake consumer shutdown timed out".into(),
                })
            }
        }
    }
}

impl PostgresPromiseStore {
    /// Creates a provider with the RFC defaults for TTL and pending promises.
    #[must_use]
    pub fn new(storage: PostgresStorage, escrow_key: PromiseEscrowKey) -> Self {
        Self {
            storage,
            limits: PromiseLimits::default(),
            escrow_key,
        }
    }

    /// Creates a provider with validated operational limits.
    pub fn with_limits(
        storage: PostgresStorage,
        escrow_key: PromiseEscrowKey,
        limits: PromiseLimits,
    ) -> Result<Self, CoreError> {
        let limits = PromiseLimits::new(
            limits.max_ttl,
            limits.max_pending_per_execution,
            limits.max_pending_per_scope,
        )?;
        Ok(Self {
            storage,
            limits,
            escrow_key,
        })
    }

    /// Expires a bounded page of due promises and creates wake obligations in the same transaction.
    pub async fn expire_due(&self) -> Result<usize, CoreError> {
        let now = Utc::now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "SELECT organization_id, project_id, environment, execution_id, run_id,
                    promise_name, promise_json
             FROM flektor_promises
             WHERE status = 'pending' AND expires_at <= $1
             ORDER BY expires_at, execution_id, run_id, promise_name
             LIMIT $2 FOR UPDATE SKIP LOCKED",
        )
        .bind(now)
        .bind(
            i64::try_from(MAX_POSTGRES_PROMISE_EXPIRY_BATCH)
                .map_err(|_| CoreError::InvalidFencing)?,
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let mut expired_count = 0;
        for row in rows {
            let scope = ProductScope::new(
                row.try_get::<String, _>("organization_id")
                    .map_err(PostgresStorage::core_sqlx)?,
                row.try_get::<String, _>("project_id")
                    .map_err(PostgresStorage::core_sqlx)?,
                row.try_get::<String, _>("environment")
                    .map_err(PostgresStorage::core_sqlx)?,
            )?;
            let promise_json: Json<Value> = row
                .try_get("promise_json")
                .map_err(PostgresStorage::core_sqlx)?;
            let mut promise: DurablePromise = PostgresStorage::decode(promise_json.0)?;
            if let Some(waiters) = promise.expire(now) {
                let receipt = PromiseReceipt {
                    promise: promise.promise.clone(),
                    duplicate: false,
                    waiters,
                };
                Self::persist_promise(&mut tx, &scope, &promise, Some(&receipt), now).await?;
                Self::append_wakes(&mut tx, &scope, &receipt, now).await?;
                Self::delete_escrow_for_promise(&mut tx, &scope, &promise.promise).await?;
                expired_count += 1;
            }
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(expired_count)
    }

    async fn find_promise(
        connection: &mut PgConnection,
        scope: &ProductScope,
        promise: &PromiseRef,
        for_update: bool,
    ) -> Result<Option<DurablePromise>, CoreError> {
        let query = if for_update {
            "SELECT promise_json FROM flektor_promises
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND promise_name = $6 FOR UPDATE"
        } else {
            "SELECT promise_json FROM flektor_promises
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND promise_name = $6"
        };
        let row = sqlx::query(query)
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(promise.execution.execution_id.as_str())
            .bind(promise.execution.run_id.as_str())
            .bind(&promise.name)
            .fetch_optional(connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        row.map(|row| {
            let promise_json: Json<Value> = row
                .try_get("promise_json")
                .map_err(PostgresStorage::core_sqlx)?;
            PostgresStorage::decode(promise_json.0)
        })
        .transpose()
    }

    async fn find_by_token(
        connection: &mut PgConnection,
        scope: &ProductScope,
        token: &PromiseToken,
    ) -> Result<Option<DurablePromise>, CoreError> {
        let row = sqlx::query(
            "SELECT promise_json FROM flektor_promises
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND token_digest = $4 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(token.digest())
        .fetch_optional(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        row.map(|row| {
            let promise_json: Json<Value> = row
                .try_get("promise_json")
                .map_err(PostgresStorage::core_sqlx)?;
            PostgresStorage::decode(promise_json.0)
        })
        .transpose()
    }

    async fn persist_promise(
        connection: &mut PgConnection,
        scope: &ProductScope,
        promise: &DurablePromise,
        receipt: Option<&PromiseReceipt>,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let promise_json = PostgresStorage::encode(promise)?;
        let receipt_json = receipt.map(PostgresStorage::encode).transpose()?;
        sqlx::query(
            "UPDATE flektor_promises SET status = $1, fingerprint = $2, expires_at = $3,
                    promise_json = $4, receipt_json = COALESCE($5, receipt_json)
             WHERE organization_id = $6 AND project_id = $7 AND environment = $8
               AND execution_id = $9 AND run_id = $10 AND promise_name = $11",
        )
        .bind(Self::status(&promise.state))
        .bind(Self::fingerprint(&promise.state)?)
        .bind(promise.expires_at)
        .bind(Json(promise_json))
        .bind(receipt_json.map(Json))
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(promise.promise.execution.execution_id.as_str())
        .bind(promise.promise.execution.run_id.as_str())
        .bind(&promise.promise.name)
        .execute(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if !promise.state.is_pending() {
            Self::refresh_compositions_for_promise(connection, scope, &promise.promise, now)
                .await?;
        }
        Ok(())
    }

    async fn refresh_compositions_for_promise(
        connection: &mut PgConnection,
        scope: &ProductScope,
        promise_ref: &PromiseRef,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let rows = sqlx::query(
            "SELECT composition.execution_id, composition.run_id, composition.digest,
                    composition.composition_json
             FROM flektor_promise_compositions AS composition
             JOIN flektor_promise_composition_leaves AS leaf
               ON leaf.organization_id = composition.organization_id
              AND leaf.project_id = composition.project_id
              AND leaf.environment = composition.environment
              AND leaf.execution_id = composition.execution_id
              AND leaf.run_id = composition.run_id
              AND leaf.digest = composition.digest
             WHERE leaf.organization_id = $1 AND leaf.project_id = $2 AND leaf.environment = $3
               AND leaf.promise_execution_id = $4 AND leaf.promise_run_id = $5
               AND leaf.promise_name = $6
             FOR UPDATE OF composition",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(promise_ref.execution.execution_id.as_str())
        .bind(promise_ref.execution.run_id.as_str())
        .bind(&promise_ref.name)
        .fetch_all(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        for row in rows {
            let execution_id: String = row
                .try_get("execution_id")
                .map_err(PostgresStorage::core_sqlx)?;
            let run_id: String = row.try_get("run_id").map_err(PostgresStorage::core_sqlx)?;
            let digest: String = row.try_get("digest").map_err(PostgresStorage::core_sqlx)?;
            let composition_json: Json<Value> = row
                .try_get("composition_json")
                .map_err(PostgresStorage::core_sqlx)?;
            let mut record: PromiseComposition = PostgresStorage::decode(composition_json.0)?;
            let mut settled = BTreeMap::new();
            for leaf in record.composition.leaves() {
                let CombinatorLeaf::Promise(leaf_ref) = leaf else {
                    continue;
                };
                if let Some(promise) =
                    Self::find_promise(connection, scope, &leaf_ref, false).await?
                    && let Some(outcome) = promise.settle_outcome()
                {
                    settled.insert(leaf_ref, outcome);
                }
            }
            let completed = record.reevaluate(settled, now);
            if completed {
                let execution = ExecutionRef::new(execution_id.clone(), run_id.clone())?;
                let synthetic = PromiseRef::new(execution, format!("composition:{digest}"))?;
                let receipt = PromiseReceipt {
                    promise: synthetic,
                    duplicate: false,
                    waiters: record.take_pending_wakes(),
                };
                Self::append_wakes(connection, scope, &receipt, now).await?;
                sqlx::query(
                    "DELETE FROM flektor_promise_composition_leaves
                     WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                       AND execution_id = $4 AND run_id = $5 AND digest = $6",
                )
                .bind(&scope.organization_id)
                .bind(&scope.project_id)
                .bind(&scope.environment)
                .bind(receipt.promise.execution.execution_id.as_str())
                .bind(receipt.promise.execution.run_id.as_str())
                .bind(&digest)
                .execute(&mut *connection)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            }
            sqlx::query(
                "UPDATE flektor_promise_compositions SET composition_json = $1
                 WHERE organization_id = $2 AND project_id = $3 AND environment = $4
                   AND execution_id = $5 AND run_id = $6 AND digest = $7",
            )
            .bind(Json(PostgresStorage::encode(&record)?))
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(&execution_id)
            .bind(&run_id)
            .bind(&digest)
            .execute(&mut *connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        }
        Ok(())
    }

    async fn append_wakes(
        connection: &mut PgConnection,
        scope: &ProductScope,
        receipt: &PromiseReceipt,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        for waiter in &receipt.waiters {
            sqlx::query(
                "INSERT INTO flektor_promise_wake_outbox
                 (organization_id, project_id, environment,
                  promise_execution_id, promise_run_id, promise_name,
                  waiter_execution_id, waiter_run_id, waiter_invocation_id, waiter_node, created_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                 ON CONFLICT DO NOTHING",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(receipt.promise.execution.execution_id.as_str())
            .bind(receipt.promise.execution.run_id.as_str())
            .bind(&receipt.promise.name)
            .bind(waiter.execution.execution_id.as_str())
            .bind(waiter.execution.run_id.as_str())
            .bind(&waiter.invocation_id)
            .bind(&waiter.node)
            .bind(now)
            .execute(&mut *connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        }
        Ok(())
    }

    async fn append_audit(
        connection: &mut PgConnection,
        scope: &ProductScope,
        operation: &'static str,
        outcome: &'static str,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "INSERT INTO flektor_promise_audit
             (organization_id, project_id, environment, operation, outcome, occurred_at)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(operation)
        .bind(outcome)
        .bind(now)
        .execute(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn lock_scope(
        connection: &mut PgConnection,
        scope: &ProductScope,
    ) -> Result<(), CoreError> {
        let scope_key = serde_json::to_string(scope).map_err(|_| CoreError::Store {
            reason: "PostgreSQL serialization failed".into(),
        })?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(scope_key)
            .execute(connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn validate_scope_execution(
        connection: &mut PgConnection,
        scope: &ProductScope,
        execution: &ExecutionRef,
        for_update: bool,
    ) -> Result<bool, CoreError> {
        let query = if for_update {
            "SELECT 1 FROM flektor_executions
             WHERE execution_id = $1 AND run_id = $2
               AND organization_id = $3 AND project_id = $4 AND environment = $5 FOR UPDATE"
        } else {
            "SELECT 1 FROM flektor_executions
             WHERE execution_id = $1 AND run_id = $2
               AND organization_id = $3 AND project_id = $4 AND environment = $5"
        };
        Ok(sqlx::query(query)
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .fetch_optional(connection)
            .await
            .map_err(PostgresStorage::core_sqlx)?
            .is_some())
    }

    async fn validate_claim(
        connection: &mut PgConnection,
        context: &NodeContext,
        claim: &NodeClaim,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        if claim.execution != context.execution.execution
            || claim.invocation_id != context.execution.invocation_id
            || claim.expires_at <= now
        {
            return Err(CoreError::ExecutionConflict);
        }
        let row = sqlx::query(
            "SELECT 1 FROM flektor_node_claims
             WHERE execution_id = $1 AND run_id = $2 AND invocation_id = $3
               AND node = $4 AND generation = $5 AND owner_id = $6
               AND engine_instance_id IS NOT DISTINCT FROM $7
               AND engine_epoch IS NOT DISTINCT FROM $8
               AND fencing_token = $9 AND expires_at > $10 FOR UPDATE",
        )
        .bind(claim.execution.execution_id.as_str())
        .bind(claim.execution.run_id.as_str())
        .bind(&claim.invocation_id)
        .bind(&claim.node)
        .bind(claim.generation)
        .bind(&claim.owner_id)
        .bind(&claim.engine_instance_id)
        .bind(PostgresStorage::checked_epoch(claim.engine_epoch)?)
        .bind(i64::try_from(claim.fencing_token.0).map_err(|_| CoreError::InvalidFencing)?)
        .bind(now)
        .fetch_optional(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if row.is_none() {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(())
    }

    async fn create_in_transaction(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        scope: &ProductScope,
        promise_ref: PromiseRef,
        expires_in: Option<Duration>,
        now: DateTime<Utc>,
    ) -> Result<(DurablePromise, Option<PromiseToken>), CoreError> {
        Self::lock_scope(tx, scope).await?;
        if !Self::validate_scope_execution(tx, scope, &promise_ref.execution, true).await? {
            return Err(CoreError::PromiseNotFound);
        }
        if let Some(existing) = Self::find_promise(tx, scope, &promise_ref, true).await? {
            return Ok((existing, None));
        }
        let pending_execution: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM flektor_promises
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND status = 'pending'",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(promise_ref.execution.execution_id.as_str())
        .bind(promise_ref.execution.run_id.as_str())
        .fetch_one(&mut **tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if pending_execution >= i64::from(self.limits.max_pending_per_execution) {
            return Err(CoreError::PromiseLimitExceeded {
                max: self.limits.max_pending_per_execution as usize,
            });
        }
        let pending_scope: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM flektor_promises
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND status = 'pending'",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .fetch_one(&mut **tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if pending_scope >= i64::from(self.limits.max_pending_per_scope) {
            return Err(CoreError::PromiseLimitExceeded {
                max: self.limits.max_pending_per_scope as usize,
            });
        }
        let token = PromiseToken::generate();
        let durable = DurablePromise::new(promise_ref.clone(), &token, now, expires_in)?;
        let promise_json = PostgresStorage::encode(&durable)?;
        sqlx::query(
            "INSERT INTO flektor_promises
             (organization_id, project_id, environment, execution_id, run_id, promise_name,
              token_digest, status, created_at, expires_at, promise_json)
             VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending', $8, $9, $10)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(promise_ref.execution.execution_id.as_str())
        .bind(promise_ref.execution.run_id.as_str())
        .bind(&promise_ref.name)
        .bind(durable.token_digest.clone())
        .bind(now)
        .bind(durable.expires_at)
        .bind(Json(promise_json))
        .execute(&mut **tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok((durable, Some(token)))
    }

    fn escrow_aad(
        scope: &ProductScope,
        key: &AwakeableTokenDeliveryKey,
        promise: &PromiseRef,
    ) -> Result<Vec<u8>, CoreError> {
        serde_json::to_vec(&(scope, key, promise)).map_err(|_| CoreError::Store {
            reason: "awakeable escrow serialization failed".into(),
        })
    }

    fn status(state: &PromiseState) -> &'static str {
        match state {
            PromiseState::Pending { .. } => "pending",
            PromiseState::Resolved { .. } => "resolved",
            PromiseState::Rejected { .. } => "rejected",
            PromiseState::Expired { .. } => "expired",
            PromiseState::Cancelled { .. } => "cancelled",
        }
    }

    fn fingerprint(state: &PromiseState) -> Result<Option<String>, CoreError> {
        let bytes = match state {
            PromiseState::Resolved { fingerprint, .. } => return Ok(Some(fingerprint.clone())),
            PromiseState::Rejected { error, .. } => {
                serde_json::to_vec(error).map_err(|_| CoreError::Store {
                    reason: "PostgreSQL serialization failed".into(),
                })?
            }
            _ => return Ok(None),
        };
        Ok(Some(format!(
            "sha256:{}",
            hex::encode(Sha256::digest(bytes))
        )))
    }

    fn check_ttl(&self, expires_in: Option<Duration>) -> Result<(), CoreError> {
        if expires_in.is_some_and(|ttl| ttl.is_zero() || ttl > self.limits.max_ttl) {
            return Err(CoreError::PromiseLimitExceeded {
                max: usize::try_from(self.limits.max_ttl.as_millis()).unwrap_or(usize::MAX),
            });
        }
        Ok(())
    }

    fn waiter(context: &NodeContext) -> Result<Waiter, CoreError> {
        let execution = context.execution.execution_ref()?;
        Ok(Waiter::from_parts(
            execution,
            context.execution.invocation_id.clone(),
            context.execution.invocation_id.clone(),
            None,
        ))
    }

    fn callback_key_digest(
        idempotency_key: &str,
        content_digest: &str,
    ) -> Result<String, CoreError> {
        if idempotency_key.trim().is_empty()
            || idempotency_key.len() > 256
            || content_digest.len() != 71
            || !content_digest.starts_with("sha256:")
            || !content_digest.as_bytes()[7..]
                .iter()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(CoreError::InvalidCommand {
                reason: "promise callback identity is invalid".into(),
            });
        }
        Ok(format!(
            "sha256:{}",
            hex::encode(Sha256::digest(idempotency_key.as_bytes()))
        ))
    }

    async fn find_external_callback_receipt(
        connection: &mut PgConnection,
        scope: &ProductScope,
        idempotency_key_digest: &str,
    ) -> Result<Option<(String, String, PromiseReceipt)>, CoreError> {
        let row = sqlx::query(
            "SELECT token_digest, content_digest, receipt_json
             FROM flektor_promise_callback_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND idempotency_key_digest = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(idempotency_key_digest)
        .fetch_optional(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        row.map(|row| {
            let token_digest: String = row
                .try_get("token_digest")
                .map_err(PostgresStorage::core_sqlx)?;
            let content_digest: String = row
                .try_get("content_digest")
                .map_err(PostgresStorage::core_sqlx)?;
            let receipt_json: Json<Value> = row
                .try_get("receipt_json")
                .map_err(PostgresStorage::core_sqlx)?;
            let receipt = PostgresStorage::decode(receipt_json.0)?;
            Ok((token_digest, content_digest, receipt))
        })
        .transpose()
    }

    async fn insert_external_callback_receipt(
        connection: &mut PgConnection,
        scope: &ProductScope,
        idempotency_key_digest: &str,
        token_digest: &str,
        content_digest: &str,
        receipt: &PromiseReceipt,
        now: DateTime<Utc>,
    ) -> Result<bool, CoreError> {
        let receipt_json = PostgresStorage::encode(receipt)?;
        let result = sqlx::query(
            "INSERT INTO flektor_promise_callback_receipts (
                 organization_id, project_id, environment, idempotency_key_digest,
                 token_digest, content_digest, execution_id, run_id, promise_name,
                 receipt_json, created_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
             ON CONFLICT (organization_id, project_id, environment, idempotency_key_digest)
             DO NOTHING",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(idempotency_key_digest)
        .bind(token_digest)
        .bind(content_digest)
        .bind(receipt.promise.execution.execution_id.as_str())
        .bind(receipt.promise.execution.run_id.as_str())
        .bind(&receipt.promise.name)
        .bind(Json(receipt_json))
        .bind(now)
        .execute(&mut *connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(result.rows_affected() == 1)
    }

    async fn settle(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        settlement: PromiseSettlement,
        external: bool,
        callback_identity: Option<(&str, &str)>,
    ) -> Result<PromiseReceipt, CoreError> {
        let scope = &context.execution.scope;
        scope.validate()?;
        let now = context.authority_now();
        let operation = settlement.operation();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let callback_identity = callback_identity
            .map(|(key, digest)| {
                Self::callback_key_digest(key, digest)
                    .map(|key_digest| (key_digest, digest.to_string()))
            })
            .transpose()?;
        let token_digest = token.digest();
        let Some(mut promise) = Self::find_by_token(&mut tx, scope, token).await? else {
            if external {
                Self::append_audit(&mut tx, scope, operation, "denied", now).await?;
                tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            }
            return Err(CoreError::PromiseUnauthorized);
        };
        if promise
            .expires_at
            .is_some_and(|expires_at| expires_at <= now)
            && promise.state.is_pending()
        {
            let waiters = promise.expire(now).unwrap_or_default();
            let receipt = PromiseReceipt {
                promise: promise.promise.clone(),
                duplicate: false,
                waiters,
            };
            Self::persist_promise(&mut tx, scope, &promise, Some(&receipt), now).await?;
            Self::append_wakes(&mut tx, scope, &receipt, now).await?;
            Self::delete_escrow_for_promise(&mut tx, scope, &promise.promise).await?;
            if external {
                Self::append_audit(&mut tx, scope, operation, "expired", now).await?;
            }
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Err(if external {
                CoreError::PromiseUnauthorized
            } else {
                CoreError::PromiseExpired
            });
        }
        if let Some((key_digest, content_digest)) = &callback_identity
            && let Some((stored_token_digest, stored_content_digest, mut receipt)) =
                Self::find_external_callback_receipt(&mut tx, scope, key_digest).await?
        {
            if stored_token_digest == token_digest && stored_content_digest == *content_digest {
                receipt.duplicate = true;
                if external {
                    Self::append_audit(&mut tx, scope, operation, "duplicate", now).await?;
                }
                tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
                return Ok(receipt);
            }
            if external {
                Self::append_audit(&mut tx, scope, operation, "conflict", now).await?;
            }
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Err(CoreError::PromiseConflict);
        }
        let result = match settlement {
            PromiseSettlement::Resolve(value) => promise.resolve(value, now),
            PromiseSettlement::Reject(error) => promise.reject_idempotent(error, now),
        };
        if promise.state.is_pending() {
            return result;
        }
        if let Ok(receipt) = &result {
            if !receipt.duplicate {
                Self::persist_promise(&mut tx, scope, &promise, Some(receipt), now).await?;
                Self::append_wakes(&mut tx, scope, receipt, now).await?;
                Self::delete_escrow_for_promise(&mut tx, scope, &promise.promise).await?;
            }
            if let Some((key_digest, content_digest)) = &callback_identity {
                let inserted = Self::insert_external_callback_receipt(
                    &mut tx,
                    scope,
                    key_digest,
                    &token_digest,
                    content_digest,
                    receipt,
                    now,
                )
                .await?;
                if !inserted {
                    let Some((stored_token_digest, stored_content_digest, mut stored_receipt)) =
                        Self::find_external_callback_receipt(&mut tx, scope, key_digest).await?
                    else {
                        return Err(CoreError::Store {
                            reason: "promise callback receipt disappeared during settlement".into(),
                        });
                    };
                    tx.rollback().await.map_err(PostgresStorage::core_sqlx)?;
                    if stored_token_digest == token_digest
                        && stored_content_digest == *content_digest
                    {
                        stored_receipt.duplicate = true;
                        return Ok(stored_receipt);
                    }
                    return Err(CoreError::PromiseConflict);
                }
            }
        } else if matches!(promise.state, PromiseState::Expired { .. }) {
            let waiters = promise.take_pending_wakes();
            let receipt = PromiseReceipt {
                promise: promise.promise.clone(),
                duplicate: false,
                waiters,
            };
            Self::persist_promise(&mut tx, scope, &promise, Some(&receipt), now).await?;
            Self::append_wakes(&mut tx, scope, &receipt, now).await?;
            Self::delete_escrow_for_promise(&mut tx, scope, &promise.promise).await?;
        }
        if external {
            Self::append_audit(
                &mut tx,
                scope,
                operation,
                if result.is_ok() {
                    "accepted"
                } else {
                    "conflict"
                },
                now,
            )
            .await?;
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        if let Ok(receipt) = &result {
            Metrics::promise_settled(&promise, receipt, now);
        }
        result.map(|mut receipt| {
            if receipt.duplicate && callback_identity.is_none() {
                receipt.waiters.clear();
            }
            receipt
        })
    }

    async fn delete_escrow_for_promise(
        connection: &mut PgConnection,
        scope: &ProductScope,
        promise: &PromiseRef,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "DELETE FROM flektor_awakeable_token_escrow
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND promise_name = $6",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(promise.execution.execution_id.as_str())
        .bind(promise.execution.run_id.as_str())
        .bind(&promise.name)
        .execute(connection)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn settle_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        promise_ref: &PromiseRef,
        settlement: PromiseSettlement,
    ) -> Result<PromiseReceipt, CoreError> {
        let scope = &context.execution.scope;
        scope.validate()?;
        if promise_ref.execution != context.execution.execution {
            return Err(CoreError::PromiseUnauthorized);
        }
        let now = context.authority_now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Self::validate_claim(&mut tx, context, claim, now).await?;
        let mut promise = Self::find_promise(&mut tx, scope, promise_ref, true)
            .await?
            .ok_or(CoreError::PromiseNotFound)?;
        let result = match settlement {
            PromiseSettlement::Resolve(value) => promise.resolve(value, now),
            PromiseSettlement::Reject(error) => promise.reject_idempotent(error, now),
        };
        if let Ok(receipt) = &result {
            if !receipt.duplicate {
                Self::persist_promise(&mut tx, scope, &promise, Some(receipt), now).await?;
                Self::append_wakes(&mut tx, scope, receipt, now).await?;
                Self::delete_escrow_for_promise(&mut tx, scope, promise_ref).await?;
            }
        } else if matches!(promise.state, PromiseState::Expired { .. }) {
            let receipt = PromiseReceipt {
                promise: promise_ref.clone(),
                duplicate: false,
                waiters: promise.take_pending_wakes(),
            };
            Self::persist_promise(&mut tx, scope, &promise, Some(&receipt), now).await?;
            Self::append_wakes(&mut tx, scope, &receipt, now).await?;
            Self::delete_escrow_for_promise(&mut tx, scope, promise_ref).await?;
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        if let Ok(receipt) = &result {
            Metrics::promise_settled(&promise, receipt, now);
        }
        result
    }
}

enum PromiseSettlement {
    Resolve(Value),
    Reject(ErrorEvent),
}

impl PromiseSettlement {
    fn operation(&self) -> &'static str {
        match self {
            Self::Resolve(_) => "resolve",
            Self::Reject(_) => "reject",
        }
    }
}

#[async_trait]
impl DurablePromisePort for PostgresPromiseStore {
    async fn create(
        &self,
        context: &NodeContext,
        promise_ref: PromiseRef,
        expires_in: Option<Duration>,
    ) -> Result<(DurablePromise, Option<PromiseToken>), CoreError> {
        let scope = &context.execution.scope;
        scope.validate()?;
        promise_ref.validate()?;
        self.check_ttl(expires_in)?;
        let now = context.authority_now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let created = self
            .create_in_transaction(&mut tx, scope, promise_ref, expires_in, now)
            .await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(created)
    }

    async fn await_promise(
        &self,
        context: &NodeContext,
        promise_ref: &PromiseRef,
        _timeout: Option<Duration>,
    ) -> Result<(), CoreError> {
        let scope = &context.execution.scope;
        scope.validate()?;
        let now = context.authority_now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let Some(mut promise) = Self::find_promise(&mut tx, scope, promise_ref, true).await? else {
            return Err(CoreError::PromiseNotFound);
        };
        if !promise.state.is_pending() {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(());
        }
        if promise
            .expires_at
            .is_some_and(|expires_at| expires_at <= now)
        {
            let receipt = PromiseReceipt {
                promise: promise_ref.clone(),
                duplicate: false,
                waiters: promise.expire(now).unwrap_or_default(),
            };
            Self::persist_promise(&mut tx, scope, &promise, Some(&receipt), now).await?;
            Self::append_wakes(&mut tx, scope, &receipt, now).await?;
            Self::delete_escrow_for_promise(&mut tx, scope, promise_ref).await?;
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(());
        }
        let waiter = Self::waiter(context)?;
        promise.add_waiter(waiter, now)?;
        Self::persist_promise(&mut tx, scope, &promise, None, now).await?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn resolve(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        self.settle(
            context,
            token,
            PromiseSettlement::Resolve(value),
            false,
            None,
        )
        .await
    }

    async fn reject(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        self.settle(
            context,
            token,
            PromiseSettlement::Reject(error),
            false,
            None,
        )
        .await
    }

    async fn resolve_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        promise: &PromiseRef,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        self.settle_owned(context, claim, promise, PromiseSettlement::Resolve(value))
            .await
    }

    async fn reject_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        promise: &PromiseRef,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        self.settle_owned(context, claim, promise, PromiseSettlement::Reject(error))
            .await
    }

    async fn create_awakeable_owned(
        &self,
        context: &NodeContext,
        claim: &NodeClaim,
        key: &AwakeableTokenDeliveryKey,
        promise_ref: PromiseRef,
        expires_in: Option<Duration>,
    ) -> Result<(), CoreError> {
        let scope = &context.execution.scope;
        scope.validate()?;
        promise_ref.validate()?;
        self.check_ttl(expires_in)?;
        if key.execution != promise_ref.execution
            || key.execution != context.execution.execution
            || key.invocation_id != context.execution.invocation_id
        {
            return Err(CoreError::ExecutionConflict);
        }
        let now = context.authority_now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Self::validate_claim(&mut tx, context, claim, now).await?;
        let command_index = i64::from(key.command_index);
        let existing = sqlx::query(
            "SELECT promise_name, expires_at, created_at FROM flektor_awakeable_token_escrow
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND invocation_id = $6 AND command_index = $7 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(key.execution.execution_id.as_str())
        .bind(key.execution.run_id.as_str())
        .bind(&key.invocation_id)
        .bind(command_index)
        .fetch_optional(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if let Some(row) = existing {
            let stored_name: String = row
                .try_get("promise_name")
                .map_err(PostgresStorage::core_sqlx)?;
            let stored_expires: Option<DateTime<Utc>> = row
                .try_get("expires_at")
                .map_err(PostgresStorage::core_sqlx)?;
            let stored_created_at: DateTime<Utc> = row
                .try_get("created_at")
                .map_err(PostgresStorage::core_sqlx)?;
            let requested_expiry = expires_in
                .map(ChronoDuration::from_std)
                .transpose()
                .map_err(|_| CoreError::PromiseLimitExceeded { max: 0 })?
                .and_then(|ttl| stored_created_at.checked_add_signed(ttl));
            if stored_name != promise_ref.name || stored_expires != requested_expiry {
                return Err(CoreError::PromiseConflict);
            }
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(());
        }
        if Self::find_promise(&mut tx, scope, &promise_ref, true)
            .await?
            .is_some()
        {
            return Err(CoreError::PromiseConflict);
        }
        let (durable, Some(token)) = self
            .create_in_transaction(&mut tx, scope, promise_ref.clone(), expires_in, now)
            .await?
        else {
            return Err(CoreError::PromiseConflict);
        };
        let aad = Self::escrow_aad(scope, key, &promise_ref)?;
        let encrypted = self.escrow_key.encrypt(&token, &aad)?;
        sqlx::query(
            "INSERT INTO flektor_awakeable_token_escrow
             (organization_id, project_id, environment, execution_id, run_id, invocation_id,
              command_index, promise_name, expires_at, token_ciphertext, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(key.execution.execution_id.as_str())
        .bind(key.execution.run_id.as_str())
        .bind(&key.invocation_id)
        .bind(command_index)
        .bind(&durable.promise.name)
        .bind(durable.expires_at)
        .bind(encrypted)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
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
        let scope = &context.execution.scope;
        scope.validate()?;
        let now = context.authority_now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Self::validate_claim(&mut tx, context, claim, now).await?;
        let row = sqlx::query(
            "SELECT promise_name, token_ciphertext FROM flektor_awakeable_token_escrow
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND invocation_id = $6 AND command_index = $7 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(key.execution.execution_id.as_str())
        .bind(key.execution.run_id.as_str())
        .bind(&key.invocation_id)
        .bind(i64::from(key.command_index))
        .fetch_optional(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .ok_or(CoreError::PromiseNotFound)?;
        let promise_name: String = row
            .try_get("promise_name")
            .map_err(PostgresStorage::core_sqlx)?;
        let ciphertext: Vec<u8> = row
            .try_get("token_ciphertext")
            .map_err(PostgresStorage::core_sqlx)?;
        let promise = PromiseRef::new(key.execution.clone(), promise_name)?;
        let durable = Self::find_promise(&mut tx, scope, &promise, false)
            .await?
            .ok_or(CoreError::PromiseNotFound)?;
        if !durable.state.is_pending()
            || durable
                .expires_at
                .is_some_and(|expires_at| expires_at <= now)
        {
            return Err(CoreError::PromiseExpired);
        }
        let aad = Self::escrow_aad(scope, key, &promise)?;
        let token = self.escrow_key.decrypt(&ciphertext, &aad)?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(token)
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
        let scope = &context.execution.scope;
        scope.validate()?;
        let result = sqlx::query(
            "UPDATE flektor_awakeable_token_escrow SET acknowledged = TRUE
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND invocation_id = $6 AND command_index = $7",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(key.execution.execution_id.as_str())
        .bind(key.execution.run_id.as_str())
        .bind(&key.invocation_id)
        .bind(i64::from(key.command_index))
        .execute(&self.storage.pool)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if result.rows_affected() == 0 {
            return Err(CoreError::PromiseNotFound);
        }
        Ok(())
    }

    async fn resolve_external(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        self.settle(
            context,
            token,
            PromiseSettlement::Resolve(value),
            true,
            None,
        )
        .await
    }

    async fn reject_external(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        self.settle(context, token, PromiseSettlement::Reject(error), true, None)
            .await
    }

    async fn resolve_external_idempotent(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        idempotency_key: &str,
        content_digest: &str,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        self.settle(
            context,
            token,
            PromiseSettlement::Resolve(value),
            true,
            Some((idempotency_key, content_digest)),
        )
        .await
    }

    async fn reject_external_idempotent(
        &self,
        context: &NodeContext,
        token: &PromiseToken,
        idempotency_key: &str,
        content_digest: &str,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        self.settle(
            context,
            token,
            PromiseSettlement::Reject(error),
            true,
            Some((idempotency_key, content_digest)),
        )
        .await
    }

    async fn peek(
        &self,
        context: &NodeContext,
        promise_ref: &PromiseRef,
    ) -> Result<Option<PromiseView>, CoreError> {
        let scope = &context.execution.scope;
        scope.validate()?;
        let now = context.authority_now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let Some(mut promise) = Self::find_promise(&mut tx, scope, promise_ref, true).await? else {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        };
        if promise.state.is_pending()
            && promise
                .expires_at
                .is_some_and(|expires_at| expires_at <= now)
        {
            let receipt = PromiseReceipt {
                promise: promise_ref.clone(),
                duplicate: false,
                waiters: promise.expire(now).unwrap_or_default(),
            };
            Self::persist_promise(&mut tx, scope, &promise, Some(&receipt), now).await?;
            Self::append_wakes(&mut tx, scope, &receipt, now).await?;
            Self::delete_escrow_for_promise(&mut tx, scope, promise_ref).await?;
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(Some(promise.view()))
    }

    async fn cancel(
        &self,
        context: &NodeContext,
        promise_ref: &PromiseRef,
        reason: &str,
    ) -> Result<bool, CoreError> {
        let scope = &context.execution.scope;
        scope.validate()?;
        let now = context.authority_now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let Some(mut promise) = Self::find_promise(&mut tx, scope, promise_ref, true).await? else {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(false);
        };
        if promise.state.is_pending()
            && promise
                .expires_at
                .is_some_and(|expires_at| expires_at <= now)
        {
            let receipt = PromiseReceipt {
                promise: promise_ref.clone(),
                duplicate: false,
                waiters: promise.expire(now).unwrap_or_default(),
            };
            Self::persist_promise(&mut tx, scope, &promise, Some(&receipt), now).await?;
            Self::append_wakes(&mut tx, scope, &receipt, now).await?;
            Self::delete_escrow_for_promise(&mut tx, scope, promise_ref).await?;
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(false);
        }
        let cancelled = promise.cancel(reason, now);
        if cancelled {
            let receipt = PromiseReceipt {
                promise: promise_ref.clone(),
                duplicate: false,
                waiters: promise.take_pending_wakes(),
            };
            Self::persist_promise(&mut tx, scope, &promise, Some(&receipt), now).await?;
            Self::append_wakes(&mut tx, scope, &receipt, now).await?;
            Self::delete_escrow_for_promise(&mut tx, scope, promise_ref).await?;
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(cancelled)
    }

    async fn await_composition(
        &self,
        context: &NodeContext,
        composition: PromiseCombinator,
    ) -> Result<(), CoreError> {
        composition.validate(&CombinatorLimits::default())?;
        let scope = &context.execution.scope;
        scope.validate()?;
        let execution = context.execution.execution_ref()?;
        let now = context.authority_now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        if !Self::validate_scope_execution(&mut tx, scope, &execution, false).await? {
            return Err(CoreError::PromiseNotFound);
        }
        let digest = PromiseCombinator::composition_digest(&composition);
        let existing = sqlx::query_scalar::<_, Json<Value>>(
            "SELECT composition_json FROM flektor_promise_compositions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND digest = $6 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(&digest)
        .fetch_optional(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let is_new = existing.is_none();
        let mut record = match existing {
            Some(value) => PostgresStorage::decode(value.0)?,
            None => PromiseComposition::new(composition, now),
        };
        if record.is_pending() {
            record.add_waiter(Self::waiter(context)?, now);
        }
        let has_waiters = record.is_pending();
        let record_json = Json(PostgresStorage::encode(&record)?);
        if is_new {
            sqlx::query(
                "INSERT INTO flektor_promise_compositions
                 (organization_id, project_id, environment, execution_id, run_id, digest,
                  composition_json, created_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .bind(&digest)
            .bind(record_json)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        } else {
            sqlx::query(
                "UPDATE flektor_promise_compositions SET composition_json = $1
                 WHERE organization_id = $2 AND project_id = $3 AND environment = $4
                   AND execution_id = $5 AND run_id = $6 AND digest = $7",
            )
            .bind(record_json)
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .bind(&digest)
            .execute(&mut *tx)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        }
        if has_waiters {
            for leaf in record.composition.leaves() {
                let CombinatorLeaf::Promise(promise_ref) = leaf else {
                    continue;
                };
                sqlx::query(
                    "INSERT INTO flektor_promise_composition_leaves
                     (organization_id, project_id, environment, execution_id, run_id, digest,
                      promise_execution_id, promise_run_id, promise_name)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                     ON CONFLICT DO NOTHING",
                )
                .bind(&scope.organization_id)
                .bind(&scope.project_id)
                .bind(&scope.environment)
                .bind(execution.execution_id.as_str())
                .bind(execution.run_id.as_str())
                .bind(&digest)
                .bind(promise_ref.execution.execution_id.as_str())
                .bind(promise_ref.execution.run_id.as_str())
                .bind(&promise_ref.name)
                .execute(&mut *tx)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            }
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn peek_composition(
        &self,
        context: &NodeContext,
        composition: &PromiseCombinator,
    ) -> Result<Option<PromiseComposition>, CoreError> {
        composition.validate(&CombinatorLimits::default())?;
        let scope = &context.execution.scope;
        scope.validate()?;
        let execution = context.execution.execution_ref()?;
        let now = context.authority_now();
        let digest = PromiseCombinator::composition_digest(composition);
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let stored = sqlx::query_scalar::<_, Json<Value>>(
            "SELECT composition_json FROM flektor_promise_compositions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND digest = $6 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(&digest)
        .fetch_optional(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let Some(stored) = stored else {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        };
        let mut record: PromiseComposition = PostgresStorage::decode(stored.0)?;
        let mut settled = BTreeMap::new();
        for leaf in composition.leaves() {
            let CombinatorLeaf::Promise(promise_ref) = leaf else {
                continue;
            };
            if let Some(promise) = Self::find_promise(&mut tx, scope, &promise_ref, false).await?
                && let Some(outcome) = promise.settle_outcome()
            {
                settled.insert(promise_ref, outcome);
            }
        }
        let completed = record.reevaluate(settled, now);
        if completed {
            for waiter in record.take_pending_wakes() {
                let receipt = PromiseReceipt {
                    promise: PromiseRef::new(execution.clone(), format!("composition:{digest}"))?,
                    duplicate: false,
                    waiters: vec![waiter],
                };
                Self::append_wakes(&mut tx, scope, &receipt, now).await?;
            }
            sqlx::query(
                "DELETE FROM flektor_promise_composition_leaves
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND execution_id = $4 AND run_id = $5 AND digest = $6",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .bind(&digest)
            .execute(&mut *tx)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        }
        sqlx::query(
            "UPDATE flektor_promise_compositions SET composition_json = $1
             WHERE organization_id = $2 AND project_id = $3 AND environment = $4
               AND execution_id = $5 AND run_id = $6 AND digest = $7",
        )
        .bind(Json(PostgresStorage::encode(&record)?))
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(&digest)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(Some(record))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use flektor_contracts::domain::{error::CoreError, state::PromiseToken};

    use super::{
        DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION, DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE,
        DEFAULT_PROMISE_MAX_TTL, MAX_PROMISE_MAX_TTL, PromiseEscrowKey, PromiseLimits,
    };

    #[test]
    fn escrow_encrypts_tokens_and_authenticates_context() {
        // Arrange
        let key = PromiseEscrowKey::new([7_u8; 32]);
        let token = PromiseToken::generate();
        let aad = b"promise-scope-and-delivery";

        // Act
        let encrypted = key.encrypt(&token, aad).expect("encrypt token");
        let decrypted = key.decrypt(&encrypted, aad).expect("decrypt token");
        let wrong_context = key.decrypt(&encrypted, b"other-context");
        let mut modified = encrypted.clone();
        let last = modified.len() - 1;
        modified[last] ^= 1;
        let tampered = key.decrypt(&modified, aad);

        // Assert
        assert_ne!(encrypted, token.as_str().as_bytes());
        assert_eq!(decrypted, token);
        assert!(matches!(wrong_context, Err(CoreError::Store { .. })));
        assert!(matches!(tampered, Err(CoreError::Store { .. })));
        assert_eq!(format!("{key:?}"), "PromiseEscrowKey(*****)");
    }

    #[test]
    fn promise_limits_use_rfc_defaults_and_reject_values_above_hard_bounds() {
        // Arrange
        let defaults = PromiseLimits::default();

        // Act
        let valid_max = PromiseLimits::new(
            MAX_PROMISE_MAX_TTL,
            DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION,
            DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE,
        );
        let invalid_ttl = PromiseLimits::new(
            MAX_PROMISE_MAX_TTL + Duration::from_millis(1),
            DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION,
            DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE,
        );

        // Assert
        assert_eq!(DEFAULT_PROMISE_MAX_TTL, Duration::from_secs(24 * 60 * 60));
        assert_eq!(defaults.max_ttl, DEFAULT_PROMISE_MAX_TTL);
        assert_eq!(defaults.max_pending_per_execution, 1_000);
        assert_eq!(defaults.max_pending_per_scope, 100_000);
        assert!(valid_max.is_ok());
        assert!(matches!(
            invalid_ttl,
            Err(CoreError::PromiseLimitExceeded { .. })
        ));
    }
}
