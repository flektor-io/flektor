//! Volatile authority for local worker activation leases.

use crate::clock::SystemClock;
use crate::contracts::ports::{
    ActivationCompletion, ActivationIntent, ActivationOutcome, ActivationReceipt,
    DurableActivationCancelRequest, DurableActivationClaimRequest, DurableActivationError,
    DurableActivationLease, DurableActivationPort, DurableActivationReconcileRequest,
    DurableActivationRecord, DurableActivationReleaseRequest, DurableActivationRenewal,
    DurableActivationState, DurableActivationStatus, MAX_ACTIVATION_REASON_BYTES,
    MAX_RECONNECT_MANIFEST_ENTRIES, SemanticCommitRequest,
};
use crate::contracts::telemetry::Metrics;
use crate::domain::context::Clock;
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::info;

#[derive(Clone)]
pub struct VolatileDurableActivationStore {
    records: Arc<Mutex<BTreeMap<String, DurableActivationRecord>>>,
    next_fence: Arc<Mutex<u64>>,
    clock: Arc<dyn Clock>,
}

impl Default for VolatileDurableActivationStore {
    fn default() -> Self {
        Self::new()
    }
}

impl VolatileDurableActivationStore {
    pub fn new() -> Self {
        Self::with_clock(Arc::new(SystemClock))
    }

    pub fn with_clock(clock: Arc<dyn Clock>) -> Self {
        Self {
            records: Arc::new(Mutex::new(BTreeMap::new())),
            next_fence: Arc::new(Mutex::new(0)),
            clock,
        }
    }

    fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    pub async fn record(&self, activation_id: &str) -> Option<DurableActivationRecord> {
        self.records.lock().await.get(activation_id).cloned()
    }

    /// Removes semantically committed records correlated with one execution.
    ///
    /// Records in any other state are live obligations and stay until they settle.
    pub async fn release_committed_for_execution(&self, execution_id: &str) -> usize {
        let mut records = self.records.lock().await;
        let before = records.len();
        records.retain(|_, record| {
            record.state != DurableActivationState::SemanticCommitted
                || record.intent.correlation_id.as_deref() != Some(execution_id)
        });
        before - records.len()
    }

    async fn next_fence(&self) -> u64 {
        let mut next_fence = self.next_fence.lock().await;
        *next_fence = next_fence.saturating_add(1).max(1);
        *next_fence
    }

    fn recover_expired_locked(
        records: &mut BTreeMap<String, DurableActivationRecord>,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Vec<DurableActivationRecord> {
        let mut recovered = Vec::new();
        for record in records.values_mut() {
            if recovered.len() >= limit {
                break;
            }
            if matches!(
                record.state,
                DurableActivationState::Leased | DurableActivationState::Accepted
            ) && record
                .lease_expires_at
                .is_some_and(|expires_at| expires_at <= now)
            {
                record.state = DurableActivationState::Pending;
                Self::clear_lease(record);
                recovered.push(record.clone());
                info!(event = "placement_worker_lease_expired");
            }
        }
        if !recovered.is_empty() {
            Metrics::placement_stale_detected(recovered.len());
        }
        recovered
    }

    fn clear_lease(record: &mut DurableActivationRecord) {
        record.lease_token = None;
        record.lease_expires_at = None;
        record.worker_id = None;
        record.worker_instance_id = None;
        record.session_id = None;
        record.engine_instance_id = None;
        record.engine_epoch = None;
    }

    fn ensure_current_lease(
        record: &DurableActivationRecord,
        activation_id: &str,
        session_id: &str,
        lease_token: &str,
        fence: u64,
    ) -> Result<(), DurableActivationError> {
        if record.session_id.as_deref() != Some(session_id) {
            return Err(DurableActivationError::StaleSession {
                activation_id: activation_id.into(),
            });
        }
        if record.lease_token.as_deref() != Some(lease_token) || record.fence != fence {
            return Err(DurableActivationError::StaleFence {
                activation_id: activation_id.into(),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl DurableActivationPort for VolatileDurableActivationStore {
    async fn enqueue(
        &self,
        intent: ActivationIntent,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        intent.validate()?;
        let intent_digest = intent.digest()?;
        let mut records = self.records.lock().await;
        if let Some(existing) = records.get(&intent.activation_id) {
            if existing.intent_digest != intent_digest {
                return Err(DurableActivationError::DuplicateIntent {
                    activation_id: intent.activation_id,
                });
            }
            return Ok(existing.clone());
        }
        let record = DurableActivationRecord {
            intent,
            intent_digest,
            state: DurableActivationState::Pending,
            delivery_attempt: 0,
            fence: 0,
            lease_token: None,
            lease_expires_at: None,
            worker_id: None,
            worker_instance_id: None,
            session_id: None,
            engine_instance_id: None,
            engine_epoch: None,
            terminal_outcome: None,
            terminal_digest: None,
            transition_id: None,
            transition_revision: None,
            semantic_committed_at: None,
        };
        records.insert(record.intent.activation_id.clone(), record.clone());
        Ok(record)
    }

    async fn activation_status(
        &self,
        activation_id: &str,
    ) -> Result<Option<DurableActivationStatus>, DurableActivationError> {
        self.records
            .lock()
            .await
            .get(activation_id)
            .map(DurableActivationStatus::from)
            .map(Some)
            .ok_or_else(|| DurableActivationError::NotFound {
                activation_id: activation_id.to_owned(),
            })
    }

    async fn claim_batch(
        &self,
        request: DurableActivationClaimRequest,
    ) -> Result<Vec<DurableActivationLease>, DurableActivationError> {
        request.validate()?;
        let now = self.now();
        let limit = request.available_slots as usize;
        let mut records = self.records.lock().await;
        let total = records.len();
        Self::recover_expired_locked(&mut records, now, total);
        let ids = records
            .iter()
            .filter(|(_, record)| {
                record.state == DurableActivationState::Pending
                    && request
                        .activation_id
                        .as_deref()
                        .is_none_or(|activation_id| activation_id == record.intent.activation_id)
                    && record
                        .intent
                        .worker_id
                        .as_deref()
                        .is_none_or(|worker_id| worker_id == request.worker_id)
                    && (request.queue.is_empty() || record.intent.queue == request.queue)
            })
            .take(limit)
            .map(|(activation_id, _)| activation_id.clone())
            .collect::<Vec<_>>();
        let mut leases = Vec::with_capacity(ids.len());
        for activation_id in ids {
            let fence = self.next_fence().await;
            let record = records.get_mut(&activation_id).ok_or_else(|| {
                DurableActivationError::NotFound {
                    activation_id: activation_id.clone(),
                }
            })?;
            record.state = DurableActivationState::Leased;
            record.delivery_attempt = record.delivery_attempt.saturating_add(1);
            record.fence = fence;
            record.lease_token = Some(hex::encode(rand::random::<[u8; 16]>()));
            record.lease_expires_at = Some(
                now + ChronoDuration::milliseconds(
                    request.lease_duration_ms.min(i64::MAX as u64) as i64
                ),
            );
            record.worker_id = Some(request.worker_id.clone());
            record.worker_instance_id = Some(request.worker_instance_id.clone());
            record.session_id = Some(request.session_id.clone());
            record.engine_instance_id = Some(request.engine_instance_id.clone());
            record.engine_epoch = Some(request.engine_epoch);
            leases.push(DurableActivationLease {
                record: record.clone(),
            });
        }
        Ok(leases)
    }

    async fn reconcile(
        &self,
        request: DurableActivationReconcileRequest,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        if request.manifest.len() > MAX_RECONNECT_MANIFEST_ENTRIES {
            return Err(DurableActivationError::Validation(
                "worker reconnect manifest exceeds the durable activation limit".into(),
            ));
        }
        if request.worker_id.trim().is_empty()
            || request.worker_instance_id.trim().is_empty()
            || request.session_id.trim().is_empty()
            || request.engine_instance_id.trim().is_empty()
            || request.engine_epoch == 0
            || request.lease_duration_ms == 0
        {
            return Err(DurableActivationError::Validation(
                "activation reconciliation identity and lease are required".into(),
            ));
        }
        let now = self.now();
        let mut records = self.records.lock().await;
        let mut reconciled = Vec::with_capacity(request.manifest.len());
        for reference in request.manifest {
            let record = records.get_mut(&reference.activation_id).ok_or_else(|| {
                DurableActivationError::NotFound {
                    activation_id: reference.activation_id.clone(),
                }
            })?;
            if record.worker_id.as_deref() != Some(request.worker_id.as_str()) {
                return Err(DurableActivationError::StaleSession {
                    activation_id: reference.activation_id,
                });
            }
            let previous_session =
                record
                    .session_id
                    .clone()
                    .ok_or_else(|| DurableActivationError::StaleSession {
                        activation_id: reference.activation_id.clone(),
                    })?;
            Self::ensure_current_lease(
                record,
                &reference.activation_id,
                &previous_session,
                &reference.lease_token,
                reference.fence,
            )?;
            if !matches!(
                record.state,
                DurableActivationState::Leased | DurableActivationState::Accepted
            ) {
                reconciled.push(record.clone());
                continue;
            }
            if record
                .lease_expires_at
                .is_some_and(|expires_at| expires_at <= now)
            {
                record.state = DurableActivationState::Pending;
                Self::clear_lease(record);
                reconciled.push(record.clone());
                continue;
            }
            record.session_id = Some(request.session_id.clone());
            record.worker_instance_id = Some(request.worker_instance_id.clone());
            record.engine_instance_id = Some(request.engine_instance_id.clone());
            record.engine_epoch = Some(request.engine_epoch);
            record.lease_expires_at = Some(
                now + ChronoDuration::milliseconds(
                    request.lease_duration_ms.min(i64::MAX as u64) as i64
                ),
            );
            reconciled.push(record.clone());
        }
        Ok(reconciled)
    }

    async fn accept(
        &self,
        receipt: ActivationReceipt,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        receipt
            .validate()
            .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
        let mut records = self.records.lock().await;
        let record = records.get_mut(&receipt.activation_id).ok_or_else(|| {
            DurableActivationError::NotFound {
                activation_id: receipt.activation_id.clone(),
            }
        })?;
        if record.state == DurableActivationState::Cancelled
            || record.state == DurableActivationState::SemanticCommitted
        {
            return Ok(record.clone());
        }
        Self::ensure_current_lease(
            record,
            &receipt.activation_id,
            &receipt.session_id,
            &receipt.lease_token,
            receipt.fence,
        )?;
        if receipt.accepted {
            record.state = DurableActivationState::Accepted;
        } else {
            Self::clear_lease(record);
            record.state = DurableActivationState::Pending;
        }
        Ok(record.clone())
    }

    async fn renew(
        &self,
        renewal: DurableActivationRenewal,
    ) -> Result<DurableActivationLease, DurableActivationError> {
        if renewal.lease_duration_ms == 0 {
            return Err(DurableActivationError::Validation(
                "activation renewal requires a positive lease".into(),
            ));
        }
        let now = self.now();
        let mut records = self.records.lock().await;
        let record = records.get_mut(&renewal.activation_id).ok_or_else(|| {
            DurableActivationError::NotFound {
                activation_id: renewal.activation_id.clone(),
            }
        })?;
        Self::ensure_current_lease(
            record,
            &renewal.activation_id,
            &renewal.session_id,
            &renewal.lease_token,
            renewal.fence,
        )?;
        if !matches!(
            record.state,
            DurableActivationState::Leased | DurableActivationState::Accepted
        ) {
            return Err(DurableActivationError::StaleFence {
                activation_id: renewal.activation_id,
            });
        }
        record.lease_expires_at = Some(
            now + ChronoDuration::milliseconds(
                renewal.lease_duration_ms.min(i64::MAX as u64) as i64
            ),
        );
        Ok(DurableActivationLease {
            record: record.clone(),
        })
    }

    async fn complete(
        &self,
        completion: ActivationCompletion,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        completion
            .validate()
            .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
        let terminal_digest = DurableActivationRecord::terminal_digest(&completion.outcome)?;
        let mut records = self.records.lock().await;
        let record = records.get_mut(&completion.activation_id).ok_or_else(|| {
            DurableActivationError::NotFound {
                activation_id: completion.activation_id.clone(),
            }
        })?;
        if record.state.is_terminal() {
            if record.terminal_digest.as_deref() == Some(terminal_digest.as_str())
                && record.session_id.as_deref() == Some(completion.session_id.as_str())
                && record.lease_token.as_deref() == Some(completion.lease_token.as_str())
                && record.fence == completion.fence
            {
                return Ok(record.clone());
            }
            return Err(DurableActivationError::TerminalConflict {
                activation_id: completion.activation_id,
            });
        }
        Self::ensure_current_lease(
            record,
            &completion.activation_id,
            &completion.session_id,
            &completion.lease_token,
            completion.fence,
        )?;
        record.state = if matches!(&completion.outcome, ActivationOutcome::Succeeded(_)) {
            DurableActivationState::Completed
        } else {
            DurableActivationState::Failed
        };
        record.terminal_digest = Some(terminal_digest);
        record.terminal_outcome = Some(completion.outcome);
        record.lease_expires_at = None;
        Ok(record.clone())
    }

    async fn cancel(
        &self,
        request: DurableActivationCancelRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        if request.activation_id.trim().is_empty()
            || request.session_id.trim().is_empty()
            || request.lease_token.trim().is_empty()
            || request.fence == 0
            || request.reason.len() > MAX_ACTIVATION_REASON_BYTES
        {
            return Err(DurableActivationError::Validation(
                "activation cancellation identity and bounded reason are required".into(),
            ));
        }
        let new_fence = self.next_fence().await;
        let mut records = self.records.lock().await;
        let record = records.get_mut(&request.activation_id).ok_or_else(|| {
            DurableActivationError::NotFound {
                activation_id: request.activation_id.clone(),
            }
        })?;
        if record.state == DurableActivationState::Cancelled {
            return Ok(record.clone());
        }
        if record.state.is_terminal() {
            return Err(DurableActivationError::TerminalConflict {
                activation_id: request.activation_id,
            });
        }
        Self::ensure_current_lease(
            record,
            &request.activation_id,
            &request.session_id,
            &request.lease_token,
            request.fence,
        )?;
        record.state = DurableActivationState::Cancelled;
        record.fence = new_fence;
        record.lease_expires_at = None;
        Ok(record.clone())
    }

    async fn release(
        &self,
        request: DurableActivationReleaseRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        let mut records = self.records.lock().await;
        let record = records.get_mut(&request.activation_id).ok_or_else(|| {
            DurableActivationError::NotFound {
                activation_id: request.activation_id.clone(),
            }
        })?;
        if record.state == DurableActivationState::Pending || record.state.is_terminal() {
            return Ok(record.clone());
        }
        Self::ensure_current_lease(
            record,
            &request.activation_id,
            &request.session_id,
            &request.lease_token,
            request.fence,
        )?;
        Self::clear_lease(record);
        record.state = DurableActivationState::Pending;
        Ok(record.clone())
    }

    async fn recover_expired(
        &self,
        limit: usize,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let now = self.now();
        let mut records = self.records.lock().await;
        Ok(Self::recover_expired_locked(&mut records, now, limit))
    }

    async fn mark_semantic_committed(
        &self,
        request: SemanticCommitRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        if request.activation_id.trim().is_empty()
            || request.transition_id.trim().is_empty()
            || request.transition_revision < 0
        {
            return Err(DurableActivationError::Validation(
                "semantic commit requires transition identity".into(),
            ));
        }
        let now = self.now();
        let mut records = self.records.lock().await;
        let record = records.get_mut(&request.activation_id).ok_or_else(|| {
            DurableActivationError::NotFound {
                activation_id: request.activation_id.clone(),
            }
        })?;
        if record.state == DurableActivationState::SemanticCommitted {
            if record.transition_id.as_deref() == Some(request.transition_id.as_str())
                && record.transition_revision == Some(request.transition_revision)
            {
                return Ok(record.clone());
            }
            return Err(DurableActivationError::TerminalConflict {
                activation_id: request.activation_id,
            });
        }
        if !record.state.is_terminal() {
            return Err(DurableActivationError::Validation(
                "semantic commit requires a terminal activation".into(),
            ));
        }
        record.state = DurableActivationState::SemanticCommitted;
        record.transition_id = Some(request.transition_id);
        record.transition_revision = Some(request.transition_revision);
        record.semantic_committed_at = Some(now);
        Ok(record.clone())
    }

    async fn purge_terminal(
        &self,
        retention: ChronoDuration,
        limit: usize,
    ) -> Result<u64, DurableActivationError> {
        if retention < ChronoDuration::zero() {
            return Err(DurableActivationError::Validation(
                "terminal retention cannot be negative".into(),
            ));
        }
        let now = self.now();
        let mut records = self.records.lock().await;
        let ids = records
            .iter()
            .filter(|(_, record)| {
                record.state == DurableActivationState::SemanticCommitted
                    && record
                        .semantic_committed_at
                        .is_some_and(|committed_at| committed_at + retention <= now)
            })
            .take(limit)
            .map(|(activation_id, _)| activation_id.clone())
            .collect::<Vec<_>>();
        let count = ids.len() as u64;
        for activation_id in ids {
            records.remove(&activation_id);
        }
        Ok(count)
    }
}
