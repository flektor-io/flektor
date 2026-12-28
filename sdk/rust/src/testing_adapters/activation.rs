use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use tokio::sync::Mutex;

use crate::adapters::activation::{
    ActivationCompletion, ActivationIntent, ActivationOutcome, ActivationReceipt, Component,
    DURABLE_ACTIVATION_CAPABILITIES_V1, DurableActivationCancelRequest,
    DurableActivationClaimRequest, DurableActivationError, DurableActivationLease,
    DurableActivationPort, DurableActivationReconcileRequest, DurableActivationRecord,
    DurableActivationReleaseRequest, DurableActivationRenewal, DurableActivationState,
    MAX_RECONNECT_MANIFEST_ENTRIES, SemanticCommitRequest,
};

const MAX_REFERENCE_ACTIVATION_BATCH: usize = 256;
const DURABLE_REOPEN_CAPABILITY: &str = "durableActivation.durableReopen.v1";

#[derive(Default)]
struct ActivationRecords {
    records: BTreeMap<String, DurableActivationRecord>,
    next_lease_token: u64,
}

impl ActivationRecords {
    fn enqueue(
        &mut self,
        intent: ActivationIntent,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        let intent_digest = intent.digest()?;
        if let Some(existing) = self.records.get(&intent.activation_id) {
            return if existing.intent_digest == intent_digest {
                Ok(existing.clone())
            } else {
                Err(DurableActivationError::DuplicateIntent {
                    activation_id: intent.activation_id,
                })
            };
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
        self.records
            .insert(record.intent.activation_id.clone(), record.clone());
        Ok(record)
    }

    fn claim(
        &mut self,
        activation_id: &str,
        request: &DurableActivationClaimRequest,
        now: DateTime<Utc>,
    ) -> Result<DurableActivationLease, DurableActivationError> {
        let expires_at = Self::lease_expiration(now, request.lease_duration_ms)?;
        let token_number = self.next_lease_token.checked_add(1).ok_or_else(|| {
            DurableActivationError::Unavailable("reference lease token space exhausted".into())
        })?;
        let lease = {
            let record = self.record_mut(activation_id)?;
            if record.state != DurableActivationState::Pending {
                return Err(DurableActivationError::Unavailable(
                    "reference activation is no longer pending".into(),
                ));
            }
            record.delivery_attempt = record.delivery_attempt.checked_add(1).ok_or_else(|| {
                DurableActivationError::Unavailable("reference delivery attempts exhausted".into())
            })?;
            record.fence = record.fence.checked_add(1).ok_or_else(|| {
                DurableActivationError::Unavailable("reference activation fence exhausted".into())
            })?;
            record.state = DurableActivationState::Leased;
            record.lease_token = Some(format!("reference-lease-{token_number}"));
            record.lease_expires_at = Some(expires_at);
            record.worker_id = Some(request.worker_id.clone());
            record.worker_instance_id = Some(request.worker_instance_id.clone());
            record.session_id = Some(request.session_id.clone());
            record.engine_instance_id = Some(request.engine_instance_id.clone());
            record.engine_epoch = Some(request.engine_epoch);
            DurableActivationLease {
                record: record.clone(),
            }
        };
        self.next_lease_token = token_number;
        Ok(lease)
    }

    fn lease_expiration(
        now: DateTime<Utc>,
        duration_ms: u64,
    ) -> Result<DateTime<Utc>, DurableActivationError> {
        let duration_ms = i64::try_from(duration_ms).map_err(|_| {
            DurableActivationError::Validation("lease duration exceeds the supported range".into())
        })?;
        now.checked_add_signed(Duration::milliseconds(duration_ms))
            .ok_or_else(|| {
                DurableActivationError::Validation(
                    "lease expiration exceeds the supported range".into(),
                )
            })
    }

    fn record_mut(
        &mut self,
        activation_id: &str,
    ) -> Result<&mut DurableActivationRecord, DurableActivationError> {
        self.records
            .get_mut(activation_id)
            .ok_or_else(|| DurableActivationError::NotFound {
                activation_id: activation_id.to_owned(),
            })
    }

    fn current_lease_mut(
        &mut self,
        activation_id: &str,
        session_id: &str,
        lease_token: &str,
        fence: u64,
        now: DateTime<Utc>,
    ) -> Result<&mut DurableActivationRecord, DurableActivationError> {
        let record = self.record_mut(activation_id)?;
        if record.fence != fence || record.lease_token.as_deref() != Some(lease_token) {
            return Err(DurableActivationError::StaleFence {
                activation_id: activation_id.to_owned(),
            });
        }
        if record.session_id.as_deref() != Some(session_id) {
            return Err(DurableActivationError::StaleSession {
                activation_id: activation_id.to_owned(),
            });
        }
        if record
            .lease_expires_at
            .is_none_or(|lease_expires_at| lease_expires_at <= now)
        {
            return Err(DurableActivationError::StaleFence {
                activation_id: activation_id.to_owned(),
            });
        }
        if !matches!(
            record.state,
            DurableActivationState::Leased | DurableActivationState::Accepted
        ) {
            return Err(DurableActivationError::TerminalConflict {
                activation_id: activation_id.to_owned(),
            });
        }
        Ok(record)
    }

    fn clear_lease(record: &mut DurableActivationRecord) {
        record.state = DurableActivationState::Pending;
        record.lease_token = None;
        record.lease_expires_at = None;
        record.worker_id = None;
        record.worker_instance_id = None;
        record.session_id = None;
        record.engine_instance_id = None;
        record.engine_epoch = None;
    }
}

/// An in-memory activation authority for local conformance tests.
///
/// The adapter implements fenced leases and terminal retention but deliberately omits the
/// durable-reopen capability because its records exist only for the current process.
#[non_exhaustive]
pub struct ReferenceActivationAuthority {
    records: Mutex<ActivationRecords>,
}

impl ReferenceActivationAuthority {
    /// Creates an empty authority whose state is discarded when it is dropped.
    #[must_use]
    pub fn new() -> Self {
        Self {
            records: Mutex::new(ActivationRecords::default()),
        }
    }
}

impl Default for ReferenceActivationAuthority {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl DurableActivationPort for ReferenceActivationAuthority {
    fn capabilities(&self) -> Vec<String> {
        DURABLE_ACTIVATION_CAPABILITIES_V1
            .iter()
            .copied()
            .filter(|capability| *capability != DURABLE_REOPEN_CAPABILITY)
            .map(str::to_owned)
            .collect()
    }

    async fn enqueue(
        &self,
        intent: ActivationIntent,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.records.lock().await.enqueue(intent)
    }

    async fn claim_batch(
        &self,
        request: DurableActivationClaimRequest,
    ) -> Result<Vec<DurableActivationLease>, DurableActivationError> {
        request.validate()?;
        let limit = usize::try_from(request.available_slots)
            .unwrap_or(usize::MAX)
            .min(MAX_REFERENCE_ACTIVATION_BATCH);
        let now = Utc::now();
        let mut records = self.records.lock().await;
        let candidates = records
            .records
            .iter()
            .filter(|(activation_id, record)| {
                record.state == DurableActivationState::Pending
                    && record.intent.queue == request.queue
                    && record
                        .intent
                        .worker_id
                        .as_deref()
                        .is_none_or(|worker_id| worker_id == request.worker_id)
                    && request
                        .activation_id
                        .as_deref()
                        .is_none_or(|requested| requested == activation_id.as_str())
            })
            .map(|(activation_id, _)| activation_id.clone())
            .take(limit)
            .collect::<Vec<_>>();
        candidates
            .iter()
            .map(|activation_id| records.claim(activation_id, &request, now))
            .collect()
    }

    async fn reconcile(
        &self,
        request: DurableActivationReconcileRequest,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        if request.manifest.len() > MAX_RECONNECT_MANIFEST_ENTRIES {
            return Err(DurableActivationError::Validation(
                "reconnect manifest exceeds the durable activation limit".into(),
            ));
        }
        for (name, value) in [
            ("worker_id", request.worker_id.as_str()),
            ("worker_instance_id", request.worker_instance_id.as_str()),
            ("session_id", request.session_id.as_str()),
            ("engine_instance_id", request.engine_instance_id.as_str()),
        ] {
            Component::validate_bounded(value, name, 256)
                .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
        }
        if request.engine_epoch == 0 || request.lease_duration_ms == 0 {
            return Err(DurableActivationError::Validation(
                "reconciliation requires a positive engine epoch and lease".into(),
            ));
        }
        let expires_at =
            ActivationRecords::lease_expiration(Utc::now(), request.lease_duration_ms)?;
        let mut records = self.records.lock().await;
        let mut reconciled = Vec::with_capacity(request.manifest.len());
        for reference in request.manifest {
            let Some(record) = records.records.get_mut(&reference.activation_id) else {
                continue;
            };
            if record.fence != reference.fence
                || record.lease_token.as_deref() != Some(reference.lease_token.as_str())
                || !matches!(
                    record.state,
                    DurableActivationState::Leased | DurableActivationState::Accepted
                )
            {
                continue;
            }
            if record.worker_id.as_deref() != Some(request.worker_id.as_str()) {
                continue;
            }
            record.worker_instance_id = Some(request.worker_instance_id.clone());
            record.session_id = Some(request.session_id.clone());
            record.engine_instance_id = Some(request.engine_instance_id.clone());
            record.engine_epoch = Some(request.engine_epoch);
            record.lease_expires_at = Some(expires_at);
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
        let now = Utc::now();
        let mut records = self.records.lock().await;
        let record = records.current_lease_mut(
            &receipt.activation_id,
            &receipt.session_id,
            &receipt.lease_token,
            receipt.fence,
            now,
        )?;
        if receipt.accepted {
            record.state = DurableActivationState::Accepted;
        } else {
            let Some(error) = receipt.error else {
                return Err(DurableActivationError::Validation(
                    "rejected activation receipt requires an error".into(),
                ));
            };
            let outcome = ActivationOutcome::Failed(error);
            record.terminal_digest = Some(DurableActivationRecord::terminal_digest(&outcome)?);
            record.terminal_outcome = Some(outcome);
            record.state = DurableActivationState::Failed;
        }
        Ok(record.clone())
    }

    async fn renew(
        &self,
        renewal: DurableActivationRenewal,
    ) -> Result<DurableActivationLease, DurableActivationError> {
        if renewal.lease_duration_ms == 0 {
            return Err(DurableActivationError::Validation(
                "renewal requires a positive lease duration".into(),
            ));
        }
        let now = Utc::now();
        let expires_at = ActivationRecords::lease_expiration(now, renewal.lease_duration_ms)?;
        let mut records = self.records.lock().await;
        let record = records.current_lease_mut(
            &renewal.activation_id,
            &renewal.session_id,
            &renewal.lease_token,
            renewal.fence,
            now,
        )?;
        if record.worker_instance_id.as_deref() != Some(renewal.worker_instance_id.as_str()) {
            return Err(DurableActivationError::StaleSession {
                activation_id: renewal.activation_id,
            });
        }
        record.lease_expires_at = Some(expires_at);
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
        let now = Utc::now();
        let mut records = self.records.lock().await;
        if let Some(record) = records.records.get(&completion.activation_id)
            && record.terminal_digest.is_some()
        {
            return if record.terminal_digest.as_deref() == Some(terminal_digest.as_str()) {
                Ok(record.clone())
            } else {
                Err(DurableActivationError::TerminalConflict {
                    activation_id: completion.activation_id,
                })
            };
        }
        let record = records.current_lease_mut(
            &completion.activation_id,
            &completion.session_id,
            &completion.lease_token,
            completion.fence,
            now,
        )?;
        record.state = match &completion.outcome {
            ActivationOutcome::Succeeded(_) => DurableActivationState::Completed,
            ActivationOutcome::Failed(_) => DurableActivationState::Failed,
        };
        record.terminal_outcome = Some(completion.outcome);
        record.terminal_digest = Some(terminal_digest);
        Ok(record.clone())
    }

    async fn cancel(
        &self,
        request: DurableActivationCancelRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Component::validate_bounded(&request.reason, "activation cancellation reason", 4 * 1024)
            .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
        let mut records = self.records.lock().await;
        if let Some(record) = records.records.get(&request.activation_id)
            && record.state == DurableActivationState::Cancelled
            && record.session_id.as_deref() == Some(request.session_id.as_str())
            && record.lease_token.as_deref() == Some(request.lease_token.as_str())
            && record.fence == request.fence
        {
            return Ok(record.clone());
        }
        let record = records.current_lease_mut(
            &request.activation_id,
            &request.session_id,
            &request.lease_token,
            request.fence,
            Utc::now(),
        )?;
        record.state = DurableActivationState::Cancelled;
        Ok(record.clone())
    }

    async fn release(
        &self,
        request: DurableActivationReleaseRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        let mut records = self.records.lock().await;
        let record = records.current_lease_mut(
            &request.activation_id,
            &request.session_id,
            &request.lease_token,
            request.fence,
            Utc::now(),
        )?;
        ActivationRecords::clear_lease(record);
        Ok(record.clone())
    }

    async fn recover_expired(
        &self,
        limit: usize,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        let now = Utc::now();
        let mut records = self.records.lock().await;
        let expired = records
            .records
            .iter()
            .filter(|(_, record)| {
                matches!(
                    record.state,
                    DurableActivationState::Leased | DurableActivationState::Accepted
                ) && record
                    .lease_expires_at
                    .is_some_and(|expires_at| expires_at <= now)
            })
            .map(|(activation_id, _)| activation_id.clone())
            .take(limit.min(MAX_REFERENCE_ACTIVATION_BATCH))
            .collect::<Vec<_>>();
        Ok(expired
            .iter()
            .filter_map(|activation_id| {
                records.records.get_mut(activation_id).map(|record| {
                    ActivationRecords::clear_lease(record);
                    record.clone()
                })
            })
            .collect())
    }

    async fn mark_semantic_committed(
        &self,
        request: SemanticCommitRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        let mut records = self.records.lock().await;
        let record = records.record_mut(&request.activation_id)?;
        if record.state == DurableActivationState::SemanticCommitted {
            return if record.transition_id.as_deref() == Some(request.transition_id.as_str())
                && record.transition_revision == Some(request.transition_revision)
            {
                Ok(record.clone())
            } else {
                Err(DurableActivationError::TerminalConflict {
                    activation_id: request.activation_id,
                })
            };
        }
        if record.state != DurableActivationState::Completed {
            return Err(DurableActivationError::TerminalConflict {
                activation_id: request.activation_id,
            });
        }
        record.state = DurableActivationState::SemanticCommitted;
        record.transition_id = Some(request.transition_id);
        record.transition_revision = Some(request.transition_revision);
        record.semantic_committed_at = Some(Utc::now());
        Ok(record.clone())
    }

    async fn purge_terminal(
        &self,
        retention: Duration,
        limit: usize,
    ) -> Result<u64, DurableActivationError> {
        if retention < Duration::zero() {
            return Err(DurableActivationError::Validation(
                "terminal retention cannot be negative".into(),
            ));
        }
        let cutoff = Utc::now().checked_sub_signed(retention).ok_or_else(|| {
            DurableActivationError::Validation("terminal retention is out of range".into())
        })?;
        let mut records = self.records.lock().await;
        let removable = records
            .records
            .iter()
            .filter(|(_, record)| {
                record.state == DurableActivationState::SemanticCommitted
                    && record
                        .semantic_committed_at
                        .is_some_and(|committed_at| committed_at <= cutoff)
            })
            .map(|(activation_id, _)| activation_id.clone())
            .take(limit.min(MAX_REFERENCE_ACTIVATION_BATCH))
            .collect::<Vec<_>>();
        let removed = u64::try_from(removable.len()).map_err(|_| {
            DurableActivationError::Unavailable("purge count exceeds supported range".into())
        })?;
        for activation_id in removable {
            records.records.remove(&activation_id);
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use crate::adapters::activation::{DURABLE_ACTIVATION_CAPABILITIES_V1, DurableActivationPort};
    use crate::testing::adapters::ReferenceActivationAuthority;

    #[test]
    fn reference_authority_omits_the_durable_reopen_capability() {
        // Arrange
        let authority = ReferenceActivationAuthority::new();
        let reopen = "durableActivation.durableReopen.v1";

        // Act
        let capabilities = authority.capabilities();

        // Assert
        assert!(DURABLE_ACTIVATION_CAPABILITIES_V1.contains(&reopen));
        assert!(!capabilities.iter().any(|capability| capability == reopen));
    }
}
