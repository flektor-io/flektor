use super::*;

#[async_trait]
impl ExecutionControlReceiptStore for VolatileExecutionStore {
    async fn lookup_scoped_control_receipt(
        &self,
        identity: &ControlReceiptIdentity,
    ) -> Result<Option<ControlReceiptRecord>, CoreError> {
        identity.validate()?;
        let receipts = self
            .control_receipts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match receipts
            .get(&identity.execution)
            .and_then(|records| records.get(identity))
        {
            Some(VolatileControlReceiptEntry::Receipt(record)) => {
                record.validate()?;
                Ok(Some(record.clone()))
            }
            _ => Ok(None),
        }
    }

    async fn claim_scoped_control_receipt(
        &self,
        request: ControlReceiptClaimRequest,
    ) -> Result<ControlReceiptClaimOutcome, CoreError> {
        request.validate()?;
        let now = Utc::now();
        let lease = ChronoDuration::milliseconds(
            i64::try_from(request.lease_ms).unwrap_or(i64::MAX).max(1),
        );
        let expires_at =
            now.checked_add_signed(lease)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "control receipt claim lease is out of range".into(),
                })?;
        let mut receipts = self
            .control_receipts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match receipts
            .get(&request.identity.execution)
            .and_then(|records| records.get(&request.identity))
        {
            Some(VolatileControlReceiptEntry::Receipt(record)) => {
                return Ok(if record.fingerprint == request.fingerprint {
                    ControlReceiptClaimOutcome::Existing {
                        record: record.clone(),
                    }
                } else {
                    ControlReceiptClaimOutcome::Conflict {
                        fingerprint: record.fingerprint.clone(),
                    }
                });
            }
            Some(VolatileControlReceiptEntry::Claim(active))
                if active.fingerprint != request.fingerprint =>
            {
                return Ok(ControlReceiptClaimOutcome::Conflict {
                    fingerprint: active.fingerprint.clone(),
                });
            }
            Some(VolatileControlReceiptEntry::Claim(active)) if active.expires_at > now => {
                return Ok(ControlReceiptClaimOutcome::InProgress {
                    fingerprint: active.fingerprint.clone(),
                    expires_at: active.expires_at,
                });
            }
            _ => {}
        }
        let fence = self
            .control_receipt_fence
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map(|previous| previous + 1)
            .map_err(|_| CoreError::Store {
                reason: "control receipt fencing counter exhausted".into(),
            })?;
        let claim = ControlReceiptClaim {
            identity: request.identity.clone(),
            fingerprint: request.fingerprint,
            owner_id: request.owner_id,
            fence,
            expires_at,
        };
        receipts
            .entry(request.identity.execution.clone())
            .or_default()
            .insert(
                request.identity,
                VolatileControlReceiptEntry::Claim(claim.clone()),
            );
        Ok(ControlReceiptClaimOutcome::Claimed { claim })
    }

    async fn renew_scoped_control_receipt_claim(
        &self,
        claim: &ControlReceiptClaim,
        lease_ms: u64,
    ) -> Result<Option<ControlReceiptClaim>, CoreError> {
        claim.validate()?;
        if lease_ms == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "control receipt claim lease must be positive".into(),
            });
        }
        let now = Utc::now();
        let lease =
            ChronoDuration::milliseconds(i64::try_from(lease_ms).unwrap_or(i64::MAX).max(1));
        let expires_at =
            now.checked_add_signed(lease)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "control receipt claim lease is out of range".into(),
                })?;
        let mut receipts = self
            .control_receipts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(VolatileControlReceiptEntry::Claim(active)) = receipts
            .get_mut(&claim.identity.execution)
            .and_then(|records| records.get_mut(&claim.identity))
        else {
            return Ok(None);
        };
        if active.fence != claim.fence
            || active.owner_id != claim.owner_id
            || active.fingerprint != claim.fingerprint
            || active.expires_at <= now
        {
            return Ok(None);
        }
        active.expires_at = expires_at;
        Ok(Some(active.clone()))
    }

    async fn persist_scoped_control_receipt(
        &self,
        claim: &ControlReceiptClaim,
        receipt: &[u8],
    ) -> Result<(), CoreError> {
        claim.validate()?;
        let now = Utc::now();
        let mut receipts = self
            .control_receipts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(VolatileControlReceiptEntry::Claim(active)) = receipts
            .get(&claim.identity.execution)
            .and_then(|records| records.get(&claim.identity))
        else {
            return Err(CoreError::ExecutionConflict);
        };
        if active.fence != claim.fence
            || active.owner_id != claim.owner_id
            || active.fingerprint != claim.fingerprint
            || active.expires_at <= now
        {
            return Err(CoreError::ExecutionConflict);
        }
        let record = ControlReceiptRecord {
            fingerprint: claim.fingerprint.clone(),
            receipt: receipt.to_vec(),
            applied_revision: None,
            applied_at: None,
        };
        record.validate()?;
        receipts
            .entry(claim.identity.execution.clone())
            .or_default()
            .insert(
                claim.identity.clone(),
                VolatileControlReceiptEntry::Receipt(record),
            );
        let mut excess = receipts
            .values()
            .flat_map(BTreeMap::values)
            .filter(|entry| matches!(entry, VolatileControlReceiptEntry::Receipt(_)))
            .count()
            .saturating_sub(MAX_CONTROL_RECEIPT_RECORDS);
        while excess > 0 {
            let oldest_completed = receipts.iter().find_map(|(execution, records)| {
                records.iter().find_map(|(identity, entry)| {
                    matches!(entry, VolatileControlReceiptEntry::Receipt(_))
                        .then(|| (execution.clone(), identity.clone()))
                })
            });
            let Some(oldest_completed) = oldest_completed else {
                break;
            };
            if let Some(records) = receipts.get_mut(&oldest_completed.0) {
                records.remove(&oldest_completed.1);
                if records.is_empty() {
                    receipts.remove(&oldest_completed.0);
                }
            }
            excess -= 1;
        }
        Ok(())
    }

    async fn release_scoped_control_receipt_claim(
        &self,
        claim: &ControlReceiptClaim,
    ) -> Result<(), CoreError> {
        claim.validate()?;
        let mut receipts = self
            .control_receipts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(
            receipts
                .get(&claim.identity.execution)
                .and_then(|records| records.get(&claim.identity)),
            Some(VolatileControlReceiptEntry::Claim(active))
                if active.fence == claim.fence && active.owner_id == claim.owner_id
        ) && let Some(records) = receipts.get_mut(&claim.identity.execution)
        {
            records.remove(&claim.identity);
            if records.is_empty() {
                receipts.remove(&claim.identity.execution);
            }
        }
        Ok(())
    }
}
