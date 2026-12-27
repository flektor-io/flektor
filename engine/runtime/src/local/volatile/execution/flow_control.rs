use super::*;

#[async_trait]
impl ExecutionFlowControlStore for VolatileExecutionStore {
    fn supports_flow_control_release_recovery(&self) -> bool {
        true
    }

    async fn flow_control_release_stats(
        &self,
        _context: &NodeContext,
        now: DateTime<Utc>,
    ) -> Result<FlowControlReleaseStats, CoreError> {
        let releases = self
            .flow_control_releases
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let pending = releases
            .values()
            .filter(|release| !release.acknowledged)
            .count();
        let oldest_age = releases
            .values()
            .filter(|release| !release.acknowledged)
            .map(|release| (now - release.created_at).to_std().unwrap_or_default())
            .max();
        Ok(FlowControlReleaseStats {
            pending,
            oldest_age: (pending > 0).then_some(oldest_age.unwrap_or_default()),
        })
    }

    async fn claim_flow_control_releases(
        &self,
        _context: &NodeContext,
        now: DateTime<Utc>,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<ReleaseFlowControl>, CoreError> {
        let lease_until = now
            .checked_add_signed(ChronoDuration::from_std(lease).map_err(|_| {
                CoreError::InvalidCommand {
                    reason: "flow-control release lease is too large".into(),
                }
            })?)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "flow-control release lease overflows time".into(),
            })?;
        let mut releases = self
            .flow_control_releases
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut claimed = Vec::new();
        for ((execution, transition_id), record) in releases.iter_mut() {
            if claimed.len() >= limit || record.acknowledged {
                continue;
            }
            if record.leased_until.is_some_and(|until| until > now) {
                continue;
            }
            record.leased_until = Some(lease_until);
            claimed.push(ReleaseFlowControl {
                execution: execution.clone(),
                transition_id: transition_id.clone(),
            });
        }
        Ok(claimed)
    }

    async fn ack_flow_control_release(
        &self,
        _context: &NodeContext,
        release: &ReleaseFlowControl,
    ) -> Result<(), CoreError> {
        let key = (release.execution.clone(), release.transition_id.clone());
        let purged = !self.holds_execution_view(&release.execution);
        let mut releases = self
            .flow_control_releases
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if purged {
            releases.remove(&key);
        } else if let Some(record) = releases.get_mut(&key) {
            record.acknowledged = true;
            record.leased_until = None;
        }
        Ok(())
    }

    async fn fail_flow_control_release(
        &self,
        _context: &NodeContext,
        release: &ReleaseFlowControl,
        _now: DateTime<Utc>,
        _error: &str,
    ) -> Result<(), CoreError> {
        if let Some(record) = self
            .flow_control_releases
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(&(release.execution.clone(), release.transition_id.clone()))
        {
            record.leased_until = None;
        }
        Ok(())
    }

    async fn sweep_outbox(&self, _context: &NodeContext) -> Result<usize, CoreError> {
        Ok(0)
    }
}
