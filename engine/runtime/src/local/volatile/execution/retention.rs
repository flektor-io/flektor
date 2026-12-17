#[cfg(any(test, feature = "testing"))]
use super::super::super::fault_injection::FaultBarrier;
use super::*;
use crate::telemetry::Metrics;

#[async_trait]
impl ExecutionRetentionStore for VolatileExecutionStore {
    async fn retention_marks(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<RetentionMarks>, CoreError> {
        Ok(self
            .views
            .inspect(execution, |view| view.retention.clone())
            .flatten())
    }

    async fn compact_journal(
        &self,
        _context: &NodeContext,
        _execution: &ExecutionRef,
        _safe_point: &SafePoint,
    ) -> Result<usize, CoreError> {
        Ok(0)
    }

    async fn purge_execution(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        scope: PurgeScope,
    ) -> Result<PurgeReport, CoreError> {
        #[cfg(any(test, feature = "testing"))]
        if let Some(injector) = self
            .fault_injector
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            injector
                .hit(FaultBarrier::BeforeExecutionPurge)
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
        }

        let removed_view = if scope == PurgeScope::JournalOnly {
            None
        } else {
            self.views.remove(execution)
        };
        if let Some((_, accounted_payload_bytes)) = &removed_view {
            self.retained_payloads.release(*accounted_payload_bytes);
        }
        let removed = removed_view.is_some();
        let journal_events_removed = if matches!(
            scope,
            PurgeScope::JournalOnly | PurgeScope::ResultAndJournal | PurgeScope::Everything
        ) {
            #[cfg(any(test, feature = "testing"))]
            {
                self.events
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(execution)
                    .map_or(0, |events| events.len())
            }
            #[cfg(not(any(test, feature = "testing")))]
            {
                0
            }
        } else {
            0
        };
        let mut receipts_removed = 0;
        if matches!(scope, PurgeScope::ResultAndJournal | PurgeScope::Everything) {
            let mut idempotency = self
                .idempotency
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let keys = self
                .idempotency_by_execution
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(execution)
                .unwrap_or_default();
            for key in keys {
                receipts_removed += usize::from(idempotency.remove(&key).is_some());
            }
        }
        if scope == PurgeScope::Everything {
            let mut receipts = self
                .control_receipts
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            receipts_removed += receipts
                .remove(execution)
                .map_or(0, |records| records.len());

            let mut deliveries = self
                .deliveries
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(records) = deliveries.get_mut(execution) {
                records.retain(|_, delivery| delivery.status != EventDeliveryStatus::Delivered);
                if records.is_empty() {
                    deliveries.remove(execution);
                }
            }

            self.claims.remove_execution(execution);

            let mut restart_links = self
                .restart_links
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let mut restart_links_by_restarted = self
                .restart_links_by_restarted
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let inbound = restart_links_by_restarted
                .remove(execution)
                .unwrap_or_default();
            let outbound = restart_links
                .range((execution.clone(), i64::MIN)..)
                .take_while(|((source_execution, _), _)| source_execution == execution)
                .map(|(key, _)| key.clone())
                .collect::<BTreeSet<_>>();
            for key in outbound.into_iter().chain(inbound) {
                if let Some(link) = restart_links.remove(&key)
                    && let Some(keys) =
                        restart_links_by_restarted.get_mut(&link.restarted_execution)
                {
                    keys.remove(&key);
                    if keys.is_empty() {
                        restart_links_by_restarted.remove(&link.restarted_execution);
                    }
                }
            }
            if let Some(queue) = &self.queue {
                queue.remove_execution_jobs(execution);
            }
            self.event_ingress
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .wakes
                .retain(|_, wake| &wake.wake.job.execution != execution);
            let mut flow_control_releases = self
                .flow_control_releases
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let release_keys = flow_control_releases
                .range((execution.clone(), String::new())..)
                .take_while(|((release_execution, _), _)| release_execution == execution)
                .filter(|(_, release)| release.acknowledged)
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>();
            for key in release_keys {
                flow_control_releases.remove(&key);
            }
        }

        #[cfg(any(test, feature = "testing"))]
        if let Some(injector) = self
            .fault_injector
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            injector
                .hit(FaultBarrier::AfterExecutionPurge)
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
        }

        let retained = if scope == PurgeScope::Everything {
            PurgeReport::retained_classes(self.retained_obligations(execution))
        } else {
            Vec::new()
        };
        if removed || journal_events_removed > 0 {
            Metrics::executions_purged(scope.as_str());
        }
        Ok(PurgeReport {
            scope,
            already_absent: !removed,
            journal_events_removed,
            snapshots_removed: usize::from(removed),
            receipts_removed,
            result_removed: removed,
            metadata_removed: scope == PurgeScope::Everything,
            retained,
        })
    }
}
