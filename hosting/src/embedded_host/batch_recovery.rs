use crate::contracts::ports::{
    BatchAction, BatchCommandReceipt, BatchControlAction, BatchControlCommand,
    BatchExecutionAction, BatchIneligibleReason, BatchItemCompletion, BatchItemOutcome,
    BatchItemResult, BatchPreviewCompletion, BatchPreviewItem, BatchPreviewPage, BatchReceipt,
    BatchSelector, BatchStartOutcome, BatchStartRequest, BatchState, BatchStoreError, BatchWarning,
    BatchWorkItem, ExecutionStore, IndexedExecutionSummary, MAX_BATCH_RECOVERY_MAX_IN_FLIGHT,
    MAX_VISIBILITY_QUERY_PAGE_SIZE, VerifiedIdentity, VisibilityConsistency, VisibilityOrder,
    VisibilityQuery, VisibilityQueryError, VisibilityQueryPage, VisibilityTimeRange,
};
use crate::contracts::telemetry::Metrics;
use crate::domain::context::{
    ExecutionContext, ExecutionRef, NodeContext, Principal, ProductScope,
};
use crate::domain::error::{ErrorPhase, FlektorError};
use crate::domain::workflow::WorkflowStatus;
use chrono::{DateTime, Duration, Utc};
use futures::StreamExt;
use futures::stream::iter as StreamIter;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};
use tokio::sync::Mutex;
use tokio::time::Instant as TokioInstant;
use tokio::time::interval as TimeInterval;
use tokio::time::sleep as TimeSleep;
use tokio::time::sleep_until as TimeSleepUntil;
use tokio_util::sync::CancellationToken;

use super::{EmbeddedControlHost, conversion, visibility};
use crate::core_runtime::execution::Orchestrator;
use crate::core_runtime::internal;
use crate::core_runtime::restart::RestartAsNewSelector;
use crate::engine_core::host::FlektorRuntimeReadHandle;
use crate::engine_core::internal::{
    ControlScope, CoreError, ExecutionControlRequest, RemoteControlAction,
};
use crate::protocol_impl::control::{ControlError, ControlErrorCode, ControlRequestContext};
use crate::protocol_impl::flektor_control_v1 as pb;

const MIN_BATCH_MIGRATION_RETRY_DELAY: StdDuration = StdDuration::from_secs(1);

/// Internal authority for control effects of a batch whose principal was reauthorized.
/// It is never constructed from an RPC field or bearer token.
#[derive(Clone, Debug)]
pub(super) struct BatchExecutionAuthority {
    principal: Principal,
}

impl BatchExecutionAuthority {
    pub(super) fn from_reauthorized_principal(principal: Principal) -> Self {
        Self { principal }
    }

    pub(super) fn subject(&self) -> &str {
        &self.principal.subject
    }
}

impl EmbeddedControlHost {
    pub(super) async fn preview_batch_request(
        &self,
        context: ControlRequestContext,
        request: pb::PreviewBatchRequest,
    ) -> Result<pb::PreviewBatchResponse, ControlError> {
        let config = self.visibility_config()?;
        let scope = Self::control_scope(request.scope)?;
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(|_| ControlError::invalid("scope is invalid"))?;
        let identity = self
            .authorize_batch_recovery(&context, &product_scope, "preview")
            .await?;
        let page_size = Self::page_size(request.page_size, config.query_max_page_size)?;
        let store = self
            .batch_recovery_preview_store
            .as_ref()
            .ok_or_else(|| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        if !request.cursor.is_empty() {
            if !self
                .visibility_rate_limiter
                .acquire(&identity, config.query_rate_per_minute)
                .await
            {
                return Err(visibility::query_error(VisibilityQueryError::RateLimited));
            }
            let (preview_id, offset) = Self::decode_cursor(&request.cursor)?;
            let page = store
                .load_preview_page(&product_scope, preview_id, offset, page_size, Utc::now())
                .await
                .map_err(Self::store_error)?;
            return Ok(Self::preview_response(page, config.lag_threshold_ms));
        }

        let mut selector = Self::batch_selector(request.selector)?;
        let action = Self::batch_action(
            request
                .action
                .ok_or_else(|| Self::batch_error("BATCH_ACTION_UNSUPPORTED"))?,
        )?;
        if matches!(&action, BatchAction::Terminate { .. }) {
            self.authorize_batch_termination_principal(&identity.principal, &product_scope)
                .await?;
        }
        if selector.statuses.is_empty() {
            selector.statuses = match &action {
                BatchAction::RerunFromFailedNode | BatchAction::RestartAsNew => {
                    vec!["failed".into()]
                }
                BatchAction::Migrate { .. }
                | BatchAction::Cancel { .. }
                | BatchAction::Terminate { .. } => {
                    vec!["running".into(), "waiting".into(), "paused".into()]
                }
            };
        }
        action.validate().map_err(|_| Self::selector_error())?;
        if matches!(&action, BatchAction::Migrate { .. })
            && selector.pinned_workflow_version.is_none()
        {
            return Err(Self::selector_error());
        }
        selector.validate().map_err(|_| Self::selector_error())?;
        let command_id = request.command_id.unwrap_or_default();
        if command_id.len() > 128 || (!command_id.is_empty() && command_id.trim() != command_id) {
            return Err(Self::selector_error());
        }
        let runtime_config = self
            .runtime_config
            .try_config()
            .map_err(|_| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        let expires_at =
            Utc::now() + Duration::seconds(runtime_config.recovery.preview_ttl_seconds as i64);
        let preview_id = uuid::Uuid::new_v4().to_string();
        store
            .begin_preview(
                &product_scope,
                &preview_id,
                action.clone(),
                &selector,
                expires_at,
                runtime_config.recovery.max_previews_per_scope,
            )
            .await
            .map_err(Self::store_error)?;

        let result = self
            .populate_preview(
                &scope,
                &product_scope,
                &selector,
                action,
                &preview_id,
                expires_at,
                &command_id,
                runtime_config.recovery.max_batch_executions,
                &identity,
                config.query_rate_per_minute,
                config.query_max_page_size,
                config.query_max_terms,
            )
            .await;
        if let Err(error) = result {
            let _ = store.delete_preview(&product_scope, &preview_id).await;
            return Err(error);
        }
        let page = store
            .load_preview_page(&product_scope, &preview_id, 0, page_size, Utc::now())
            .await
            .map_err(Self::store_error)?;
        Ok(Self::preview_response(page, config.lag_threshold_ms))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Preview population keeps the authorization scope, selector, action, command identity, and query limits explicit so the preview digest binds each input."
    )]
    async fn populate_preview(
        &self,
        scope: &ControlScope,
        product_scope: &ProductScope,
        selector: &BatchSelector,
        action: BatchAction,
        preview_id: &str,
        expires_at: DateTime<Utc>,
        command_id: &str,
        max_executions: usize,
        identity: &VerifiedIdentity,
        query_rate_per_minute: usize,
        query_page_size: usize,
        query_max_terms: usize,
    ) -> Result<(), ControlError> {
        let provider = self
            .visibility_query
            .as_ref()
            .ok_or_else(|| visibility::query_error(VisibilityQueryError::Unavailable))?;
        let runtime_handle = {
            let runtime = self.runtime.read().await;
            runtime.read_handle()
        };
        let execution_store = runtime_handle
            .execution_store()
            .ok_or_else(|| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        let worker = runtime_handle
            .recovery_validation_worker()
            .ok_or_else(|| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        let filter = selector.visibility_filter();
        filter
            .validate_with_max_terms(query_max_terms)
            .map_err(|_| Self::selector_error())?;
        let page_size = query_page_size.clamp(1, MAX_VISIBILITY_QUERY_PAGE_SIZE);
        let mut query = VisibilityQuery {
            filter,
            order: VisibilityOrder::default(),
            page_size,
            cursor: None,
        };
        let mut digest = Sha256::new();
        Self::update_digest(&mut digest, b"flektor.batch-recovery.preview.v1");
        let scope_json = serde_json::to_vec(product_scope)
            .map_err(|_| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        Self::update_digest(&mut digest, &scope_json);
        let selector_json = serde_json::to_vec(selector)
            .map_err(|_| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        Self::update_digest(&mut digest, &selector_json);
        let action_json = serde_json::to_vec(&action)
            .map_err(|_| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        Self::update_digest(&mut digest, &action_json);
        Self::update_digest(&mut digest, command_id.as_bytes());
        Self::update_digest(&mut digest, expires_at.to_rfc3339().as_bytes());
        let mut cursor = None;
        let mut total = 0u64;
        let mut eligible = 0u64;
        let mut ineligible = 0u64;
        let mut consistency: Option<VisibilityConsistency> = None;
        let mut pending = Vec::with_capacity(200);
        loop {
            query.cursor = cursor.take();
            if !self
                .visibility_rate_limiter
                .acquire(identity, query_rate_per_minute)
                .await
            {
                return Err(visibility::query_error(VisibilityQueryError::RateLimited));
            }
            let page = provider
                .query(product_scope, query.clone())
                .await
                .map_err(visibility::query_error)?;
            consistency = Some(Self::merge_consistency(consistency, &page));
            for summary in page.executions {
                total = total.saturating_add(1);
                Self::check_execution_limit(total, max_executions)?;
                let item = self
                    .preview_item(
                        scope,
                        product_scope,
                        &execution_store,
                        &runtime_handle,
                        &worker,
                        action.clone(),
                        summary,
                    )
                    .await?;
                if item.eligible {
                    eligible = eligible.saturating_add(1);
                } else {
                    ineligible = ineligible.saturating_add(1);
                }
                let encoded = serde_json::to_vec(&item)
                    .map_err(|_| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
                Self::update_digest(&mut digest, &encoded);
                pending.push(item);
                if pending.len() == 200 {
                    self.batch_recovery_preview_store
                        .as_ref()
                        .ok_or_else(|| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?
                        .append_preview_items(product_scope, preview_id, &pending, max_executions)
                        .await
                        .map_err(Self::store_error)?;
                    pending.clear();
                }
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        if !pending.is_empty() {
            self.batch_recovery_preview_store
                .as_ref()
                .ok_or_else(|| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?
                .append_preview_items(product_scope, preview_id, &pending, max_executions)
                .await
                .map_err(Self::store_error)?;
        }
        let consistency = consistency.unwrap_or(VisibilityConsistency {
            indexed_through: 0,
            read_at: Utc::now(),
            lag_ms: 0,
        });
        let digest = format!("sha256:{}", hex::encode(digest.finalize()));
        let store = self
            .batch_recovery_preview_store
            .as_ref()
            .ok_or_else(|| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        store
            .complete_preview(BatchPreviewCompletion {
                scope: product_scope,
                preview_id,
                digest: &digest,
                total,
                eligible,
                ineligible,
                consistency: &consistency,
            })
            .await
            .map_err(Self::store_error)?;
        Ok(())
    }

    pub(super) async fn apply_batch_request(
        &self,
        context: ControlRequestContext,
        request: pb::ApplyBatchRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        let control_scope = Self::control_scope(request.scope)?;
        let scope = ProductScope::new(
            &control_scope.organization,
            &control_scope.namespace,
            &control_scope.environment,
        )
        .map_err(conversion::core_error)?;
        let identity = self
            .authorize_batch_recovery(&context, &scope, "apply")
            .await?;
        let now = Utc::now();
        let previews = self
            .batch_recovery_preview_store
            .as_ref()
            .ok_or_else(|| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        let preview = previews
            .load_preview(&scope, &request.preview_id, now)
            .await
            .map_err(Self::store_error)?
            .ok_or_else(|| Self::batch_error("BATCH_PREVIEW_EXPIRED"))?;
        if preview.digest != request.preview_digest || preview.expires_at <= now {
            return Err(Self::batch_error("BATCH_PREVIEW_EXPIRED"));
        }
        if matches!(&preview.action, BatchAction::Terminate { .. }) {
            self.authorize_batch_termination_principal(&identity.principal, &scope)
                .await?;
        }
        preview
            .selector
            .validate()
            .map_err(|_| Self::selector_error())?;
        let ledger = self
            .batch_recovery_ledger_store
            .as_ref()
            .ok_or_else(|| Self::batch_error("BATCH_LEDGER_UNAVAILABLE"))?;
        let fingerprint = Self::batch_fingerprint(&[
            b"flektor.batch-recovery.apply.v1",
            request.command_id.as_bytes(),
            request.preview_id.as_bytes(),
            request.preview_digest.as_bytes(),
        ]);
        let start = ledger
            .begin_batch(BatchStartRequest {
                scope: scope.clone(),
                principal: identity.principal.clone(),
                batch_id: uuid::Uuid::new_v4().to_string(),
                command_id: request.command_id.clone(),
                fingerprint,
                preview: preview.clone(),
                selector: preview.selector.clone(),
                created_at: now,
                expires_at: preview.expires_at,
            })
            .await
            .map_err(Self::store_error)?;
        if matches!(&start, BatchStartOutcome::Started(_)) {
            Metrics::batch_recovery_items("eligible", preview.eligible);
            Metrics::batch_recovery_items(
                "ineligible",
                preview.total.saturating_sub(preview.eligible),
            );
            Metrics::batch_recovery_transition("started");
            tracing::info!(batch_recovery_transition = "started");
        }
        let (mut batch, duplicate) = match start {
            BatchStartOutcome::Started(batch) => (batch, false),
            BatchStartOutcome::Existing(batch) => (batch, true),
        };
        let config = self
            .runtime_config
            .try_config()
            .map_err(|_| Self::batch_error("BATCH_LEDGER_UNAVAILABLE"))?;
        if batch.state == BatchState::Running {
            self.run_batch(
                BatchExecutionAuthority::from_reauthorized_principal(identity.principal),
                &scope,
                &batch.batch_id,
                config.recovery.max_in_flight,
                config.recovery.rate_per_second,
                config.recovery.consecutive_failure_threshold,
                self.background_cancel.child_token(),
            )
            .await?;
            batch = ledger
                .load_batch(&scope, &batch.batch_id, Utc::now())
                .await
                .map_err(Self::store_error)?
                .ok_or_else(|| Self::batch_error("BATCH_NOT_FOUND"))?;
        }
        Ok(pb::BatchCommandReceipt {
            command_id: request.command_id,
            batch: Some(Self::receipt_message(batch)),
            duplicate,
        })
    }

    pub(super) async fn get_batch_request(
        &self,
        context: ControlRequestContext,
        request: pb::GetBatchRequest,
    ) -> Result<pb::GetBatchResponse, ControlError> {
        let control_scope = Self::control_scope(request.scope)?;
        let scope = ProductScope::new(
            &control_scope.organization,
            &control_scope.namespace,
            &control_scope.environment,
        )
        .map_err(conversion::core_error)?;
        self.authorize_batch_recovery(&context, &scope, "read")
            .await?;
        let (offset, cursor_batch) = if request.cursor.is_empty() {
            (0, request.batch_id.as_str())
        } else {
            Self::decode_batch_cursor(&request.cursor)?
        };
        let store = self
            .batch_recovery_ledger_store
            .as_ref()
            .ok_or_else(|| Self::batch_error("BATCH_LEDGER_UNAVAILABLE"))?;
        let command_receipt = if request.batch_id.is_empty() && !request.command_id.is_empty() {
            store
                .load_control_receipt(&scope, &request.command_id, Utc::now())
                .await
                .map_err(Self::store_error)?
        } else {
            None
        };
        let batch_id = if !request.batch_id.is_empty() {
            request.batch_id.clone()
        } else if let Some(receipt) = &command_receipt {
            receipt.batch.batch_id.clone()
        } else {
            store
                .load_batch_by_command(&scope, &request.command_id, Utc::now())
                .await
                .map_err(Self::store_error)?
                .map(|receipt| receipt.batch_id)
                .ok_or_else(|| Self::batch_error("BATCH_NOT_FOUND"))?
        };
        if !request.cursor.is_empty() && cursor_batch != batch_id {
            return Err(Self::batch_error("BATCH_CURSOR_INVALID"));
        }
        let page_size = request.page_size.clamp(1, 200) as usize;
        let (batch, items, next_offset) = store
            .load_batch_page(&scope, &batch_id, offset, page_size, Utc::now())
            .await
            .map_err(Self::store_error)?;
        Ok(pb::GetBatchResponse {
            batch: Some(Self::receipt_message(batch)),
            items: items
                .into_iter()
                .map(|item| pb::BatchResultItem {
                    preview: Some(Self::preview_item_message(item.preview)),
                    command_id: item.command_id,
                    outcome: item.outcome.as_str().into(),
                    error_code: item.error_code.unwrap_or_default(),
                    migration_receipt_id: item.migration_receipt_id.unwrap_or_default(),
                    blocker_codes: item.blocker_codes,
                    unblocks_at: item
                        .unblocks_at
                        .map_or_else(String::new, |value| value.to_rfc3339()),
                })
                .collect(),
            next_cursor: next_offset
                .map(|next| format!("{}.{}", batch_id, next))
                .unwrap_or_default(),
            command_receipt: command_receipt.map(Self::command_receipt_message),
        })
    }

    pub(super) async fn control_batch_recovery_request(
        &self,
        context: ControlRequestContext,
        request: pb::BatchControlRequest,
        action: BatchControlAction,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        let control_scope = Self::control_scope(request.scope)?;
        let scope = ProductScope::new(
            &control_scope.organization,
            &control_scope.namespace,
            &control_scope.environment,
        )
        .map_err(conversion::core_error)?;
        let identity = self
            .authorize_batch_recovery(&context, &scope, action.as_str())
            .await?;
        let fingerprint = Self::batch_fingerprint(&[
            b"flektor.batch-recovery.control.v1",
            request.batch_id.as_bytes(),
            request.command_id.as_bytes(),
            action.as_str().as_bytes(),
            request.expected_revision.to_string().as_bytes(),
        ]);
        let store = self
            .batch_recovery_ledger_store
            .as_ref()
            .ok_or_else(|| Self::batch_error("BATCH_LEDGER_UNAVAILABLE"))?;
        let mut receipt = store
            .control_batch(BatchControlCommand {
                scope: &scope,
                batch_id: &request.batch_id,
                command_id: &request.command_id,
                principal: &identity.principal.subject,
                fingerprint: &fingerprint,
                expected_revision: request.expected_revision,
                action,
                now: Utc::now(),
            })
            .await
            .map_err(Self::store_error)?;
        if !receipt.duplicate {
            let transition = match action {
                BatchControlAction::Pause => "paused",
                BatchControlAction::Resume => "resumed",
                BatchControlAction::Cancel => "cancelled",
            };
            Metrics::batch_recovery_transition(transition);
            tracing::info!(batch_recovery_transition = transition);
        }
        if action == BatchControlAction::Resume && receipt.batch.state == BatchState::Running {
            let config = self
                .runtime_config
                .try_config()
                .map_err(|_| Self::batch_error("BATCH_LEDGER_UNAVAILABLE"))?;
            self.run_batch(
                BatchExecutionAuthority::from_reauthorized_principal(identity.principal),
                &scope,
                &request.batch_id,
                config.recovery.max_in_flight,
                config.recovery.rate_per_second,
                config.recovery.consecutive_failure_threshold,
                self.background_cancel.child_token(),
            )
            .await?;
            receipt.batch = store
                .load_batch(&scope, &request.batch_id, Utc::now())
                .await
                .map_err(Self::store_error)?
                .ok_or_else(|| Self::batch_error("BATCH_NOT_FOUND"))?;
        }
        Ok(Self::command_receipt_message(receipt))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Batch execution keeps the claim authority, scope, batch identity, and each safety limit explicit at the call sites that start a run."
    )]
    pub(super) async fn run_batch(
        &self,
        authority: BatchExecutionAuthority,
        scope: &ProductScope,
        batch_id: &str,
        max_in_flight: usize,
        rate_per_second: usize,
        failure_threshold: usize,
        cancellation: CancellationToken,
    ) -> Result<(), ControlError> {
        let store = self
            .batch_recovery_ledger_store
            .as_ref()
            .ok_or_else(|| Self::batch_error("BATCH_LEDGER_UNAVAILABLE"))?;
        if max_in_flight == 0 || rate_per_second == 0 || failure_threshold == 0 {
            return Err(Self::batch_error("BATCH_LEDGER_UNAVAILABLE"));
        }
        let existing_batch = store
            .load_batch(scope, batch_id, Utc::now())
            .await
            .map_err(Self::store_error)?
            .ok_or_else(|| Self::batch_error("BATCH_NOT_FOUND"))?;
        if matches!(&existing_batch.action, BatchAction::Terminate { .. }) {
            self.authorize_batch_termination_principal(&authority.principal, scope)
                .await?;
        }
        if cancellation.is_cancelled() {
            return Ok(());
        }
        let owner_id = uuid::Uuid::new_v4().to_string();
        let Some(claim) = store
            .claim_batch(scope, batch_id, &owner_id, 60_000, Utc::now())
            .await
            .map_err(Self::store_error)?
        else {
            return Ok(());
        };
        let _run_metrics = BatchRunMetricsGuard::new();
        let page_size = max_in_flight.min(MAX_BATCH_RECOVERY_MAX_IN_FLIGHT);
        let rate_limiter = Arc::new(BatchRateLimiter::new(rate_per_second));
        let mut renewal = TimeInterval(StdDuration::from_secs(10));
        let mut reported_tripped = false;
        renewal.tick().await;
        loop {
            if cancellation.is_cancelled() {
                break;
            }
            let receipt = store
                .load_batch(scope, batch_id, Utc::now())
                .await
                .map_err(Self::store_error)?
                .ok_or_else(|| Self::batch_error("BATCH_NOT_FOUND"))?;
            if receipt.state != BatchState::Running {
                break;
            }
            let items = store
                .load_pending_batch_items(scope, batch_id, page_size, Utc::now())
                .await
                .map_err(Self::store_error)?;
            if items.is_empty() || cancellation.is_cancelled() {
                break;
            }
            let ordinals = items.iter().map(|item| item.ordinal).collect::<Vec<_>>();
            store
                .mark_batch_items_processing(
                    scope,
                    batch_id,
                    &owner_id,
                    claim.fence,
                    &ordinals,
                    Utc::now(),
                )
                .await
                .map_err(Self::store_error)?;
            let work = StreamIter(items.into_iter().map(|item| {
                let rate_limiter = Arc::clone(&rate_limiter);
                let authority = authority.clone();
                async move {
                    let _in_flight = BatchInFlightMetricsGuard::new();
                    let result = self
                        .execute_batch_item(authority, scope, batch_id, item.clone(), rate_limiter)
                        .await;
                    (item.ordinal, result)
                }
            }))
            .buffer_unordered(page_size);
            tokio::pin!(work);
            loop {
                tokio::select! {
                    _ = cancellation.cancelled() => break,
                    result = work.next() => {
                        let Some((ordinal, result)) = result else { break; };
                        let result = result.unwrap_or(BatchItemResult {
                            outcome: BatchItemOutcome::Failed,
                            error_code: Some("BATCH_CONTROL_FAILED".into()),
                            migration_receipt_id: None,
                            blocker_codes: Vec::new(),
                            unblocks_at: None,
                        });
                        Metrics::batch_recovery_items(result.outcome.as_str(), 1);
                        let completion = tokio::select! {
                            _ = cancellation.cancelled() => break,
                            completion = store.complete_batch_item(
                                BatchItemCompletion {
                                    scope,
                                    batch_id,
                                    owner_id: &owner_id,
                                    fence: claim.fence,
                                    ordinal,
                                    result,
                                    failure_threshold,
                                    now: Utc::now(),
                                },
                            ) => completion,
                        };
                        let receipt = completion.map_err(Self::store_error)?;
                        if receipt.state == BatchState::Tripped && !reported_tripped {
                            Metrics::batch_recovery_transition("tripped");
                            tracing::info!(batch_recovery_transition = "tripped");
                            reported_tripped = true;
                        }
                    }
                    _ = renewal.tick() => {
                        let renewed = store.renew_batch_claim(
                            scope, batch_id, &owner_id, claim.fence, 60_000, Utc::now(),
                        ).await.map_err(Self::store_error)?;
                        if !renewed {
                            return Err(Self::batch_error("BATCH_CLAIM_LOST"));
                        }
                    }
                }
            }
        }
        store
            .release_batch_claim(scope, batch_id, &owner_id, claim.fence)
            .await
            .map_err(Self::store_error)?;
        let receipt = store
            .load_batch(scope, batch_id, Utc::now())
            .await
            .map_err(Self::store_error)?
            .ok_or_else(|| Self::batch_error("BATCH_NOT_FOUND"))?;
        if receipt.state == BatchState::Completed {
            Metrics::batch_recovery_transition("completed");
            tracing::info!(batch_recovery_transition = "completed");
        }
        Ok(())
    }

    async fn execute_batch_item(
        &self,
        authority: BatchExecutionAuthority,
        scope: &ProductScope,
        batch_id: &str,
        item: BatchWorkItem,
        rate_limiter: Arc<BatchRateLimiter>,
    ) -> Result<BatchItemResult, ControlError> {
        let (action, reason, outcome) = match item.preview.action.clone() {
            Some(BatchExecutionAction::RerunFrom { node }) => (
                RemoteControlAction::RerunFrom { node },
                format!("batch operation {batch_id}"),
                BatchItemOutcome::Restarted,
            ),
            Some(BatchExecutionAction::RestartAsNew) => (
                RemoteControlAction::RestartAsNew {
                    derive: RestartAsNewSelector::default(),
                    target_definition: None,
                    target_version: None,
                },
                format!("batch operation {batch_id}"),
                BatchItemOutcome::Restarted,
            ),
            Some(BatchExecutionAction::Cancel { reason }) => (
                RemoteControlAction::Cancel,
                reason,
                BatchItemOutcome::Cancelled,
            ),
            Some(BatchExecutionAction::Terminate { reason }) => (
                RemoteControlAction::Terminate,
                reason,
                BatchItemOutcome::Terminated,
            ),
            Some(BatchExecutionAction::Migrate { target_version }) => {
                return self
                    .execute_batch_migration(
                        authority,
                        scope,
                        batch_id,
                        item,
                        target_version,
                        rate_limiter,
                    )
                    .await;
            }
            None => {
                return Ok(BatchItemResult {
                    outcome: BatchItemOutcome::Ineligible,
                    error_code: Some("BATCH_ITEM_INELIGIBLE".into()),
                    migration_receipt_id: None,
                    blocker_codes: Vec::new(),
                    unblocks_at: None,
                });
            }
        };
        let request = ExecutionControlRequest {
            scope: ControlScope {
                organization: scope.organization_id.clone(),
                namespace: scope.project_id.clone(),
                environment: scope.environment.clone(),
            },
            execution: internal::ExecutionRef::new(
                item.preview.execution.execution_id,
                item.preview.execution.run_id,
            )
            .map_err(conversion::core_error)?,
            command_id: item.command_id,
            expected_revision: item.preview.observed_revision,
            reason,
            action,
        };
        match self
            .submit_control_for_batch_recovery(&authority, request, rate_limiter)
            .await
        {
            Ok(receipt)
                if receipt.status == pb::CommandStatus::Applied as i32
                    || receipt.status == pb::CommandStatus::Duplicate as i32 =>
            {
                Ok(BatchItemResult {
                    outcome,
                    error_code: None,
                    migration_receipt_id: None,
                    blocker_codes: Vec::new(),
                    unblocks_at: None,
                })
            }
            Ok(_) => Ok(BatchItemResult {
                outcome: BatchItemOutcome::Failed,
                error_code: Some("BATCH_CONTROL_REJECTED".into()),
                migration_receipt_id: None,
                blocker_codes: Vec::new(),
                unblocks_at: None,
            }),
            Err(error) => Ok(BatchItemResult {
                outcome: match error.code {
                    ControlErrorCode::Conflict => BatchItemOutcome::Conflict,
                    ControlErrorCode::NotFound => BatchItemOutcome::Ineligible,
                    _ => BatchItemOutcome::Failed,
                },
                error_code: Some(
                    match error.code {
                        ControlErrorCode::Conflict => "REVISION_CONFLICT",
                        ControlErrorCode::NotFound => "EXECUTION_NOT_FOUND",
                        _ => "BATCH_CONTROL_FAILED",
                    }
                    .into(),
                ),
                migration_receipt_id: None,
                blocker_codes: Vec::new(),
                unblocks_at: None,
            }),
        }
    }

    async fn execute_batch_migration(
        &self,
        authority: BatchExecutionAuthority,
        scope: &ProductScope,
        batch_id: &str,
        item: BatchWorkItem,
        target_version: String,
        rate_limiter: Arc<BatchRateLimiter>,
    ) -> Result<BatchItemResult, ControlError> {
        let ledger = self
            .batch_recovery_ledger_store
            .as_ref()
            .ok_or_else(|| Self::batch_error("BATCH_LEDGER_UNAVAILABLE"))?;
        let batch = ledger
            .load_batch(scope, batch_id, Utc::now())
            .await
            .map_err(Self::store_error)?
            .ok_or_else(|| Self::batch_error("BATCH_NOT_FOUND"))?;
        let control_scope = ControlScope {
            organization: scope.organization_id.clone(),
            namespace: scope.project_id.clone(),
            environment: scope.environment.clone(),
        };
        let execution = internal::ExecutionRef::new(
            item.preview.execution.execution_id.clone(),
            item.preview.execution.run_id.clone(),
        )
        .map_err(conversion::core_error)?;
        let retry_after_active_lease = !item.preview.blocker_codes.is_empty()
            && item
                .preview
                .blocker_codes
                .iter()
                .all(|code| code == "active_lease");

        loop {
            let plan = match self
                .build_migration_plan(&control_scope, scope, &execution, &target_version, "")
                .await
            {
                Ok(plan) => plan,
                Err(error) => {
                    return Ok(BatchItemResult {
                        outcome: BatchItemOutcome::Blocked,
                        error_code: Some("MIGRATION_PLAN_UNAVAILABLE".into()),
                        migration_receipt_id: None,
                        blocker_codes: vec![error.envelope.code_str().to_ascii_lowercase()],
                        unblocks_at: None,
                    });
                }
            };
            if plan.revision != item.preview.observed_revision && !retry_after_active_lease {
                return Ok(BatchItemResult {
                    outcome: BatchItemOutcome::Conflict,
                    error_code: Some("REVISION_CONFLICT".into()),
                    migration_receipt_id: None,
                    blocker_codes: Vec::new(),
                    unblocks_at: None,
                });
            }
            let blocker_codes = plan
                .blockers
                .iter()
                .map(|blocker| blocker.code.clone())
                .collect::<Vec<_>>();
            let unblocks_at = plan
                .blockers
                .iter()
                .filter_map(|blocker| {
                    (!blocker.unblocks_at.is_empty())
                        .then(|| DateTime::parse_from_rfc3339(&blocker.unblocks_at).ok())
                        .flatten()
                        .map(|value| value.to_utc())
                })
                .min();
            if !plan.blockers.is_empty() {
                let active_lease_only = plan
                    .blockers
                    .iter()
                    .all(|blocker| blocker.code == "active_lease");
                let now = Utc::now();
                if active_lease_only && now < batch.deadline_at {
                    let retry_at = unblocks_at
                        .unwrap_or_else(|| now + Duration::seconds(1))
                        .min(batch.deadline_at);
                    let delay = (retry_at - now)
                        .to_std()
                        .unwrap_or_else(|_| StdDuration::from_millis(1));
                    TimeSleep(delay.max(MIN_BATCH_MIGRATION_RETRY_DELAY)).await;
                    if Utc::now() < batch.deadline_at {
                        continue;
                    }
                }
                return Ok(BatchItemResult {
                    outcome: BatchItemOutcome::Blocked,
                    error_code: Some("MIGRATION_BLOCKED".into()),
                    migration_receipt_id: None,
                    blocker_codes,
                    unblocks_at,
                });
            }
            if !matches!(
                plan.classification.as_str(),
                "compatible" | "requires_transform"
            ) {
                return Ok(BatchItemResult {
                    outcome: BatchItemOutcome::Blocked,
                    error_code: Some("MIGRATION_BLOCKED".into()),
                    migration_receipt_id: None,
                    blocker_codes: vec![plan.classification.to_ascii_lowercase()],
                    unblocks_at: None,
                });
            }
            rate_limiter.acquire().await;
            match self
                .apply_batch_migration(
                    &authority,
                    scope,
                    &execution,
                    &target_version,
                    &plan,
                    &item.command_id,
                )
                .await
            {
                Ok(receipt) => {
                    return Ok(BatchItemResult {
                        outcome: BatchItemOutcome::Migrated,
                        error_code: None,
                        migration_receipt_id: Some(receipt.migration_id),
                        blocker_codes: Vec::new(),
                        unblocks_at: None,
                    });
                }
                Err(error) if error.code == ControlErrorCode::Conflict => {
                    return Ok(BatchItemResult {
                        outcome: BatchItemOutcome::Conflict,
                        error_code: Some("REVISION_CONFLICT".into()),
                        migration_receipt_id: None,
                        blocker_codes: Vec::new(),
                        unblocks_at: None,
                    });
                }
                Err(error) => {
                    return Ok(BatchItemResult {
                        outcome: BatchItemOutcome::Failed,
                        error_code: Some(error.envelope.code_str().into()),
                        migration_receipt_id: None,
                        blocker_codes: Vec::new(),
                        unblocks_at: None,
                    });
                }
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Batch preview needs the selected Host context, runtime reader, action, and indexed item together."
    )]
    async fn preview_item(
        &self,
        scope: &ControlScope,
        product_scope: &ProductScope,
        store: &Arc<dyn ExecutionStore>,
        runtime_handle: &FlektorRuntimeReadHandle,
        worker: &Arc<Orchestrator>,
        action: BatchAction,
        summary: IndexedExecutionSummary,
    ) -> Result<BatchPreviewItem, ControlError> {
        let execution = summary.execution;
        let observed_revision = summary.revision;
        let indexed_status = summary.status.as_str();
        let metadata = ExecutionContext {
            scope: product_scope.clone(),
            namespace: scope.namespace.clone(),
            environment: scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let context =
            NodeContext::new().with_execution(&execution, "batch-recovery-preview", &metadata);
        let view = store
            .load(&context, &execution)
            .await
            .map_err(|_| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        let Some(view) = view else {
            return Ok(Self::ineligible(
                execution,
                observed_revision,
                BatchIneligibleReason::Purged,
            ));
        };
        if view.metadata.scope.organization_id != scope.organization
            || view.metadata.namespace != scope.namespace
            || view.metadata.environment != scope.environment
            || view
                .pins
                .definition
                .as_ref()
                .is_some_and(|pin| pin.scope != *product_scope)
        {
            return Ok(Self::ineligible(
                execution,
                observed_revision,
                BatchIneligibleReason::Purged,
            ));
        }
        if view.revision != observed_revision {
            return Ok(Self::ineligible(
                execution,
                observed_revision,
                BatchIneligibleReason::RevisionChanged,
            ));
        }
        let status_allowed = match &action {
            BatchAction::RerunFromFailedNode | BatchAction::RestartAsNew => {
                indexed_status == "failed" && view.status == WorkflowStatus::Failed
            }
            BatchAction::Migrate { .. }
            | BatchAction::Cancel { .. }
            | BatchAction::Terminate { .. } => {
                matches!(indexed_status, "running" | "waiting" | "paused")
                    && !view.status.is_terminal()
            }
        };
        if !status_allowed {
            return Ok(Self::ineligible(
                execution,
                observed_revision,
                BatchIneligibleReason::NotFailed,
            ));
        }
        let claims = store
            .active_claims_for_execution(&context, &execution, Utc::now())
            .await
            .map_err(|_| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?;
        if !claims.is_empty()
            && matches!(
                &action,
                BatchAction::RerunFromFailedNode | BatchAction::RestartAsNew
            )
        {
            return Ok(Self::ineligible(
                execution,
                observed_revision,
                BatchIneligibleReason::ActiveLease,
            ));
        }
        if matches!(
            &action,
            BatchAction::RerunFromFailedNode | BatchAction::RestartAsNew
        ) {
            let registered = runtime_handle
                .lookup_workflow(
                    product_scope,
                    &view.metadata.workflow_id,
                    &view.metadata.version,
                )
                .await
                .map_err(|_| Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"))?
                .is_some();
            if !registered {
                return Ok(Self::ineligible(
                    execution,
                    observed_revision,
                    BatchIneligibleReason::VersionNotRegistered,
                ));
            }
        }
        let (item_action, plan_class, blocker_codes, unblocks_at) = match action {
            BatchAction::RerunFromFailedNode => {
                let Some(node) = summary.failed_node else {
                    return Ok(Self::ineligible(
                        execution,
                        observed_revision,
                        BatchIneligibleReason::NoReusablePrefix,
                    ));
                };
                let validation = worker
                    .validate_rerun_from(&context, &execution, &node)
                    .await;
                if let Err(error) = validation {
                    let reason = match error {
                        CoreError::ExecutionNotFound => BatchIneligibleReason::Purged,
                        CoreError::ExecutionConflict => BatchIneligibleReason::RevisionChanged,
                        _ => BatchIneligibleReason::NoReusablePrefix,
                    };
                    return Ok(Self::ineligible(execution, observed_revision, reason));
                }
                (
                    BatchExecutionAction::RerunFrom { node },
                    None,
                    Vec::new(),
                    None,
                )
            }
            BatchAction::RestartAsNew => {
                let validation = worker
                    .validate_restart_as_new(
                        &context,
                        &execution,
                        RestartAsNewSelector::default(),
                        None,
                        None,
                    )
                    .await;
                if let Err(error) = validation {
                    let reason = match error {
                        CoreError::ExecutionNotFound => BatchIneligibleReason::Purged,
                        CoreError::ExecutionConflict => BatchIneligibleReason::RevisionChanged,
                        CoreError::RestartNotTerminal { .. } => BatchIneligibleReason::NotFailed,
                        _ => BatchIneligibleReason::NoReusablePrefix,
                    };
                    return Ok(Self::ineligible(execution, observed_revision, reason));
                }
                (BatchExecutionAction::RestartAsNew, None, Vec::new(), None)
            }
            BatchAction::Migrate { target_version } => {
                let core_execution = internal::ExecutionRef::new(
                    execution.execution_id.clone(),
                    execution.run_id.clone(),
                )
                .map_err(conversion::core_error)?;
                let plan = self
                    .build_migration_plan(
                        scope,
                        product_scope,
                        &core_execution,
                        &target_version,
                        "",
                    )
                    .await;
                let plan = match plan {
                    Ok(plan) => plan,
                    Err(error) => {
                        return Ok(BatchPreviewItem {
                            execution,
                            observed_revision,
                            eligible: true,
                            reason: None,
                            action: Some(BatchExecutionAction::Migrate { target_version }),
                            warnings: Vec::new(),
                            plan_class: Some("blocked".into()),
                            blocker_codes: vec![error.envelope.code_str().to_ascii_lowercase()],
                            unblocks_at: None,
                        });
                    }
                };
                let blocker_codes = plan
                    .blockers
                    .iter()
                    .map(|blocker| blocker.code.clone())
                    .collect::<Vec<_>>();
                let unblocks_at = plan
                    .blockers
                    .iter()
                    .filter_map(|blocker| {
                        (!blocker.unblocks_at.is_empty())
                            .then(|| DateTime::parse_from_rfc3339(&blocker.unblocks_at).ok())
                            .flatten()
                            .map(|value| value.to_utc())
                    })
                    .min();
                (
                    BatchExecutionAction::Migrate { target_version },
                    Some(plan.classification),
                    blocker_codes,
                    unblocks_at,
                )
            }
            BatchAction::Cancel { reason } => (
                BatchExecutionAction::Cancel { reason },
                None,
                Vec::new(),
                None,
            ),
            BatchAction::Terminate { reason } => (
                BatchExecutionAction::Terminate { reason },
                None,
                Vec::new(),
                None,
            ),
        };
        Ok(BatchPreviewItem {
            execution,
            observed_revision,
            eligible: true,
            reason: None,
            action: Some(item_action),
            warnings: Vec::new(),
            plan_class,
            blocker_codes,
            unblocks_at,
        })
    }

    fn merge_consistency(
        current: Option<VisibilityConsistency>,
        page: &VisibilityQueryPage,
    ) -> VisibilityConsistency {
        let Some(mut current) = current else {
            return page.consistency.clone();
        };
        current.indexed_through = current
            .indexed_through
            .min(page.consistency.indexed_through);
        current.read_at = current.read_at.max(page.consistency.read_at);
        current.lag_ms = current.lag_ms.max(page.consistency.lag_ms);
        current
    }

    fn update_digest(digest: &mut Sha256, bytes: &[u8]) {
        digest.update(u64::try_from(bytes.len()).unwrap_or(u64::MAX).to_be_bytes());
        digest.update(bytes);
    }

    fn check_execution_limit(observed: u64, maximum: usize) -> Result<(), ControlError> {
        if usize::try_from(observed).unwrap_or(usize::MAX) <= maximum {
            return Ok(());
        }
        let mut error = Self::batch_error("BATCH_TOO_LARGE");
        error
            .envelope
            .details
            .insert("observed".into(), serde_json::Value::from(observed));
        error
            .envelope
            .details
            .insert("maximum".into(), serde_json::Value::from(maximum as u64));
        Err(error)
    }

    fn ineligible(
        execution: ExecutionRef,
        observed_revision: i64,
        reason: BatchIneligibleReason,
    ) -> BatchPreviewItem {
        BatchPreviewItem {
            execution,
            observed_revision,
            eligible: false,
            reason: Some(reason),
            action: None,
            warnings: Vec::new(),
            plan_class: None,
            blocker_codes: Vec::new(),
            unblocks_at: None,
        }
    }

    fn preview_response(page: BatchPreviewPage, lag_threshold_ms: u64) -> pb::PreviewBatchResponse {
        let next_cursor = page
            .next_offset
            .map(|offset| format!("{}.{}", page.summary.preview_id, offset))
            .unwrap_or_default();
        let visibility_lag_exceeded = page.summary.consistency.lag_ms > lag_threshold_ms;
        pb::PreviewBatchResponse {
            preview_id: page.summary.preview_id,
            preview_digest: page.summary.digest,
            expires_at: page.summary.expires_at.to_rfc3339(),
            total: page.summary.total,
            eligible: page.summary.eligible,
            ineligible: page.summary.ineligible,
            items: page
                .items
                .into_iter()
                .map(Self::preview_item_message)
                .collect(),
            next_cursor,
            consistency: Some(pb::VisibilityConsistency {
                indexed_through: page.summary.consistency.indexed_through,
                read_at: page.summary.consistency.read_at.to_rfc3339(),
                lag_ms: page.summary.consistency.lag_ms,
            }),
            visibility_lag_exceeded,
            by_plan_class: page.summary.by_plan_class.into_iter().collect(),
        }
    }

    fn preview_item_message(item: BatchPreviewItem) -> pb::BatchItem {
        let action = item.action.map(|action| match action {
            BatchExecutionAction::RerunFrom { node } => format!("rerun_from:{node}"),
            BatchExecutionAction::RestartAsNew => "restart_as_new".into(),
            BatchExecutionAction::Migrate { target_version } => format!("migrate:{target_version}"),
            BatchExecutionAction::Cancel { reason } => format!("cancel:{reason}"),
            BatchExecutionAction::Terminate { reason } => format!("terminate:{reason}"),
        });
        pb::BatchItem {
            execution: Some(pb::ExecutionRef {
                execution_id: item.execution.execution_id.to_string(),
                run_id: item.execution.run_id.to_string(),
            }),
            eligible: item.eligible,
            reason: item
                .reason
                .map(BatchIneligibleReason::as_str)
                .unwrap_or_default()
                .into(),
            action: action.unwrap_or_default(),
            observed_revision: item.observed_revision,
            warnings: item
                .warnings
                .into_iter()
                .map(|warning| match warning {
                    BatchWarning::RiskyChange { path } => pb::BatchWarning {
                        kind: "risky_change".into(),
                        path,
                        node: String::new(),
                    },
                    BatchWarning::NodeRemoved { node } => pb::BatchWarning {
                        kind: "node_removed".into(),
                        path: String::new(),
                        node,
                    },
                })
                .collect(),
            migration_receipt_id: String::new(),
            plan_class: item.plan_class.unwrap_or_default(),
            blockers: item
                .blocker_codes
                .into_iter()
                .map(|code| pb::MigrationBlocker {
                    code,
                    node: String::new(),
                    unblocks_at: item
                        .unblocks_at
                        .map_or_else(String::new, |value| value.to_rfc3339()),
                    explanation: String::new(),
                })
                .collect(),
            unblocks_at: item
                .unblocks_at
                .map_or_else(String::new, |value| value.to_rfc3339()),
        }
    }

    fn control_scope(scope: Option<pb::Scope>) -> Result<ControlScope, ControlError> {
        let scope = scope.ok_or_else(|| ControlError::invalid("scope is required"))?;
        let scope = ControlScope {
            organization: scope.organization,
            namespace: scope.project,
            environment: scope.environment,
        };
        scope
            .validate()
            .map_err(|_| ControlError::invalid("scope is invalid"))?;
        Ok(scope)
    }

    fn batch_selector(selector: Option<pb::BatchSelector>) -> Result<BatchSelector, ControlError> {
        let selector = selector.ok_or_else(Self::selector_error)?;
        let window = selector
            .window
            .map(|window| {
                let from = (!window.from.is_empty())
                    .then(|| DateTime::parse_from_rfc3339(&window.from).map(|value| value.to_utc()))
                    .transpose()
                    .map_err(|_| Self::selector_error())?;
                let to = (!window.to.is_empty())
                    .then(|| DateTime::parse_from_rfc3339(&window.to).map(|value| value.to_utc()))
                    .transpose()
                    .map_err(|_| Self::selector_error())?;
                Ok::<_, ControlError>(VisibilityTimeRange { from, to })
            })
            .transpose()?;
        Ok(BatchSelector {
            workflow_id: (!selector.workflow_id.is_empty()).then_some(selector.workflow_id),
            pinned_workflow_version: (!selector.pinned_workflow_version.is_empty())
                .then_some(selector.pinned_workflow_version),
            pinned_build_id: (!selector.pinned_build_id.is_empty())
                .then_some(selector.pinned_build_id),
            statuses: selector
                .statuses
                .into_iter()
                .map(|status| status.to_ascii_lowercase())
                .collect(),
            error_codes: selector.error_codes,
            error_classes: selector.error_classes,
            failed_node: (!selector.failed_node.is_empty()).then_some(selector.failed_node),
            window,
        })
    }

    fn batch_action(action: pb::BatchAction) -> Result<BatchAction, ControlError> {
        let parsed = match action.r#type.as_str() {
            "rerun_from_failed_node"
                if action.target_version.is_empty() && action.reason.is_empty() =>
            {
                Ok(BatchAction::RerunFromFailedNode)
            }
            "restart_as_new" if action.target_version.is_empty() && action.reason.is_empty() => {
                Ok(BatchAction::RestartAsNew)
            }
            "migrate" if action.reason.is_empty() => Ok(BatchAction::Migrate {
                target_version: action.target_version,
            }),
            "cancel" if action.target_version.is_empty() => Ok(BatchAction::Cancel {
                reason: action.reason,
            }),
            "terminate" if action.target_version.is_empty() => Ok(BatchAction::Terminate {
                reason: action.reason,
            }),
            _ => Err(Self::batch_error("BATCH_ACTION_UNSUPPORTED")),
        }?;
        parsed
            .validate()
            .map_err(|_| Self::batch_error("BATCH_ACTION_UNSUPPORTED"))?;
        Ok(parsed)
    }

    fn batch_action_message(action: BatchAction) -> pb::BatchAction {
        let (kind, target_version, reason) = match action {
            BatchAction::RerunFromFailedNode => {
                ("rerun_from_failed_node", String::new(), String::new())
            }
            BatchAction::RestartAsNew => ("restart_as_new", String::new(), String::new()),
            BatchAction::Migrate { target_version } => ("migrate", target_version, String::new()),
            BatchAction::Cancel { reason } => ("cancel", String::new(), reason),
            BatchAction::Terminate { reason } => ("terminate", String::new(), reason),
        };
        pb::BatchAction {
            r#type: kind.to_owned(),
            target_version,
            reason,
        }
    }

    fn page_size(requested: u32, maximum: usize) -> Result<usize, ControlError> {
        let requested = if requested == 0 { 50 } else { requested };
        let requested = usize::try_from(requested).unwrap_or(usize::MAX);
        if requested == 0 || requested > maximum.min(MAX_VISIBILITY_QUERY_PAGE_SIZE) {
            return Err(visibility::query_error(VisibilityQueryError::InvalidFilter));
        }
        Ok(requested)
    }

    fn batch_fingerprint(parts: &[&[u8]]) -> String {
        let mut digest = Sha256::new();
        for part in parts {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part);
        }
        format!("sha256:{}", hex::encode(digest.finalize()))
    }

    fn decode_batch_cursor(cursor: &str) -> Result<(u64, &str), ControlError> {
        let (batch_id, offset) = cursor
            .split_once('.')
            .ok_or_else(|| Self::batch_error("BATCH_CURSOR_INVALID"))?;
        if batch_id.is_empty() || batch_id.len() > 128 || offset.len() > 20 {
            return Err(Self::batch_error("BATCH_CURSOR_INVALID"));
        }
        let offset = offset
            .parse::<u64>()
            .map_err(|_| Self::batch_error("BATCH_CURSOR_INVALID"))?;
        Ok((offset, batch_id))
    }

    fn selector_message(selector: BatchSelector) -> pb::BatchSelector {
        pb::BatchSelector {
            workflow_id: selector.workflow_id.unwrap_or_default(),
            pinned_workflow_version: selector.pinned_workflow_version.unwrap_or_default(),
            pinned_build_id: selector.pinned_build_id.unwrap_or_default(),
            statuses: selector.statuses,
            error_codes: selector.error_codes,
            error_classes: selector.error_classes,
            failed_node: selector.failed_node.unwrap_or_default(),
            window: selector.window.map(|window| pb::TimeRange {
                from: window
                    .from
                    .map(|time| time.to_rfc3339())
                    .unwrap_or_default(),
                to: window.to.map(|time| time.to_rfc3339()).unwrap_or_default(),
            }),
        }
    }

    fn receipt_message(receipt: BatchReceipt) -> pb::BatchReceipt {
        pb::BatchReceipt {
            scope: Some(pb::Scope {
                organization: receipt.scope.organization_id,
                project: receipt.scope.project_id,
                environment: receipt.scope.environment,
            }),
            batch_id: receipt.batch_id,
            command_id: receipt.command_id,
            principal: receipt.principal,
            selector: Some(Self::selector_message(receipt.selector)),
            preview_id: receipt.preview_id,
            preview_digest: receipt.preview_digest,
            action: Some(Self::batch_action_message(receipt.action)),
            state: receipt.state.as_str().into(),
            total: receipt.total,
            eligible: receipt.eligible,
            restarted: receipt.restarted,
            skipped: receipt.skipped,
            conflicts: receipt.conflicts,
            ineligible: receipt.ineligible,
            failed: receipt.failed,
            consecutive_failures: receipt.consecutive_failures,
            revision: receipt.revision,
            created_at: receipt.created_at.to_rfc3339(),
            updated_at: receipt.updated_at.to_rfc3339(),
            deadline_at: receipt.deadline_at.to_rfc3339(),
        }
    }

    fn command_receipt_message(receipt: BatchCommandReceipt) -> pb::BatchCommandReceipt {
        pb::BatchCommandReceipt {
            command_id: receipt.command_id,
            batch: Some(Self::receipt_message(receipt.batch)),
            duplicate: receipt.duplicate,
        }
    }

    fn decode_cursor(cursor: &str) -> Result<(&str, u64), ControlError> {
        let (preview_id, offset) = cursor
            .split_once('.')
            .ok_or_else(|| Self::batch_error("BATCH_PREVIEW_EXPIRED"))?;
        if preview_id.is_empty() || preview_id.len() > 128 || offset.len() > 20 {
            return Err(Self::batch_error("BATCH_PREVIEW_EXPIRED"));
        }
        let offset = offset
            .parse::<u64>()
            .map_err(|_| Self::batch_error("BATCH_PREVIEW_EXPIRED"))?;
        Ok((preview_id, offset))
    }

    fn selector_error() -> ControlError {
        let mut error = ControlError::invalid("batch recovery selector is invalid");
        error.envelope = Box::new(FlektorError::scoped(
            "visibility",
            "VISIBILITY_FILTER_INVALID",
            ErrorPhase::Validation,
            "batch recovery selector is invalid",
        ));
        error
    }

    fn batch_error(code: &'static str) -> ControlError {
        let (grpc, message) = match code {
            "BATCH_TOO_LARGE" => (
                ControlErrorCode::ResourceExhausted,
                "batch recovery selection exceeds its configured execution limit",
            ),
            "BATCH_ACTION_UNSUPPORTED" => (
                ControlErrorCode::InvalidArgument,
                "batch recovery action is not supported",
            ),
            "BATCH_PREVIEW_EXPIRED" => (
                ControlErrorCode::NotFound,
                "batch recovery preview is expired or unavailable",
            ),
            "BATCH_NOT_FOUND" => (
                ControlErrorCode::NotFound,
                "batch recovery receipt is unavailable",
            ),
            "BATCH_TRIPPED" => (
                ControlErrorCode::Conflict,
                "batch recovery stopped after its consecutive failure threshold",
            ),
            "BATCH_STATE_INVALID" | "BATCH_REVISION_CONFLICT" | "BATCH_CURSOR_INVALID" => (
                ControlErrorCode::Conflict,
                "batch recovery command conflicts with the current batch state",
            ),
            "BATCH_CLAIM_LOST" => (
                ControlErrorCode::Unavailable,
                "batch recovery worker claim was lost",
            ),
            _ => (
                ControlErrorCode::Unavailable,
                "batch recovery service is unavailable",
            ),
        };
        let mut error = ControlError::new(grpc, message);
        error.envelope = Box::new(FlektorError::scoped(
            "sdk",
            code,
            ErrorPhase::Dispatch,
            message,
        ));
        error
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    fn store_error(error: BatchStoreError) -> ControlError {
        match error {
            BatchStoreError::NotFound => Self::batch_error("BATCH_NOT_FOUND"),
            BatchStoreError::InvalidSelector => Self::selector_error(),
            BatchStoreError::InvalidState => Self::batch_error("BATCH_STATE_INVALID"),
            BatchStoreError::InProgress => Self::batch_error("BATCH_CLAIM_LOST"),
            BatchStoreError::Capacity | BatchStoreError::ItemLimit | BatchStoreError::Conflict => {
                Self::batch_error("BATCH_REVISION_CONFLICT")
            }
            BatchStoreError::Unavailable => Self::batch_error("BATCH_PREVIEW_UNAVAILABLE"),
        }
    }
}

struct BatchRunMetricsGuard {
    started_at: Instant,
}

impl BatchRunMetricsGuard {
    fn new() -> Self {
        Metrics::batch_recovery_active_batches(1);
        Self {
            started_at: Instant::now(),
        }
    }
}

impl Drop for BatchRunMetricsGuard {
    fn drop(&mut self) {
        Metrics::batch_recovery_active_batches(-1);
        Metrics::batch_recovery_duration(self.started_at.elapsed());
    }
}

struct BatchInFlightMetricsGuard;

impl BatchInFlightMetricsGuard {
    fn new() -> Self {
        Metrics::batch_recovery_in_flight(1);
        Self
    }
}

impl Drop for BatchInFlightMetricsGuard {
    fn drop(&mut self) {
        Metrics::batch_recovery_in_flight(-1);
    }
}

pub(super) struct BatchRateLimiter {
    interval: StdDuration,
    next_permit: Mutex<TokioInstant>,
}

impl BatchRateLimiter {
    fn new(rate_per_second: usize) -> Self {
        let rate_per_second = u64::try_from(rate_per_second).unwrap_or(1).max(1);
        let interval = StdDuration::from_nanos(1_000_000_000u64.div_ceil(rate_per_second));
        let scheduling_margin = (interval / 100).max(StdDuration::from_micros(1));
        Self {
            interval: interval.saturating_add(scheduling_margin),
            next_permit: Mutex::new(TokioInstant::now()),
        }
    }

    pub(super) async fn acquire(&self) {
        let mut next_permit = self.next_permit.lock().await;
        loop {
            let now = TokioInstant::now();
            if *next_permit <= now {
                *next_permit = now + self.interval;
                return;
            }
            let deadline = *next_permit;
            drop(next_permit);
            TimeSleepUntil(deadline).await;
            next_permit = self.next_permit.lock().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BatchRateLimiter, EmbeddedControlHost};
    use crate::contracts::ports::BatchAction;
    use crate::protocol_impl::control::ControlErrorCode;
    use crate::protocol_impl::flektor_control_v1 as pb;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::Instant;
    use tokio::time::advance as TimeAdvance;

    #[test]
    fn unsupported_batch_action_returns_a_typed_invalid_argument() {
        // Arrange
        let action = pb::BatchAction {
            r#type: "restart_from_prefix".into(),
            target_version: String::new(),
            reason: String::new(),
        };

        // Act
        let error = EmbeddedControlHost::batch_action(action).expect_err("unsupported action");

        // Assert
        assert_eq!(error.code, ControlErrorCode::InvalidArgument);
        assert_eq!(error.envelope.code_str(), "BATCH_ACTION_UNSUPPORTED");
    }

    #[test]
    fn batch_action_keeps_migration_targets_and_control_reasons() {
        // Arrange
        let migrate = pb::BatchAction {
            r#type: "migrate".into(),
            target_version: "2.0.0".into(),
            reason: String::new(),
        };
        let terminate = pb::BatchAction {
            r#type: "terminate".into(),
            target_version: String::new(),
            reason: "retired workflow version".into(),
        };

        // Act
        let parsed_migrate = EmbeddedControlHost::batch_action(migrate)
            .expect("migration action retains its target version");
        let parsed_terminate = EmbeddedControlHost::batch_action(terminate)
            .expect("termination action retains its reason");

        // Assert
        assert_eq!(
            parsed_migrate,
            BatchAction::Migrate {
                target_version: "2.0.0".into()
            }
        );
        assert_eq!(
            parsed_terminate,
            BatchAction::Terminate {
                reason: "retired workflow version".into()
            }
        );
    }

    #[test]
    fn batch_selector_carries_pins_and_nonterminal_statuses() {
        // Arrange
        let selector = pb::BatchSelector {
            workflow_id: "orders".into(),
            pinned_workflow_version: "1.4.0".into(),
            pinned_build_id: "build-42".into(),
            statuses: vec!["RUNNING".into(), "WAITING".into(), "PAUSED".into()],
            ..pb::BatchSelector::default()
        };

        // Act
        let selector = EmbeddedControlHost::batch_selector(Some(selector))
            .expect("nonterminal pinned selector parses");
        selector
            .validate()
            .expect("nonterminal statuses are supported");
        let filter = selector.visibility_filter();

        // Assert
        assert_eq!(selector.pinned_workflow_version.as_deref(), Some("1.4.0"));
        assert_eq!(selector.pinned_build_id.as_deref(), Some("build-42"));
        assert_eq!(filter.statuses, ["running", "waiting", "paused"]);
        assert_eq!(filter.pinned_workflow_versions, ["1.4.0"]);
        assert_eq!(filter.pinned_build_ids, ["build-42"]);
    }

    #[test]
    fn batch_selection_at_the_hard_limit_is_accepted() {
        // Arrange
        let observed = 10;
        let maximum = 10;

        // Act
        let result = EmbeddedControlHost::check_execution_limit(observed, maximum);

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn batch_selection_above_the_hard_limit_reports_the_observed_count() {
        // Arrange
        let observed = 11;
        let maximum = 10;

        // Act
        let error = EmbeddedControlHost::check_execution_limit(observed, maximum)
            .expect_err("selection above the hard limit");

        // Assert
        assert_eq!(error.code, ControlErrorCode::ResourceExhausted);
        assert_eq!(error.envelope.code_str(), "BATCH_TOO_LARGE");
        assert_eq!(error.envelope.details["observed"].as_u64(), Some(observed));
        assert_eq!(
            error.envelope.details["maximum"].as_u64(),
            Some(maximum as u64)
        );
    }

    #[test]
    fn batch_page_size_cannot_exceed_the_visibility_ceiling() {
        // Arrange
        let requested = 201;

        // Act
        let error = EmbeddedControlHost::page_size(requested, 200)
            .expect_err("page size above the configured maximum");

        // Assert
        assert_eq!(error.code, ControlErrorCode::InvalidArgument);
    }

    #[test]
    fn selector_rejects_malformed_time_bounds_without_echoing_them() {
        // Arrange
        let selector = Some(pb::BatchSelector {
            window: Some(pb::TimeRange {
                from: "secret-invalid-time".into(),
                to: String::new(),
            }),
            ..pb::BatchSelector::default()
        });

        // Act
        let error = EmbeddedControlHost::batch_selector(selector)
            .expect_err("malformed time bounds are rejected");

        // Assert
        assert!(matches!(error.code, ControlErrorCode::InvalidArgument));
        assert!(!error.message.contains("secret-invalid-time"));
        assert_eq!(error.envelope.code_str(), "VISIBILITY_FILTER_INVALID");
    }

    #[test]
    fn malformed_preview_cursor_is_reported_as_expired() {
        // Arrange
        let cursor = "invalid-cursor";

        // Act
        let error = EmbeddedControlHost::decode_cursor(cursor).expect_err("malformed cursor");

        // Assert
        assert_eq!(error.code, ControlErrorCode::NotFound);
        assert_eq!(error.envelope.code_str(), "BATCH_PREVIEW_EXPIRED");
    }

    #[test]
    fn preview_cursor_preserves_the_offset_for_the_next_page() {
        // Arrange
        let cursor = "preview-id.50";

        // Act
        let (preview_id, offset) =
            EmbeddedControlHost::decode_cursor(cursor).expect("well-formed preview cursor");

        // Assert
        assert_eq!(preview_id, "preview-id");
        assert_eq!(offset, 50);
    }

    #[tokio::test(start_paused = true)]
    async fn scheduler_delay_does_not_release_rate_limit_permits_in_a_burst() {
        // Arrange
        let limiter = Arc::new(BatchRateLimiter::new(2));
        let started_at = Instant::now();
        limiter.acquire().await;
        TimeAdvance(Duration::from_secs(2)).await;

        // Act
        let first_limiter = Arc::clone(&limiter);
        let first = tokio::spawn(async move {
            first_limiter.acquire().await;
            Instant::now()
        });
        let second_limiter = Arc::clone(&limiter);
        let second = tokio::spawn(async move {
            second_limiter.acquire().await;
            Instant::now()
        });
        let first_at = first.await.expect("first limiter waiter");
        let second_at = second.await.expect("second limiter waiter");

        // Assert
        assert_eq!(first_at.duration_since(started_at), Duration::from_secs(2));
        assert!(second_at.duration_since(first_at) >= Duration::from_millis(500));
    }
}
