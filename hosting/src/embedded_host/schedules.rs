use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::ProductScope;
use flektor_contracts::domain::error::{CoreError, ErrorPhase};
use flektor_contracts::domain::runtime::{AdminCommandId, AdminScope, AdminSelector, AdminState};
use flektor_contracts::domain::workflow::VersionSelector;
use flektor_contracts::ports::{
    AdminAuditEvent, AdminAuditEventInput, AdminAuditKind, AdminAuditPolicy,
    AuthorizationPermission, ScheduleCatchUp, ScheduleMutation, ScheduleOccurrenceCommandKind,
    ScheduleOccurrenceCommandReceipt, ScheduleOccurrenceCommandRequest, ScheduleOccurrenceOutcome,
    ScheduleOccurrenceSkipReason, SchedulePageRequest, ScheduleRecord, ScheduleStatus,
    ScheduleStorePort, ScheduleTarget, ScheduleWriteReceipt, ScheduleWriteRequest,
    VerifiedIdentity,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::contracts::durable_types::DEFAULT_MAX_SCHEDULE_BACKFILL;
use crate::core_runtime::operational_limits::{
    DEFAULT_SCHEDULE_BACKFILL_RANGE_MS, DEFAULT_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE,
    MAX_SCHEDULE_BACKFILL_RANGE_MS, MAX_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE,
};

use crate::core_runtime::schedule_api::{ScheduleDefinition, ScheduleSpec};
use crate::engine_core::internal::ControlScope;
use crate::protocol_impl::control::{ControlError, ControlRequestContext};
use crate::protocol_impl::flektor_control_v1 as pb;

use super::EmbeddedControlHost;

const MAX_SCHEDULE_SPEC_BYTES: usize = 65_536;

struct AuthorizedScheduleMutation {
    identity: VerifiedIdentity,
    scope: ProductScope,
    schedule_id: String,
    command_id: String,
    expected_revision: u64,
    mutation: ScheduleMutation,
    audit_policy: AdminAuditPolicy,
    now: DateTime<Utc>,
}

struct ScheduleAuditTransition {
    permission: AuthorizationPermission,
    kind: AdminAuditKind,
    state: AdminState,
    applied_revision: Option<u64>,
}

mod dispatch;
pub(super) use dispatch::ScheduleDispatcher;

impl EmbeddedControlHost {
    pub(super) async fn handle_create_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::CreateScheduleRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        let scope = Self::schedule_scope(request.scope)?;
        let identity = self
            .authorize_schedule(&context, &scope, &request.schedule_id)
            .await?;
        self.schedule_store()?;
        let spec = Self::parse_schedule_spec(&request.spec_json)?;
        let target = Self::schedule_target(request.target)?;
        Self::validate_schedule_definition(
            &request.schedule_id,
            &request.workflow_id,
            &target,
            &spec,
        )?;
        self.ensure_schedule_workflow(&scope, &request.workflow_id, &target)
            .await?;
        let now = Utc::now();
        let (spec, next_run_at) = Self::schedule_write_fields(&spec, now)?;
        let mutation = ScheduleMutation::Create {
            workflow_id: request.workflow_id,
            target,
            spec,
            next_run_at,
        };
        self.apply_authorized_schedule_mutation(AuthorizedScheduleMutation {
            identity,
            scope,
            schedule_id: request.schedule_id,
            command_id: request.command_id,
            expected_revision: 0,
            mutation,
            audit_policy: AdminAuditPolicy::Required,
            now,
        })
        .await
        .map(Self::schedule_receipt)
    }

    pub(super) async fn handle_get_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::GetScheduleRequest,
    ) -> Result<pb::ScheduleRecord, ControlError> {
        let scope = Self::schedule_scope(request.scope)?;
        self.authorize_schedule(&context, &scope, &request.schedule_id)
            .await?;
        let store = self.schedule_store()?;
        let record = store
            .get_schedule(&scope, &request.schedule_id)
            .await
            .map_err(Self::schedule_error)?
            .ok_or_else(|| Self::schedule_error(CoreError::ScheduleNotFound))?;
        Self::schedule_record(record)
    }

    pub(super) async fn handle_get_schedule_receipt(
        &self,
        context: ControlRequestContext,
        request: pb::GetScheduleReceiptRequest,
    ) -> Result<pb::GetScheduleReceiptResponse, ControlError> {
        let scope = Self::schedule_scope(request.scope)?;
        self.authorize_schedule(&context, &scope, &request.schedule_id)
            .await?;
        if request.command_id.trim().is_empty() {
            return Err(Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule command id is invalid".into(),
            }));
        }
        let store = self.schedule_store()?;
        let receipt = match pb::ScheduleReceiptKind::try_from(request.receipt_kind) {
            Ok(pb::ScheduleReceiptKind::Write) => store
                .schedule_write_command_receipt(&scope, &request.command_id)
                .await
                .map_err(Self::schedule_error)?
                .filter(|receipt| receipt.schedule_id == request.schedule_id)
                .map(|receipt| {
                    pb::get_schedule_receipt_response::Receipt::WriteReceipt(
                        Self::schedule_receipt(receipt),
                    )
                }),
            Ok(pb::ScheduleReceiptKind::Occurrences) => store
                .schedule_occurrence_command_receipt(&scope, &request.command_id)
                .await
                .map_err(Self::schedule_error)?
                .filter(|receipt| receipt.schedule_id == request.schedule_id)
                .map(|receipt| {
                    pb::get_schedule_receipt_response::Receipt::OccurrencesReceipt(
                        Self::schedule_occurrences_receipt(receipt),
                    )
                }),
            Ok(pb::ScheduleReceiptKind::Unspecified) | Err(_) => {
                return Err(Self::schedule_error(CoreError::InvalidCommand {
                    reason: "schedule receipt kind is invalid".into(),
                }));
            }
        };
        receipt
            .map(|receipt| pb::GetScheduleReceiptResponse {
                receipt: Some(receipt),
            })
            .ok_or_else(|| Self::schedule_error(CoreError::ScheduleNotFound))
    }

    pub(super) async fn handle_list_schedules(
        &self,
        context: ControlRequestContext,
        request: pb::ListSchedulesRequest,
    ) -> Result<pb::ListSchedulesResponse, ControlError> {
        let scope = Self::schedule_scope(request.scope)?;
        self.authorize_schedule(&context, &scope, "list").await?;
        let store = self.schedule_store()?;
        let page_size = if request.page_size == 0 {
            self.control_page_size()
        } else {
            request.page_size
        };
        if page_size > self.control_page_size() {
            return Err(Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule page size is invalid".into(),
            }));
        }
        let status = match pb::ScheduleStatus::try_from(request.status) {
            Ok(pb::ScheduleStatus::Unspecified) => None,
            Ok(pb::ScheduleStatus::Active) => Some(ScheduleStatus::Active),
            Ok(pb::ScheduleStatus::Paused) => Some(ScheduleStatus::Paused),
            Ok(pb::ScheduleStatus::Deleted) => Some(ScheduleStatus::Deleted),
            Err(_) => {
                return Err(Self::schedule_error(CoreError::InvalidCommand {
                    reason: "schedule status filter is invalid".into(),
                }));
            }
        };
        let page = store
            .list_schedules(SchedulePageRequest {
                scope,
                page_size,
                cursor: (!request.cursor.is_empty()).then_some(request.cursor),
                status,
            })
            .await
            .map_err(Self::schedule_error)?;
        Ok(pb::ListSchedulesResponse {
            schedules: page
                .schedules
                .into_iter()
                .map(Self::schedule_record)
                .collect::<Result<Vec<_>, _>>()?,
            next_cursor: page.next_cursor.unwrap_or_default(),
        })
    }

    pub(super) async fn handle_update_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::UpdateScheduleRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        let scope = Self::schedule_scope(request.scope)?;
        let identity = self
            .authorize_schedule(&context, &scope, &request.schedule_id)
            .await?;
        self.schedule_store()?;
        let spec = Self::parse_schedule_spec(&request.spec_json)?;
        let target = Self::schedule_target(request.target)?;
        Self::validate_schedule_definition(
            &request.schedule_id,
            &request.workflow_id,
            &target,
            &spec,
        )?;
        self.ensure_schedule_workflow(&scope, &request.workflow_id, &target)
            .await?;
        let now = Utc::now();
        let (spec, next_run_at) = Self::schedule_write_fields(&spec, now)?;
        let mutation = ScheduleMutation::Update {
            workflow_id: request.workflow_id,
            target,
            spec,
            next_run_at,
        };
        self.apply_authorized_schedule_mutation(AuthorizedScheduleMutation {
            identity,
            scope,
            schedule_id: request.schedule_id,
            command_id: request.command_id,
            expected_revision: request.expected_revision,
            mutation,
            audit_policy: AdminAuditPolicy::Required,
            now,
        })
        .await
        .map(Self::schedule_receipt)
    }

    pub(super) async fn handle_pause_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::ChangeScheduleStateRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        self.handle_schedule_state_change(
            context,
            request,
            ScheduleMutation::Pause,
            AdminAuditPolicy::BestEffort,
        )
        .await
    }

    pub(super) async fn handle_resume_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::ChangeScheduleStateRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        let scope = Self::schedule_scope(request.scope.clone())?;
        let identity = self
            .authorize_schedule(&context, &scope, &request.schedule_id)
            .await?;
        let store = self.schedule_store()?;
        let current = store
            .get_schedule(&scope, &request.schedule_id)
            .await
            .map_err(Self::schedule_error)?
            .ok_or_else(|| Self::schedule_error(CoreError::ScheduleNotFound))?;
        let spec = Self::parse_schedule_spec_value(current.spec)?;
        let catch_up = match pb::ScheduleCatchUpMode::try_from(request.catch_up_mode) {
            Ok(pb::ScheduleCatchUpMode::Skip) if request.catch_up_count == 0 => {
                ScheduleCatchUp::Skip
            }
            Ok(pb::ScheduleCatchUpMode::Bounded) => {
                ScheduleCatchUp::Bounded(request.catch_up_count)
            }
            _ => {
                return Err(Self::schedule_error(CoreError::InvalidCommand {
                    reason: "schedule catch-up policy is invalid".into(),
                }));
            }
        };
        catch_up.validate().map_err(Self::schedule_error)?;
        let now = Utc::now();
        let next_run_at = Self::next_schedule_occurrence(&spec, now)?;
        let missed_occurrences = match (catch_up, current.next_run_at) {
            (ScheduleCatchUp::Bounded(limit), Some(first)) => spec
                .missed_occurrences(first, now, limit as usize)
                .map_err(Self::schedule_error)?,
            _ => Vec::new(),
        };
        self.apply_authorized_schedule_mutation(AuthorizedScheduleMutation {
            identity,
            scope,
            schedule_id: request.schedule_id,
            command_id: request.command_id,
            expected_revision: request.expected_revision,
            mutation: ScheduleMutation::Resume {
                next_run_at,
                catch_up,
                missed_occurrences,
            },
            audit_policy: AdminAuditPolicy::BestEffort,
            now,
        })
        .await
        .map(Self::schedule_receipt)
    }

    pub(super) async fn handle_delete_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::ChangeScheduleStateRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        self.handle_schedule_state_change(
            context,
            request,
            ScheduleMutation::Delete,
            AdminAuditPolicy::Required,
        )
        .await
    }

    pub(super) async fn handle_trigger_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::TriggerScheduleRequest,
    ) -> Result<pb::ScheduleOccurrencesReceipt, ControlError> {
        let expected_revision = Self::required_schedule_revision(request.expected_revision)?;
        let store = self.schedule_store()?;
        let scope = Self::schedule_scope(request.scope)?;
        let identity = self
            .authorize_schedule(&context, &scope, &request.schedule_id)
            .await?;
        let schedule = store
            .get_schedule(&scope, &request.schedule_id)
            .await
            .map_err(Self::schedule_error)?
            .ok_or_else(|| Self::schedule_error(CoreError::ScheduleNotFound))?;
        Self::parse_schedule_spec_value(schedule.spec.clone())?;
        let occurrence_at = Utc::now();
        let fingerprint = Self::schedule_occurrence_fingerprint(
            &scope,
            &request.schedule_id,
            &serde_json::json!({
                "kind": "trigger",
                "triggerId": request.trigger_id.as_str(),
                "expectedRevision": expected_revision,
            }),
        )?;
        let command_id = request.command_id;
        self.record_schedule_audit(
            &identity,
            &scope,
            &command_id,
            schedule.revision,
            ScheduleAuditTransition {
                permission: AuthorizationPermission::ScheduleControl,
                kind: AdminAuditKind::Requested,
                state: AdminState::Requested,
                applied_revision: None,
            },
            AdminAuditPolicy::Required,
        )
        .await?;
        let result = self
            .run_schedule_occurrence_command(
                store,
                &scope,
                ScheduleOccurrenceCommandRequest {
                    scope: scope.clone(),
                    schedule_id: request.schedule_id,
                    command_id: command_id.clone(),
                    fingerprint,
                    expected_revision: Some(expected_revision),
                    principal: identity.principal.subject.clone(),
                    kind: ScheduleOccurrenceCommandKind::Trigger {
                        trigger_id: request.trigger_id,
                    },
                    occurrence_times: vec![occurrence_at],
                },
                1,
            )
            .await;
        match result {
            Ok(receipt) => {
                self.record_schedule_audit(
                    &identity,
                    &scope,
                    &command_id,
                    schedule.revision,
                    ScheduleAuditTransition {
                        permission: AuthorizationPermission::ScheduleControl,
                        kind: AdminAuditKind::Result,
                        state: AdminState::Applied,
                        applied_revision: Some(schedule.revision),
                    },
                    AdminAuditPolicy::Required,
                )
                .await?;
                Ok(Self::schedule_occurrences_receipt(receipt))
            }
            Err(error) => {
                self.record_schedule_audit(
                    &identity,
                    &scope,
                    &command_id,
                    schedule.revision,
                    ScheduleAuditTransition {
                        permission: AuthorizationPermission::ScheduleControl,
                        kind: AdminAuditKind::Result,
                        state: AdminState::Failed,
                        applied_revision: None,
                    },
                    AdminAuditPolicy::Required,
                )
                .await?;
                Err(error)
            }
        }
    }

    pub(super) async fn handle_backfill_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::BackfillScheduleRequest,
    ) -> Result<pb::ScheduleOccurrencesReceipt, ControlError> {
        let expected_revision = Self::required_schedule_revision(Some(request.expected_revision))?;
        let store = self.schedule_store()?;
        let scope = Self::schedule_scope(request.scope)?;
        let identity = self
            .authorize_schedule(&context, &scope, &request.schedule_id)
            .await?;
        self.authorize_schedule_permission(
            &identity,
            &scope,
            &request.schedule_id,
            AuthorizationPermission::ScheduleBackfill,
        )
        .await?;
        let schedule = store
            .get_schedule(&scope, &request.schedule_id)
            .await
            .map_err(Self::schedule_error)?
            .ok_or_else(|| Self::schedule_error(CoreError::ScheduleNotFound))?;
        let spec = Self::parse_schedule_spec_value(schedule.spec.clone())?;
        let from = Self::schedule_timestamp(&request.from)?;
        let to = Self::schedule_timestamp(&request.to)?;
        let max_range_ms = self
            .runtime_config
            .try_integer_at("schedules.maxBackfillRangeMs")
            .unwrap_or(DEFAULT_SCHEDULE_BACKFILL_RANGE_MS)
            .min(MAX_SCHEDULE_BACKFILL_RANGE_MS);
        let max_range = ChronoDuration::milliseconds(
            i64::try_from(max_range_ms)
                .map_err(|_| Self::schedule_error(CoreError::ScheduleBackfillTooLarge))?,
        );
        let configured_max_occurrences = self
            .runtime_config
            .try_integer_at("schedules.maxBackfillOccurrences")
            .unwrap_or(u64::from(DEFAULT_MAX_SCHEDULE_BACKFILL))
            .min(u64::from(DEFAULT_MAX_SCHEDULE_BACKFILL));
        let permitted_max_occurrences =
            u64::from(spec.max_backfill).min(configured_max_occurrences);
        Self::validate_schedule_backfill_bounds(
            from,
            to,
            max_range,
            request.max_occurrences,
            permitted_max_occurrences,
        )
        .map_err(Self::schedule_error)?;
        let definition = ScheduleDefinition::from_spec(
            schedule.schedule_id.clone(),
            schedule.workflow_id.clone(),
            schedule.target.selector_value().to_owned(),
            spec.clone(),
        )
        .map_err(Self::schedule_error)?;
        let occurrences = definition
            .occurrences_between_bounded(from, to, request.max_occurrences)
            .map_err(Self::schedule_error)?;
        let occurrence_times = occurrences
            .into_iter()
            .map(|occurrence| occurrence.occurrence_at)
            .collect();
        let fingerprint = Self::schedule_occurrence_fingerprint(
            &scope,
            &request.schedule_id,
            &serde_json::json!({
                "kind": "backfill",
                "from": request.from,
                "to": request.to,
                "maxOccurrences": request.max_occurrences,
                "expectedRevision": expected_revision,
            }),
        )?;
        let command_id = request.command_id;
        let max_concurrent = self
            .runtime_config
            .try_integer_at("schedules.maxConcurrentBackfillsPerScope")
            .unwrap_or(DEFAULT_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE)
            .clamp(1, MAX_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE);
        self.record_schedule_audit(
            &identity,
            &scope,
            &command_id,
            schedule.revision,
            ScheduleAuditTransition {
                permission: AuthorizationPermission::ScheduleControl,
                kind: AdminAuditKind::Requested,
                state: AdminState::Requested,
                applied_revision: None,
            },
            AdminAuditPolicy::Required,
        )
        .await?;
        self.record_schedule_audit(
            &identity,
            &scope,
            &command_id,
            schedule.revision,
            ScheduleAuditTransition {
                permission: AuthorizationPermission::ScheduleBackfill,
                kind: AdminAuditKind::Requested,
                state: AdminState::Requested,
                applied_revision: None,
            },
            AdminAuditPolicy::Required,
        )
        .await?;
        let result = self
            .run_schedule_occurrence_command(
                store,
                &scope,
                ScheduleOccurrenceCommandRequest {
                    scope: scope.clone(),
                    schedule_id: request.schedule_id,
                    command_id: command_id.clone(),
                    fingerprint,
                    expected_revision: Some(expected_revision),
                    principal: identity.principal.subject.clone(),
                    kind: ScheduleOccurrenceCommandKind::Backfill,
                    occurrence_times,
                },
                u32::try_from(max_concurrent)
                    .map_err(|_| Self::schedule_error(CoreError::ScheduleBackfillBusy))?,
            )
            .await;
        match result {
            Ok(receipt) => {
                self.record_schedule_audit(
                    &identity,
                    &scope,
                    &command_id,
                    schedule.revision,
                    ScheduleAuditTransition {
                        permission: AuthorizationPermission::ScheduleControl,
                        kind: AdminAuditKind::Result,
                        state: AdminState::Applied,
                        applied_revision: Some(schedule.revision),
                    },
                    AdminAuditPolicy::Required,
                )
                .await?;
                self.record_schedule_audit(
                    &identity,
                    &scope,
                    &command_id,
                    schedule.revision,
                    ScheduleAuditTransition {
                        permission: AuthorizationPermission::ScheduleBackfill,
                        kind: AdminAuditKind::Result,
                        state: AdminState::Applied,
                        applied_revision: Some(schedule.revision),
                    },
                    AdminAuditPolicy::Required,
                )
                .await?;
                Ok(Self::schedule_occurrences_receipt(receipt))
            }
            Err(error) => {
                self.record_schedule_audit(
                    &identity,
                    &scope,
                    &command_id,
                    schedule.revision,
                    ScheduleAuditTransition {
                        permission: AuthorizationPermission::ScheduleControl,
                        kind: AdminAuditKind::Result,
                        state: AdminState::Failed,
                        applied_revision: None,
                    },
                    AdminAuditPolicy::Required,
                )
                .await?;
                self.record_schedule_audit(
                    &identity,
                    &scope,
                    &command_id,
                    schedule.revision,
                    ScheduleAuditTransition {
                        permission: AuthorizationPermission::ScheduleBackfill,
                        kind: AdminAuditKind::Result,
                        state: AdminState::Failed,
                        applied_revision: None,
                    },
                    AdminAuditPolicy::Required,
                )
                .await?;
                Err(error)
            }
        }
    }

    async fn handle_schedule_state_change(
        &self,
        context: ControlRequestContext,
        request: pb::ChangeScheduleStateRequest,
        mutation: ScheduleMutation,
        audit_policy: AdminAuditPolicy,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        let scope = Self::schedule_scope(request.scope)?;
        let identity = self
            .authorize_schedule(&context, &scope, &request.schedule_id)
            .await?;
        self.apply_authorized_schedule_mutation(AuthorizedScheduleMutation {
            identity,
            scope,
            schedule_id: request.schedule_id,
            command_id: request.command_id,
            expected_revision: request.expected_revision,
            mutation,
            audit_policy,
            now: Utc::now(),
        })
        .await
        .map(Self::schedule_receipt)
    }

    async fn apply_authorized_schedule_mutation(
        &self,
        request: AuthorizedScheduleMutation,
    ) -> Result<ScheduleWriteReceipt, ControlError> {
        let AuthorizedScheduleMutation {
            identity,
            scope,
            schedule_id,
            command_id,
            expected_revision,
            mutation,
            audit_policy,
            now,
        } = request;
        let store = self.schedule_store()?;
        self.record_schedule_audit(
            &identity,
            &scope,
            &command_id,
            expected_revision,
            ScheduleAuditTransition {
                permission: AuthorizationPermission::ScheduleControl,
                kind: AdminAuditKind::Requested,
                state: AdminState::Requested,
                applied_revision: None,
            },
            audit_policy,
        )
        .await?;
        let fingerprint = Self::schedule_fingerprint(
            &scope,
            &schedule_id,
            &command_id,
            expected_revision,
            &mutation,
        )?;
        let result = store
            .apply_schedule_write(
                ScheduleWriteRequest {
                    scope: scope.clone(),
                    schedule_id,
                    command_id: command_id.clone(),
                    fingerprint,
                    expected_revision,
                    principal: identity.principal.subject.clone(),
                    mutation,
                },
                now,
            )
            .await;
        match result {
            Ok(receipt) => {
                self.record_schedule_audit(
                    &identity,
                    &scope,
                    &command_id,
                    expected_revision,
                    ScheduleAuditTransition {
                        permission: AuthorizationPermission::ScheduleControl,
                        kind: AdminAuditKind::Result,
                        state: AdminState::Applied,
                        applied_revision: Some(receipt.revision),
                    },
                    audit_policy,
                )
                .await?;
                Ok(receipt)
            }
            Err(error) => {
                self.record_schedule_audit(
                    &identity,
                    &scope,
                    &command_id,
                    expected_revision,
                    ScheduleAuditTransition {
                        permission: AuthorizationPermission::ScheduleControl,
                        kind: AdminAuditKind::Result,
                        state: AdminState::Failed,
                        applied_revision: None,
                    },
                    audit_policy,
                )
                .await?;
                Err(Self::schedule_error(error))
            }
        }
    }

    fn schedule_store(&self) -> Result<&dyn ScheduleStorePort, ControlError> {
        if self.schedule_dispatcher.is_none() {
            return Err(Self::schedule_error(CoreError::SchedulesUnavailable));
        }
        self.schedule_store
            .as_deref()
            .ok_or_else(|| Self::schedule_error(CoreError::SchedulesUnavailable))
    }

    async fn authorize_schedule(
        &self,
        context: &ControlRequestContext,
        scope: &ProductScope,
        _schedule_id: &str,
    ) -> Result<VerifiedIdentity, ControlError> {
        self.authorize_scope(
            context,
            scope,
            AuthorizationPermission::ScheduleControl,
            "schedule",
        )
        .await
    }

    async fn authorize_schedule_permission(
        &self,
        identity: &VerifiedIdentity,
        scope: &ProductScope,
        schedule_id: &str,
        permission: AuthorizationPermission,
    ) -> Result<(), ControlError> {
        let _ = schedule_id;
        self.authorize_verified_scope(identity, scope, permission, "schedule")
            .await
    }

    async fn record_schedule_audit(
        &self,
        identity: &VerifiedIdentity,
        scope: &ProductScope,
        command_id: &str,
        expected_revision: u64,
        transition: ScheduleAuditTransition,
        policy: AdminAuditPolicy,
    ) -> Result<(), ControlError> {
        let ScheduleAuditTransition {
            permission,
            kind,
            state,
            applied_revision,
        } = transition;
        let Some(audit) = self.schedule_audit.as_ref() else {
            return if policy == AdminAuditPolicy::Required {
                Err(Self::schedule_error(CoreError::AdminAuditUnavailable))
            } else {
                Ok(())
            };
        };
        let tenant_id = scope.project_id.clone();
        let tenant_scope = AdminScope::tenant(tenant_id.clone()).map_err(Self::schedule_error)?;
        let event = AdminAuditEvent::from_identity(
            identity,
            AdminAuditEventInput {
                kind,
                scope: tenant_scope,
                command_id: AdminCommandId::new(command_id).map_err(Self::schedule_error)?,
                permission,
                selector: AdminSelector::Tenant { tenant_id },
                expected_revision: Some(expected_revision),
                applied_revision,
                state,
            },
        )
        .map_err(Self::schedule_error)?;
        if let Err(error) = audit.record(event, policy).await
            && policy == AdminAuditPolicy::Required
        {
            return Err(Self::schedule_error(error));
        }
        Ok(())
    }

    async fn run_schedule_occurrence_command(
        &self,
        store: &dyn ScheduleStorePort,
        scope: &ProductScope,
        request: ScheduleOccurrenceCommandRequest,
        max_concurrent_backfills_per_scope: u32,
    ) -> Result<ScheduleOccurrenceCommandReceipt, ControlError> {
        let receipt = store
            .apply_schedule_occurrence_command(
                request,
                Utc::now(),
                max_concurrent_backfills_per_scope,
            )
            .await
            .map_err(Self::schedule_error)?;
        let dispatch_port = self
            .schedule_dispatcher
            .as_deref()
            .ok_or_else(|| Self::schedule_error(CoreError::SchedulesUnavailable))?;
        let holder = Uuid::new_v4().to_string();
        for occurrence in &receipt.occurrences {
            let Some(lease) = dispatch_port
                .claim_schedule_occurrence(
                    scope,
                    &receipt.schedule_id,
                    occurrence.occurrence_at,
                    Utc::now(),
                    &holder,
                    Duration::from_secs(30),
                )
                .await
                .map_err(Self::schedule_error)?
            else {
                continue;
            };
            if let Err(error) = self
                .dispatch_schedule_occurrence(dispatch_port, &lease)
                .await
            {
                let _ = dispatch_port.release_schedule_occurrence(&lease).await;
                return Err(error);
            }
        }
        let mut latest = store
            .schedule_occurrence_command_receipt(scope, &receipt.command_id)
            .await
            .map_err(Self::schedule_error)?
            .unwrap_or(receipt.clone());
        latest.duplicate = receipt.duplicate;
        Ok(latest)
    }

    fn schedule_occurrence_fingerprint(
        scope: &ProductScope,
        schedule_id: &str,
        body: &Value,
    ) -> Result<String, ControlError> {
        let body = serde_json::to_vec(&(scope, schedule_id, body)).map_err(|_| {
            Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule occurrence command is invalid".into(),
            })
        })?;
        let digest = Sha256::digest(body);
        Ok(format!("sha256:{}", hex::encode(digest)))
    }

    fn schedule_timestamp(value: &str) -> Result<DateTime<Utc>, ControlError> {
        DateTime::parse_from_rfc3339(value)
            .map(|value| value.with_timezone(&Utc))
            .map_err(|_| {
                Self::schedule_error(CoreError::InvalidCommand {
                    reason: "schedule timestamp is invalid".into(),
                })
            })
    }

    fn schedule_occurrences_receipt(
        receipt: ScheduleOccurrenceCommandReceipt,
    ) -> pb::ScheduleOccurrencesReceipt {
        pb::ScheduleOccurrencesReceipt {
            schedule_id: receipt.schedule_id,
            command_id: receipt.command_id,
            occurrences: receipt
                .occurrences
                .into_iter()
                .map(|occurrence| {
                    let (outcome, skip_reason) = match occurrence.outcome {
                        ScheduleOccurrenceOutcome::Created => {
                            (pb::ScheduleOccurrenceOutcome::Created, None)
                        }
                        ScheduleOccurrenceOutcome::Duplicate => {
                            (pb::ScheduleOccurrenceOutcome::Duplicate, None)
                        }
                        ScheduleOccurrenceOutcome::Skipped { reason } => (
                            pb::ScheduleOccurrenceOutcome::Skipped,
                            Some(Self::schedule_skip_reason(reason)),
                        ),
                        ScheduleOccurrenceOutcome::Buffered => {
                            (pb::ScheduleOccurrenceOutcome::Buffered, None)
                        }
                        ScheduleOccurrenceOutcome::Pending => {
                            (pb::ScheduleOccurrenceOutcome::Pending, None)
                        }
                    };
                    pb::ScheduleOccurrenceResult {
                        occurrence_at: occurrence.occurrence_at.to_rfc3339(),
                        outcome: outcome as i32,
                        skip_reason,
                        execution: occurrence.execution.map(|execution| pb::ExecutionRef {
                            execution_id: execution.execution_id.to_string(),
                            run_id: execution.run_id.to_string(),
                        }),
                        resolved_version: occurrence.resolved_version.unwrap_or_default(),
                    }
                })
                .collect(),
            duplicate: receipt.duplicate,
            expected_revision: receipt.expected_revision,
            principal: receipt.principal,
        }
    }

    fn validate_schedule_backfill_bounds(
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        max_range: ChronoDuration,
        requested_occurrences: u32,
        max_occurrences: u64,
    ) -> Result<(), CoreError> {
        if to <= from {
            return Err(CoreError::InvalidCommand {
                reason: "schedule backfill range is invalid".into(),
            });
        }
        if to.signed_duration_since(from) > max_range
            || requested_occurrences == 0
            || u64::from(requested_occurrences) > max_occurrences
        {
            return Err(CoreError::ScheduleBackfillTooLarge);
        }
        Ok(())
    }

    fn schedule_skip_reason(
        reason: ScheduleOccurrenceSkipReason,
    ) -> pb::ScheduleOccurrenceSkipReason {
        let mut result = pb::ScheduleOccurrenceSkipReason {
            code: pb::ScheduleOccurrenceSkipCode::Unspecified as i32,
            execution: None,
            replaced_occurrence_at: String::new(),
            finished_at: String::new(),
            resolved_version: String::new(),
        };
        match reason {
            ScheduleOccurrenceSkipReason::Overlap { running } => {
                result.code = pb::ScheduleOccurrenceSkipCode::Overlap as i32;
                result.execution = Some(pb::ExecutionRef {
                    execution_id: running.execution_id.to_string(),
                    run_id: running.run_id.to_string(),
                });
            }
            ScheduleOccurrenceSkipReason::Buffered {
                replaced_occurrence_at,
            } => {
                result.code = pb::ScheduleOccurrenceSkipCode::Buffered as i32;
                result.replaced_occurrence_at = replaced_occurrence_at.to_rfc3339();
            }
            ScheduleOccurrenceSkipReason::CatchupWindowExpired => {
                result.code = pb::ScheduleOccurrenceSkipCode::CatchupWindowExpired as i32;
            }
            ScheduleOccurrenceSkipReason::SkippedByAdmission => {
                result.code = pb::ScheduleOccurrenceSkipCode::SkippedByAdmission as i32;
            }
            ScheduleOccurrenceSkipReason::AlreadySucceeded {
                execution,
                finished_at,
            } => {
                result.code = pb::ScheduleOccurrenceSkipCode::AlreadySucceeded as i32;
                result.execution = Some(pb::ExecutionRef {
                    execution_id: execution.execution_id.to_string(),
                    run_id: execution.run_id.to_string(),
                });
                result.finished_at = finished_at.to_rfc3339();
            }
            ScheduleOccurrenceSkipReason::TargetDisabled { resolved_version } => {
                result.code = pb::ScheduleOccurrenceSkipCode::TargetDisabled as i32;
                result.resolved_version = resolved_version;
            }
        }
        result
    }

    async fn ensure_schedule_workflow(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        target: &ScheduleTarget,
    ) -> Result<(), ControlError> {
        match target {
            ScheduleTarget::Version { version } => {
                let control_scope = ControlScope {
                    organization: scope.organization_id.clone(),
                    namespace: scope.project_id.clone(),
                    environment: scope.environment.clone(),
                };
                self.ensure_registration(&control_scope, workflow_id, version, None)
                    .await
                    .map_err(|_| {
                        Self::schedule_error(CoreError::InvalidCommand {
                            reason: "schedule workflow reference is unavailable".into(),
                        })
                    })
            }
            ScheduleTarget::VersionTag { version_tag } => {
                let handle = {
                    let runtime = self.runtime.read().await;
                    runtime.read_handle()
                };
                handle
                    .lookup_workflow_selector(
                        scope,
                        workflow_id,
                        VersionSelector::Tag(version_tag.clone()),
                    )
                    .await
                    .map_err(|_| {
                        Self::schedule_error(CoreError::InvalidCommand {
                            reason: "schedule workflow reference is unavailable".into(),
                        })
                    })?
                    .map(|_| ())
                    .ok_or_else(|| {
                        Self::schedule_error(CoreError::InvalidCommand {
                            reason: "schedule workflow reference is unavailable".into(),
                        })
                    })
            }
        }
    }

    fn schedule_scope(scope: Option<pb::Scope>) -> Result<ProductScope, ControlError> {
        let scope = scope.ok_or_else(|| {
            Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule scope is required".into(),
            })
        })?;
        let control_scope = ControlScope {
            organization: scope.organization,
            namespace: scope.project,
            environment: scope.environment,
        };
        control_scope.validate().map_err(Self::schedule_error)?;
        ProductScope::new(
            control_scope.organization,
            control_scope.namespace,
            control_scope.environment,
        )
        .map_err(Self::schedule_error)
    }

    fn required_schedule_revision(revision: Option<u64>) -> Result<u64, ControlError> {
        revision.filter(|revision| *revision > 0).ok_or_else(|| {
            Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule revision is required".into(),
            })
        })
    }

    fn parse_schedule_spec(bytes: &[u8]) -> Result<ScheduleSpec, ControlError> {
        if bytes.is_empty() || bytes.len() > MAX_SCHEDULE_SPEC_BYTES {
            return Err(Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule specification is invalid".into(),
            }));
        }
        let value: Value = serde_json::from_slice(bytes).map_err(|_| {
            Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule specification is invalid".into(),
            })
        })?;
        Self::parse_schedule_spec_value(value)
    }

    fn parse_schedule_spec_value(value: Value) -> Result<ScheduleSpec, ControlError> {
        let unsupported_overlap = value
            .get("overlap")
            .and_then(Value::as_str)
            .is_some_and(|value| matches!(value, "buffer_all" | "terminate_other"));
        if unsupported_overlap || value.get("jitter").is_some() || value.get("exclusions").is_some()
        {
            return Err(Self::schedule_error(CoreError::SchedulePolicyUnsupported));
        }
        let spec: ScheduleSpec = serde_json::from_value(value).map_err(|_| {
            Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule specification is invalid".into(),
            })
        })?;
        spec.validate().map_err(|_| {
            Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule specification is invalid".into(),
            })
        })?;
        Ok(spec)
    }

    fn validate_schedule_definition(
        schedule_id: &str,
        workflow_id: &str,
        target: &ScheduleTarget,
        spec: &ScheduleSpec,
    ) -> Result<(), ControlError> {
        if target.selector_value().trim().is_empty()
            || target.selector_value().len() > 128
            || target.selector_value().trim() != target.selector_value()
        {
            return Err(Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule definition is invalid".into(),
            }));
        }
        ScheduleDefinition::from_spec(
            schedule_id,
            workflow_id,
            target.selector_value(),
            spec.clone(),
        )
        .map(|_| ())
        .map_err(|_| {
            Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule definition is invalid".into(),
            })
        })
    }

    fn next_schedule_occurrence(
        spec: &ScheduleSpec,
        now: chrono::DateTime<Utc>,
    ) -> Result<chrono::DateTime<Utc>, ControlError> {
        spec.next_occurrence_after(now)
            .map_err(|_| {
                Self::schedule_error(CoreError::InvalidCommand {
                    reason: "schedule has no calculable next occurrence".into(),
                })
            })?
            .ok_or_else(|| {
                Self::schedule_error(CoreError::InvalidCommand {
                    reason: "schedule has no calculable next occurrence".into(),
                })
            })
    }

    fn schedule_write_fields(
        spec: &ScheduleSpec,
        now: chrono::DateTime<Utc>,
    ) -> Result<(Value, chrono::DateTime<Utc>), ControlError> {
        let next_run_at = Self::next_schedule_occurrence(spec, now)?;
        let spec = serde_json::to_value(spec).map_err(|_| {
            Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule definition is invalid".into(),
            })
        })?;
        Ok((spec, next_run_at))
    }

    fn schedule_fingerprint(
        scope: &ProductScope,
        schedule_id: &str,
        command_id: &str,
        expected_revision: u64,
        mutation: &ScheduleMutation,
    ) -> Result<String, ControlError> {
        let command = match mutation {
            ScheduleMutation::Create {
                workflow_id,
                target,
                spec,
                ..
            } => serde_json::json!({
                "operation": "create",
                "workflowId": workflow_id,
                "target": target,
                "spec": spec
            }),
            ScheduleMutation::Update {
                workflow_id,
                target,
                spec,
                ..
            } => serde_json::json!({
                "operation": "update",
                "workflowId": workflow_id,
                "target": target,
                "spec": spec
            }),
            ScheduleMutation::Pause => serde_json::json!({ "operation": "pause" }),
            ScheduleMutation::Resume { catch_up, .. } => serde_json::json!({
                "operation": "resume",
                "catchUp": catch_up,
            }),
            ScheduleMutation::Delete => serde_json::json!({ "operation": "delete" }),
        };
        let body =
            serde_json::to_vec(&(scope, schedule_id, command_id, expected_revision, command))
                .map_err(|_| {
                    Self::schedule_error(CoreError::InvalidCommand {
                        reason: "schedule command is invalid".into(),
                    })
                })?;
        let digest = Sha256::digest(body);
        Ok(format!("sha256:{}", hex::encode(digest)))
    }

    fn schedule_receipt(receipt: ScheduleWriteReceipt) -> pb::ScheduleWriteReceipt {
        pb::ScheduleWriteReceipt {
            schedule_id: receipt.schedule_id,
            revision: receipt.revision,
            status: Self::schedule_status(receipt.status) as i32,
            duplicate: receipt.duplicate,
            expected_revision: receipt.expected_revision,
            principal: receipt.principal,
        }
    }

    fn schedule_record(record: ScheduleRecord) -> Result<pb::ScheduleRecord, ControlError> {
        let spec_json = serde_json::to_vec(&record.spec).map_err(|_| {
            Self::schedule_error(CoreError::Store {
                reason: "schedule record is invalid".into(),
            })
        })?;
        Ok(pb::ScheduleRecord {
            scope: Some(pb::Scope {
                organization: record.scope.organization_id,
                project: record.scope.project_id,
                environment: record.scope.environment,
            }),
            schedule_id: record.schedule_id,
            workflow_id: record.workflow_id,
            target: Some(Self::schedule_target_message(record.target)),
            spec_json,
            revision: record.revision,
            status: Self::schedule_status(record.status) as i32,
            next_run_at: record
                .next_run_at
                .map(|value| value.to_rfc3339())
                .unwrap_or_default(),
            last_occurrence_at: record
                .last_occurrence_at
                .map(|value| value.to_rfc3339())
                .unwrap_or_default(),
            created_at: record.created_at.to_rfc3339(),
            updated_at: record.updated_at.to_rfc3339(),
        })
    }

    fn schedule_target(target: Option<pb::ScheduleTarget>) -> Result<ScheduleTarget, ControlError> {
        match target.and_then(|target| target.selector) {
            Some(pb::schedule_target::Selector::Version(version)) => {
                Ok(ScheduleTarget::Version { version })
            }
            Some(pb::schedule_target::Selector::VersionTag(version_tag)) => {
                Ok(ScheduleTarget::VersionTag { version_tag })
            }
            None => Err(Self::schedule_error(CoreError::InvalidCommand {
                reason: "schedule target is required".into(),
            })),
        }
    }

    fn schedule_target_message(target: ScheduleTarget) -> pb::ScheduleTarget {
        let selector = match target {
            ScheduleTarget::Version { version } => pb::schedule_target::Selector::Version(version),
            ScheduleTarget::VersionTag { version_tag } => {
                pb::schedule_target::Selector::VersionTag(version_tag)
            }
        };
        pb::ScheduleTarget {
            selector: Some(selector),
        }
    }

    fn schedule_status(status: ScheduleStatus) -> pb::ScheduleStatus {
        match status {
            ScheduleStatus::Active => pb::ScheduleStatus::Active,
            ScheduleStatus::Paused => pb::ScheduleStatus::Paused,
            ScheduleStatus::Deleted => pb::ScheduleStatus::Deleted,
        }
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    pub(super) fn schedule_error(error: CoreError) -> ControlError {
        ControlError::from_core(&error, ErrorPhase::Dispatch)
    }
}

#[cfg(test)]
mod tests {
    use super::{EmbeddedControlHost, ScheduleAuditTransition};
    use crate::contracts::ports::{
        AcceptedTokens, AdminAuditEvent, AdminAuditKind, AdminAuditPolicy, AdminAuditPort,
        AuthorizationDecision, AuthorizationDenyReason, AuthorizationPermission, AuthorizationPort,
        AuthorizationRequest, DurableScheduleDispatchPort, IdentityError, RequestIdentityVerifier,
        ScheduleDispatchLease, ScheduleOccurrenceCommandKind, ScheduleOccurrenceCommandReceipt,
        ScheduleOccurrenceCommandRequest, ScheduleOccurrenceDisposition, SchedulePage,
        SchedulePageRequest, ScheduleRecord, ScheduleStatus, ScheduleStorePort, ScheduleTarget,
        ScheduleWriteReceipt, ScheduleWriteRequest, SuccessfulScheduleExecution, VerifiedIdentity,
    };
    use crate::domain::context::{ExecutionRef, Principal, PrincipalKind, ProductScope};
    use crate::domain::error::{CoreError, ErrorCode, FlektorError};
    use crate::domain::runtime::AdminState;
    use crate::engine_core::internal::{FlektorRuntime, HostBuilder};
    use crate::protocol_impl::control::{
        CONTROL_PROTOCOL, ControlError, ControlErrorCode, ControlRequestContext,
    };
    use crate::protocol_impl::flektor_control_v1 as pb;
    use async_trait::async_trait;
    use chrono::{Duration as ChronoDuration, TimeZone, Utc};
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use std::time::Duration as TimeDuration;

    struct ReceiptScheduleStore {
        scope: ProductScope,
        write_receipt: ScheduleWriteReceipt,
        occurrence_receipt: ScheduleOccurrenceCommandReceipt,
        schedule: Option<ScheduleRecord>,
        occurrence_requests: Mutex<Vec<ScheduleOccurrenceCommandRequest>>,
    }

    struct EmptyScheduleDispatch;

    #[async_trait]
    impl DurableScheduleDispatchPort for EmptyScheduleDispatch {
        async fn claim_schedule_occurrence(
            &self,
            _scope: &ProductScope,
            _schedule_id: &str,
            _occurrence_at: chrono::DateTime<chrono::Utc>,
            _now: chrono::DateTime<chrono::Utc>,
            _holder: &str,
            _lease_for: TimeDuration,
        ) -> Result<Option<ScheduleDispatchLease>, CoreError> {
            Ok(None)
        }

        async fn claim_due_schedule_occurrences(
            &self,
            _now: chrono::DateTime<chrono::Utc>,
            _holder: &str,
            _lease_for: TimeDuration,
            _limit: usize,
        ) -> Result<Vec<ScheduleDispatchLease>, CoreError> {
            Ok(Vec::new())
        }

        async fn running_schedule_executions(
            &self,
            _scope: &ProductScope,
            _schedule_id: &str,
        ) -> Result<Vec<ExecutionRef>, CoreError> {
            Ok(Vec::new())
        }

        async fn latest_succeeded_schedule_execution(
            &self,
            _scope: &ProductScope,
            _schedule_id: &str,
        ) -> Result<Option<SuccessfulScheduleExecution>, CoreError> {
            Ok(None)
        }

        async fn settle_schedule_occurrence(
            &self,
            _lease: &ScheduleDispatchLease,
            _now: chrono::DateTime<chrono::Utc>,
            _next_run_at: Option<chrono::DateTime<chrono::Utc>>,
            _disposition: ScheduleOccurrenceDisposition,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn record_schedule_occurrence_resolution(
            &self,
            _lease: &ScheduleDispatchLease,
            resolved_version: &str,
            _now: chrono::DateTime<chrono::Utc>,
        ) -> Result<String, CoreError> {
            Ok(resolved_version.into())
        }

        async fn defer_schedule_occurrence_for_admission(
            &self,
            _lease: &ScheduleDispatchLease,
            _now: chrono::DateTime<chrono::Utc>,
        ) -> Result<bool, CoreError> {
            Ok(false)
        }

        async fn release_schedule_occurrence(
            &self,
            _lease: &ScheduleDispatchLease,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    #[async_trait]
    impl ScheduleStorePort for ReceiptScheduleStore {
        fn dispatch_port(&self) -> Option<Arc<dyn DurableScheduleDispatchPort>> {
            Some(Arc::new(EmptyScheduleDispatch))
        }

        async fn apply_schedule_write(
            &self,
            _request: ScheduleWriteRequest,
            _now: chrono::DateTime<chrono::Utc>,
        ) -> Result<ScheduleWriteReceipt, CoreError> {
            Err(CoreError::SchedulesUnavailable)
        }

        async fn apply_schedule_occurrence_command(
            &self,
            request: ScheduleOccurrenceCommandRequest,
            _now: chrono::DateTime<chrono::Utc>,
            _max_concurrent_backfills_per_scope: u32,
        ) -> Result<ScheduleOccurrenceCommandReceipt, CoreError> {
            self.occurrence_requests
                .lock()
                .expect("occurrence request lock")
                .push(request.clone());
            Ok(ScheduleOccurrenceCommandReceipt {
                schedule_id: request.schedule_id,
                command_id: request.command_id,
                occurrences: Vec::new(),
                duplicate: false,
                expected_revision: request.expected_revision,
                principal: Some(request.principal),
            })
        }

        async fn schedule_occurrence_command_receipt(
            &self,
            scope: &ProductScope,
            command_id: &str,
        ) -> Result<Option<ScheduleOccurrenceCommandReceipt>, CoreError> {
            Ok(
                (scope == &self.scope && command_id == self.occurrence_receipt.command_id)
                    .then(|| self.occurrence_receipt.clone()),
            )
        }

        async fn schedule_write_command_receipt(
            &self,
            scope: &ProductScope,
            command_id: &str,
        ) -> Result<Option<ScheduleWriteReceipt>, CoreError> {
            Ok((scope == &self.scope && command_id == "write-command")
                .then(|| self.write_receipt.clone()))
        }

        async fn get_schedule(
            &self,
            scope: &ProductScope,
            schedule_id: &str,
        ) -> Result<Option<ScheduleRecord>, CoreError> {
            Ok((scope == &self.scope
                && self
                    .schedule
                    .as_ref()
                    .is_some_and(|schedule| schedule.schedule_id == schedule_id))
            .then(|| self.schedule.clone())
            .flatten())
        }

        async fn list_schedules(
            &self,
            _request: SchedulePageRequest,
        ) -> Result<SchedulePage, CoreError> {
            Ok(SchedulePage {
                schedules: Vec::new(),
                next_cursor: None,
            })
        }
    }

    #[test]
    fn schedule_occurrence_commands_require_a_positive_expected_revision() {
        // Arrange
        let missing = EmbeddedControlHost::required_schedule_revision(None)
            .expect_err("missing revision must be rejected");
        let zero = EmbeddedControlHost::required_schedule_revision(Some(0))
            .expect_err("zero revision must be rejected");

        // Act
        let valid = EmbeddedControlHost::required_schedule_revision(Some(1));

        // Assert
        assert_eq!(missing.envelope.code, ErrorCode::InvalidInput);
        assert_eq!(zero.envelope.code, ErrorCode::InvalidInput);
        assert_eq!(valid.expect("positive revision"), 1);
    }

    #[test]
    fn schedule_write_fields_encode_spec_and_calculate_next_occurrence() {
        let spec = EmbeddedControlHost::parse_schedule_spec(
            br#"{"expression":{"kind":"interval","everyMs":60000},"timezone":"UTC"}"#,
        )
        .expect("valid schedule spec");
        let now = Utc
            .with_ymd_and_hms(2026, 10, 20, 8, 0, 0)
            .single()
            .expect("valid schedule time");
        let expected_spec = serde_json::to_value(&spec).expect("serializable spec");
        let expected_next = now + ChronoDuration::minutes(1);

        let fields =
            EmbeddedControlHost::schedule_write_fields(&spec, now).expect("schedule write fields");

        assert_eq!(fields.0, expected_spec);
        assert_eq!(fields.1, expected_next);
    }

    #[tokio::test]
    async fn schedule_receipt_lookup_returns_the_exact_scoped_write_or_occurrence_receipt() {
        // Arrange
        let scope =
            ProductScope::new("test-org", "tenant-a", "production").expect("schedule scope");
        let authorization = Arc::new(TenantAuthorization {
            allowed_scope: scope.clone(),
            requests: Mutex::new(Vec::new()),
        });
        let authorization_port: Arc<dyn AuthorizationPort> = authorization.clone();
        let runtime_host = HostBuilder::in_memory()
            .authorization(authorization_port)
            .build()
            .expect("build authorized Host");
        let runtime = FlektorRuntime::from_host(runtime_host).expect("build Runtime");
        let write_receipt = ScheduleWriteReceipt {
            schedule_id: "nightly".into(),
            revision: 3,
            status: ScheduleStatus::Active,
            duplicate: true,
            expected_revision: Some(2),
            principal: Some("schedule-operator".into()),
        };
        let occurrence_receipt = ScheduleOccurrenceCommandReceipt {
            schedule_id: "nightly".into(),
            command_id: "occurrence-command".into(),
            occurrences: Vec::new(),
            duplicate: true,
            expected_revision: Some(3),
            principal: Some("schedule-operator".into()),
        };
        let mut host =
            EmbeddedControlHost::from_runtime("x".repeat(64), runtime).expect("control Host");
        let host_ref = Arc::get_mut(&mut host).expect("Host remains uniquely owned");
        host_ref.schedule_identity_verifier = Some(Arc::new(ScheduleIdentityVerifier {
            accepted_tokens: Arc::new(AcceptedTokens::new("schedule-token").expect("token")),
        }));
        let schedule_store = Arc::new(ReceiptScheduleStore {
            scope,
            write_receipt,
            occurrence_receipt,
            schedule: None,
            occurrence_requests: Mutex::new(Vec::new()),
        });
        host_ref.schedule_dispatcher = schedule_store.dispatch_port();
        host_ref.schedule_store = Some(schedule_store);
        let context = ControlRequestContext {
            authorization: Some("Bearer schedule-token".into()),
        };
        let request = |command_id: &str, receipt_kind: pb::ScheduleReceiptKind| {
            pb::GetScheduleReceiptRequest {
                scope: Some(pb::Scope {
                    organization: "test-org".into(),
                    project: "tenant-a".into(),
                    environment: "production".into(),
                }),
                schedule_id: "nightly".into(),
                command_id: command_id.into(),
                receipt_kind: receipt_kind as i32,
            }
        };

        // Act
        let write = host
            .handle_get_schedule_receipt(
                context.clone(),
                request("write-command", pb::ScheduleReceiptKind::Write),
            )
            .await
            .expect("recover write receipt");
        let occurrences = host
            .handle_get_schedule_receipt(
                context.clone(),
                request("occurrence-command", pb::ScheduleReceiptKind::Occurrences),
            )
            .await
            .expect("recover occurrence receipt");
        let empty_command = host
            .handle_get_schedule_receipt(
                context.clone(),
                request(" ", pb::ScheduleReceiptKind::Write),
            )
            .await
            .expect_err("blank command id must be rejected");
        let mut foreign_schedule_request = request("write-command", pb::ScheduleReceiptKind::Write);
        foreign_schedule_request.schedule_id = "other-schedule".into();
        let foreign_schedule = host
            .handle_get_schedule_receipt(context.clone(), foreign_schedule_request)
            .await
            .expect_err("a receipt for another schedule must not be disclosed");
        let mut invalid_kind_request = request("write-command", pb::ScheduleReceiptKind::Write);
        invalid_kind_request.receipt_kind = i32::MAX;
        let invalid_kind = host
            .handle_get_schedule_receipt(context, invalid_kind_request)
            .await
            .expect_err("unknown receipt kind must be rejected");

        // Assert
        assert!(matches!(
            write.receipt,
            Some(pb::get_schedule_receipt_response::Receipt::WriteReceipt(receipt))
                if receipt.schedule_id == "nightly"
                    && receipt.expected_revision == Some(2)
                    && receipt.principal.as_deref() == Some("schedule-operator")
        ));
        assert!(matches!(
            occurrences.receipt,
            Some(pb::get_schedule_receipt_response::Receipt::OccurrencesReceipt(receipt))
                if receipt.schedule_id == "nightly"
                    && receipt.command_id == "occurrence-command"
                    && receipt.expected_revision == Some(3)
                    && receipt.principal.as_deref() == Some("schedule-operator")
        ));
        assert_eq!(empty_command.envelope.code, ErrorCode::InvalidInput);
        assert_eq!(foreign_schedule.envelope.code, ErrorCode::ScheduleNotFound);
        assert_eq!(invalid_kind.envelope.code, ErrorCode::InvalidInput);
    }

    #[tokio::test]
    async fn trigger_and_backfill_receipts_preserve_revision_and_verified_principal() {
        // Arrange
        let scope = ProductScope::new("test-org", "tenant-a", "production").expect("scope");
        let authorization = Arc::new(TenantAuthorization {
            allowed_scope: scope.clone(),
            requests: Mutex::new(Vec::new()),
        });
        let authorization_port: Arc<dyn AuthorizationPort> = authorization;
        let runtime_host = HostBuilder::in_memory()
            .authorization(authorization_port)
            .build()
            .expect("build authorized Host");
        let runtime = FlektorRuntime::from_host(runtime_host).expect("build Runtime");
        let now = Utc::now();
        let schedule_store = Arc::new(ReceiptScheduleStore {
            scope: scope.clone(),
            write_receipt: ScheduleWriteReceipt {
                schedule_id: "nightly".into(),
                revision: 4,
                status: ScheduleStatus::Active,
                duplicate: false,
                expected_revision: Some(3),
                principal: Some("schedule-operator".into()),
            },
            occurrence_receipt: ScheduleOccurrenceCommandReceipt {
                schedule_id: "nightly".into(),
                command_id: String::new(),
                occurrences: Vec::new(),
                duplicate: false,
                expected_revision: None,
                principal: None,
            },
            schedule: Some(ScheduleRecord {
                scope: scope.clone(),
                schedule_id: "nightly".into(),
                workflow_id: "orders".into(),
                target: ScheduleTarget::Version {
                    version: "1.0.0".into(),
                },
                spec: json!({
                    "expression": {"kind": "interval", "everyMs": 60_000},
                    "timezone": "UTC",
                    "maxBackfill": 10
                }),
                revision: 7,
                status: ScheduleStatus::Active,
                next_run_at: Some(now),
                last_occurrence_at: None,
                created_at: now,
                updated_at: now,
            }),
            occurrence_requests: Mutex::new(Vec::new()),
        });
        let mut host =
            EmbeddedControlHost::from_runtime("x".repeat(64), runtime).expect("control Host");
        let host_ref = Arc::get_mut(&mut host).expect("Host remains uniquely owned");
        host_ref.schedule_identity_verifier = Some(Arc::new(ScheduleIdentityVerifier {
            accepted_tokens: Arc::new(AcceptedTokens::new("schedule-token").expect("token")),
        }));
        host_ref.schedule_dispatcher = schedule_store.dispatch_port();
        host_ref.schedule_store = Some(schedule_store.clone());
        host_ref.schedule_audit = Some(Arc::new(SuccessfulScheduleAudit));
        let context = ControlRequestContext {
            authorization: Some("Bearer schedule-token".into()),
        };
        let schedule_scope = Some(pb::Scope {
            organization: "test-org".into(),
            project: "tenant-a".into(),
            environment: "production".into(),
        });

        // Act
        let trigger = host
            .handle_trigger_schedule(
                context.clone(),
                pb::TriggerScheduleRequest {
                    scope: schedule_scope.clone(),
                    schedule_id: "nightly".into(),
                    trigger_id: "manual-trigger".into(),
                    command_id: "trigger-command".into(),
                    expected_revision: Some(7),
                },
            )
            .await
            .expect("trigger schedule");
        let backfill = host
            .handle_backfill_schedule(
                context,
                pb::BackfillScheduleRequest {
                    scope: schedule_scope,
                    schedule_id: "nightly".into(),
                    from: "2026-10-19T00:00:00Z".into(),
                    to: "2026-10-19T00:02:00Z".into(),
                    max_occurrences: 3,
                    command_id: "backfill-command".into(),
                    expected_revision: 7,
                },
            )
            .await
            .expect("backfill schedule");

        // Assert
        assert_eq!(trigger.expected_revision, Some(7));
        assert_eq!(trigger.principal.as_deref(), Some("schedule-operator"));
        assert_eq!(backfill.expected_revision, Some(7));
        assert_eq!(backfill.principal.as_deref(), Some("schedule-operator"));
        let requests = schedule_store
            .occurrence_requests
            .lock()
            .expect("occurrence request lock");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].expected_revision, Some(7));
        assert_eq!(requests[0].principal, "schedule-operator");
        assert_eq!(
            requests[0].kind,
            ScheduleOccurrenceCommandKind::Trigger {
                trigger_id: "manual-trigger".into()
            }
        );
        assert_eq!(requests[1].expected_revision, Some(7));
        assert_eq!(requests[1].principal, "schedule-operator");
        assert_eq!(requests[1].kind, ScheduleOccurrenceCommandKind::Backfill);
        assert!(!requests[1].occurrence_times.is_empty());
    }

    struct SuccessfulScheduleAudit;

    #[async_trait]
    impl AdminAuditPort for SuccessfulScheduleAudit {
        async fn record(
            &self,
            _event: AdminAuditEvent,
            _policy: AdminAuditPolicy,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    struct TenantAuthorization {
        allowed_scope: ProductScope,
        requests: Mutex<Vec<AuthorizationRequest>>,
    }

    #[async_trait]
    impl AuthorizationPort for TenantAuthorization {
        async fn authorize(
            &self,
            request: AuthorizationRequest,
        ) -> Result<AuthorizationDecision, FlektorError> {
            self.requests
                .lock()
                .expect("authorization request lock")
                .push(request.clone());
            if request.scope == self.allowed_scope {
                Ok(AuthorizationDecision::Allow {
                    decision_id: "schedule-allow".into(),
                    policy_revision: "1".into(),
                    granting_permission: request.permission,
                })
            } else {
                Ok(AuthorizationDecision::Deny {
                    decision_id: "schedule-deny".into(),
                    reason: AuthorizationDenyReason::PermissionDenied,
                })
            }
        }
    }

    struct ScheduleIdentityVerifier {
        accepted_tokens: Arc<AcceptedTokens>,
    }

    #[test]
    fn backfill_over_the_range_or_count_limit_is_rejected_not_truncated() {
        // Arrange
        let from = Utc
            .with_ymd_and_hms(2026, 10, 20, 12, 0, 0)
            .single()
            .expect("fixture time");
        let max_range = ChronoDuration::days(31);

        // Act
        let over_range = EmbeddedControlHost::validate_schedule_backfill_bounds(
            from,
            from + ChronoDuration::days(32),
            max_range,
            1,
            10,
        );
        let over_count = EmbeddedControlHost::validate_schedule_backfill_bounds(
            from,
            from + ChronoDuration::minutes(1),
            max_range,
            11,
            10,
        );
        let at_limits = EmbeddedControlHost::validate_schedule_backfill_bounds(
            from,
            from + max_range,
            max_range,
            10,
            10,
        );

        // Assert
        assert!(matches!(
            over_range,
            Err(CoreError::ScheduleBackfillTooLarge)
        ));
        assert!(matches!(
            over_count,
            Err(CoreError::ScheduleBackfillTooLarge)
        ));
        assert!(at_limits.is_ok());
    }

    #[async_trait]
    impl RequestIdentityVerifier for ScheduleIdentityVerifier {
        async fn verify(
            &self,
            token: &str,
            expected_audience: &str,
            now: chrono::DateTime<chrono::Utc>,
        ) -> Result<VerifiedIdentity, IdentityError> {
            if expected_audience != CONTROL_PROTOCOL || !self.accepted_tokens.accepts(token, now) {
                return Err(IdentityError::BadSignature);
            }
            Ok(VerifiedIdentity {
                principal: Principal {
                    subject: "schedule-operator".into(),
                    kind: PrincipalKind::User,
                    on_behalf_of: None,
                },
                issuer: "schedule-test-issuer".into(),
                key_id: "schedule-test-key".into(),
                expires_at: now + chrono::Duration::minutes(5),
            })
        }

        fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
            Some(Arc::clone(&self.accepted_tokens))
        }
    }

    #[tokio::test]
    async fn stateless_control_host_rejects_schedule_operations_before_accepting_them() {
        // Arrange
        let token = "x".repeat(64);
        let host = EmbeddedControlHost::new(token.clone()).expect("in-memory Host");
        host.grant_test_organization(&token, "test-org");
        let context = ControlRequestContext {
            authorization: Some(format!("Bearer {token}")),
        };
        let request = pb::CreateScheduleRequest {
            scope: Some(pb::Scope {
                organization: "test-org".into(),
                project: "tenant-a".into(),
                environment: "prod".into(),
            }),
            schedule_id: "nightly".into(),
            command_id: "create-nightly".into(),
            workflow_id: "orders".into(),
            target: Some(pb::ScheduleTarget {
                selector: Some(pb::schedule_target::Selector::Version("1.0.0".into())),
            }),
            spec_json: br#"{"expression":{"kind":"interval","everyMs":60000},"timezone":"UTC"}"#
                .to_vec(),
        };

        // Act
        let error = host
            .handle_create_schedule(context, request)
            .await
            .expect_err("stateless Host must reject a durable schedule before accepting it");

        // Assert
        assert_eq!(error.envelope.code, ErrorCode::SchedulesUnavailable);
    }

    #[tokio::test]
    async fn triggers_and_backfills_are_rejected_without_a_durable_scheduler() {
        // Arrange
        let host = EmbeddedControlHost::new("x".repeat(64)).expect("in-memory Host");
        let scope = Some(pb::Scope {
            organization: "test-org".into(),
            project: "tenant-a".into(),
            environment: "prod".into(),
        });

        // Act
        let trigger = host
            .handle_trigger_schedule(
                ControlRequestContext::default(),
                pb::TriggerScheduleRequest {
                    scope: scope.clone(),
                    schedule_id: "nightly".into(),
                    trigger_id: "manual-1".into(),
                    command_id: "trigger-1".into(),
                    expected_revision: Some(1),
                },
            )
            .await
            .expect_err("stateless Host must reject manual triggers before accepting them");
        let backfill = host
            .handle_backfill_schedule(
                ControlRequestContext::default(),
                pb::BackfillScheduleRequest {
                    scope,
                    schedule_id: "nightly".into(),
                    from: "2026-10-19T00:00:00Z".into(),
                    to: "2026-10-20T00:00:00Z".into(),
                    max_occurrences: 1,
                    command_id: "backfill-1".into(),
                    expected_revision: 1,
                },
            )
            .await
            .expect_err("stateless Host must reject backfills before accepting them");

        // Assert
        assert_eq!(trigger.envelope.code, ErrorCode::SchedulesUnavailable);
        assert_eq!(backfill.envelope.code, ErrorCode::SchedulesUnavailable);
    }

    #[tokio::test]
    async fn schedule_creation_rejects_an_unregistered_workflow_before_storage() {
        // Arrange
        let host = EmbeddedControlHost::new("x".repeat(64)).expect("in-memory Host");
        let scope = ProductScope::new("test-org", "tenant-a", "prod").expect("scope");

        // Act
        let result = host
            .ensure_schedule_workflow(
                &scope,
                "missing-workflow",
                &ScheduleTarget::Version {
                    version: "1.0.0".into(),
                },
            )
            .await;

        // Assert
        assert!(matches!(
            result,
            Err(ControlError { envelope, .. }) if envelope.code == ErrorCode::InvalidInput
        ));
    }

    #[tokio::test]
    async fn schedule_control_authorization_is_scoped_to_the_requested_tenant() {
        // Arrange
        let allowed_scope =
            ProductScope::new("test-org", "tenant-a", "production").expect("allowed scope");
        let authorization = Arc::new(TenantAuthorization {
            allowed_scope,
            requests: Mutex::new(Vec::new()),
        });
        let authorization_port: Arc<dyn AuthorizationPort> = authorization.clone();
        let runtime_host = HostBuilder::in_memory()
            .authorization(authorization_port)
            .build()
            .expect("build authorized Host");
        let runtime = FlektorRuntime::from_host(runtime_host).expect("build runtime");
        let mut host =
            EmbeddedControlHost::from_runtime("x".repeat(64), runtime).expect("control Host");
        let verifier = Arc::new(ScheduleIdentityVerifier {
            accepted_tokens: Arc::new(AcceptedTokens::new("schedule-token").expect("token")),
        });
        Arc::get_mut(&mut host)
            .expect("Host remains uniquely owned")
            .schedule_identity_verifier = Some(verifier);
        let request = pb::CreateScheduleRequest {
            scope: Some(pb::Scope {
                organization: "test-org".into(),
                project: "tenant-b".into(),
                environment: "production".into(),
            }),
            schedule_id: "nightly".into(),
            command_id: "create-nightly".into(),
            workflow_id: "orders".into(),
            target: Some(pb::ScheduleTarget {
                selector: Some(pb::schedule_target::Selector::Version("1.0.0".into())),
            }),
            spec_json: br#"{"expression":{"kind":"interval","everyMs":60000},"timezone":"UTC"}"#
                .to_vec(),
        };
        let context = ControlRequestContext {
            authorization: Some("Bearer schedule-token".into()),
        };

        // Act
        let result = host.handle_create_schedule(context, request).await;
        let authorization_request = authorization
            .requests
            .lock()
            .expect("authorization request lock")
            .first()
            .cloned()
            .expect("scope authorization request");

        // Assert
        assert!(matches!(
            result,
            Err(ControlError {
                code: ControlErrorCode::PermissionDenied,
                ..
            })
        ));
        assert_eq!(
            authorization_request.permission,
            AuthorizationPermission::ScheduleControl
        );
        assert_eq!(
            authorization_request.scope,
            ProductScope::new("test-org", "tenant-b", "production").expect("requested scope")
        );
        assert_eq!(authorization_request.resource.kind, "control_operation");
        assert_eq!(authorization_request.resource.id, "schedule");
        assert!(AuthorizationPermission::ADMIN.contains(&AuthorizationPermission::ScheduleControl));
        assert!(!AuthorizationPermission::ALL.contains(&AuthorizationPermission::ScheduleControl));
    }

    #[tokio::test]
    async fn backfill_requires_its_own_permission_and_scope() {
        // Arrange
        let allowed_scope =
            ProductScope::new("test-org", "tenant-a", "production").expect("allowed scope");
        let denied_scope =
            ProductScope::new("test-org", "tenant-b", "production").expect("denied scope");
        let authorization = Arc::new(TenantAuthorization {
            allowed_scope: allowed_scope.clone(),
            requests: Mutex::new(Vec::new()),
        });
        let authorization_port: Arc<dyn AuthorizationPort> = authorization.clone();
        let runtime_host = HostBuilder::in_memory()
            .authorization(authorization_port)
            .build()
            .expect("build authorized Host");
        let runtime = FlektorRuntime::from_host(runtime_host).expect("build runtime");
        let mut host =
            EmbeddedControlHost::from_runtime("x".repeat(64), runtime).expect("control Host");
        let verifier = Arc::new(ScheduleIdentityVerifier {
            accepted_tokens: Arc::new(AcceptedTokens::new("schedule-token").expect("token")),
        });
        Arc::get_mut(&mut host)
            .expect("Host remains uniquely owned")
            .schedule_identity_verifier = Some(verifier);
        let context = ControlRequestContext {
            authorization: Some("Bearer schedule-token".into()),
        };

        // Act
        let identity = host
            .authorize_schedule(&context, &allowed_scope, "nightly")
            .await
            .expect("schedule control permission is granted");
        let allowed_backfill = host
            .authorize_schedule_permission(
                &identity,
                &allowed_scope,
                "nightly",
                AuthorizationPermission::ScheduleBackfill,
            )
            .await;
        let denied_backfill = host
            .authorize_schedule_permission(
                &identity,
                &denied_scope,
                "nightly",
                AuthorizationPermission::ScheduleBackfill,
            )
            .await;
        let requests = authorization
            .requests
            .lock()
            .expect("authorization request lock")
            .clone();

        // Assert
        assert!(allowed_backfill.is_ok());
        assert!(matches!(
            denied_backfill,
            Err(ControlError {
                code: ControlErrorCode::PermissionDenied,
                ..
            })
        ));
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests[0].permission,
            AuthorizationPermission::ScheduleControl
        );
        assert_eq!(
            requests[1].permission,
            AuthorizationPermission::ScheduleBackfill
        );
        assert_eq!(
            requests[2].permission,
            AuthorizationPermission::ScheduleBackfill
        );
        assert_eq!(requests[2].scope, denied_scope);
    }

    #[tokio::test]
    async fn schedule_audit_fails_closed_only_for_required_mutations() {
        // Arrange
        let host = EmbeddedControlHost::new("x".repeat(64)).expect("in-memory Host");
        let scope = ProductScope::new("test-org", "tenant-a", "production").expect("scope");
        let identity = VerifiedIdentity {
            principal: Principal {
                subject: "schedule-operator".into(),
                kind: PrincipalKind::User,
                on_behalf_of: None,
            },
            issuer: "schedule-test-issuer".into(),
            key_id: "schedule-test-key".into(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
        };

        // Act
        let required = host
            .record_schedule_audit(
                &identity,
                &scope,
                "create-nightly",
                0,
                ScheduleAuditTransition {
                    permission: AuthorizationPermission::ScheduleControl,
                    kind: AdminAuditKind::Requested,
                    state: AdminState::Requested,
                    applied_revision: None,
                },
                AdminAuditPolicy::Required,
            )
            .await;
        let best_effort = host
            .record_schedule_audit(
                &identity,
                &scope,
                "pause-nightly",
                1,
                ScheduleAuditTransition {
                    permission: AuthorizationPermission::ScheduleControl,
                    kind: AdminAuditKind::Requested,
                    state: AdminState::Requested,
                    applied_revision: None,
                },
                AdminAuditPolicy::BestEffort,
            )
            .await;

        // Assert
        assert!(matches!(
            required,
            Err(ControlError { envelope, .. }) if envelope.code == ErrorCode::AdminAuditUnavailable
        ));
        assert!(best_effort.is_ok());
    }

    #[test]
    fn unsupported_schedule_extensions_return_the_stable_policy_error() {
        // Arrange
        let spec = serde_json::to_vec(&json!({
            "expression": {"kind": "interval", "everyMs": 1000},
            "timezone": "UTC",
            "jitter": {"maxMs": 10}
        }))
        .expect("schedule spec fixture");

        // Act
        let error = EmbeddedControlHost::parse_schedule_spec(&spec)
            .expect_err("jitter is not supported in schedule v1");

        // Assert
        assert_eq!(error.envelope.code, ErrorCode::SchedulePolicyUnsupported);
    }

    #[test]
    fn schedule_specs_with_unknown_properties_are_rejected_without_echoing_input() {
        // Arrange
        let spec = serde_json::to_vec(&json!({
            "expression": {"kind": "interval", "everyMs": 1000},
            "timezone": "UTC",
            "operatorPayload": "private-value"
        }))
        .expect("schedule spec fixture");

        // Act
        let error = EmbeddedControlHost::parse_schedule_spec(&spec)
            .expect_err("unknown properties are rejected");

        // Assert
        assert_eq!(error.envelope.code, ErrorCode::InvalidInput);
        assert!(!error.message.contains("private-value"));
    }
}
