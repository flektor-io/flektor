use super::*;
use crate::core_runtime::restart::DEFAULT_PREVIEW_TTL_SECONDS;
use crate::domain::workflow::{
    MAX_MIGRATION_PLAN_BYTES, MIGRATION_MAP_FORMAT, MigrationPlanStatus, MigrationWaitSummary,
};
use crate::domain::{error, workflow};
use crate::embedded_host::batch_recovery::BatchExecutionAuthority;
use std::process::id as ProcessId;
use tokio::time::timeout as TimeTimeout;

impl EmbeddedControlHost {
    pub(super) async fn host_schedule_status(
        &self,
        scope: &ControlScope,
    ) -> Result<pb::HostScheduleStatus, ControlError> {
        let Some(store) = &self.schedule_store else {
            return Ok(pb::HostScheduleStatus {
                durable: false,
                observation: Some(status_observation_message(
                    &StatusObservation::process_local(),
                )),
                ..pb::HostScheduleStatus::default()
            });
        };
        let product_scope = ProductScope::new(
            &scope.organization,
            scope.namespace.clone(),
            scope.environment.clone(),
        )
        .map_err(core_error)?;
        let page = store
            .list_schedules(SchedulePageRequest {
                scope: product_scope,
                page_size: MAX_SCHEDULE_PAGE_SIZE,
                cursor: None,
                status: None,
            })
            .await
            .map_err(Self::schedule_error)?;
        let mut active = 0u32;
        let mut paused = 0u32;
        let mut next_occurrence_at = None;
        for schedule in page.schedules {
            match schedule.status {
                ScheduleStatus::Active => {
                    active = active.saturating_add(1);
                    if let Some(next_run_at) = schedule.next_run_at
                        && next_occurrence_at.is_none_or(|current| next_run_at < current)
                    {
                        next_occurrence_at = Some(next_run_at);
                    }
                }
                ScheduleStatus::Paused => paused = paused.saturating_add(1),
                ScheduleStatus::Deleted => {}
            }
        }
        let truncated = page.next_cursor.is_some();
        Ok(pb::HostScheduleStatus {
            durable: true,
            active,
            paused,
            next_occurrence_at: if truncated {
                String::new()
            } else {
                next_occurrence_at.map_or_else(String::new, |value| value.to_rfc3339())
            },
            truncated,
            observation: Some(status_observation_message(&StatusObservation::live())),
        })
    }

    pub(super) async fn handle_apply_migration(
        &self,
        context: ControlRequestContext,
        request: pb::ApplyMigrationRequest,
    ) -> Result<pb::MigrationReceiptResponse, ControlError> {
        let control_scope = control_scope(request.scope.clone())?;
        let identity = self
            .authorize_control_scope(
                &context,
                &control_scope,
                AuthorizationPermission::ExecutionMigrateApply,
                "apply_migration",
            )
            .await?;
        let execution_message = request
            .execution
            .as_ref()
            .ok_or_else(|| ControlError::invalid("execution is required"))?;
        let execution = CoreExecutionRef::new(
            execution_message.execution_id.clone(),
            execution_message.run_id.clone(),
        )
        .map_err(core_error)?;
        if request.plan_digest.trim().is_empty()
            || request.command_id.trim().is_empty()
            || request.target_version.trim().is_empty()
            || request.expected_revision < 0
        {
            return Err(ControlError::invalid(
                "plan_digest, target_version, command_id and a non-negative expected_revision are required",
            ));
        }
        let plan_expires_at = DateTime::parse_from_rfc3339(&request.plan_expires_at)
            .map_err(|_| ControlError::invalid("plan_expires_at must be an RFC 3339 timestamp"))?
            .with_timezone(&Utc);
        let product_scope = ProductScope::new(
            &control_scope.organization,
            &control_scope.namespace,
            &control_scope.environment,
        )
        .map_err(core_error)?;
        let before = self.view(&execution).await?;
        ensure_scope(&before, &control_scope)?;
        let workflow_id = before.definition.workflow.id.clone();
        let expected_revision = u64::try_from(request.expected_revision)
            .map_err(|_| ControlError::invalid("expected_revision must be non-negative"))?;
        self.record_migration_audit(MigrationAuditRequest {
            identity: &identity,
            scope: &product_scope,
            workflow_id: &workflow_id,
            command_id: &request.command_id,
            expected_revision,
            kind: AdminAuditKind::Requested,
            state: AdminState::Requested,
            applied_revision: None,
        })
        .await?;

        let result = self
            .apply_migration_after_audit(
                &control_scope,
                &product_scope,
                &execution,
                &request,
                identity.principal.subject.clone(),
                plan_expires_at,
            )
            .await;
        let (state, applied_revision) = match &result {
            Ok((receipt, _)) => (AdminState::Applied, Some(receipt.applied_revision as u64)),
            Err(_) => (AdminState::Failed, None),
        };
        self.record_migration_audit(MigrationAuditRequest {
            identity: &identity,
            scope: &product_scope,
            workflow_id: &workflow_id,
            command_id: &request.command_id,
            expected_revision,
            kind: AdminAuditKind::Result,
            state,
            applied_revision,
        })
        .await?;
        result.map(|(receipt, duplicate)| Self::migration_receipt_response(receipt, duplicate))
    }

    async fn apply_migration_after_audit(
        &self,
        control_scope: &ControlScope,
        product_scope: &ProductScope,
        execution: &CoreExecutionRef,
        request: &pb::ApplyMigrationRequest,
        principal: String,
        plan_expires_at: DateTime<Utc>,
    ) -> Result<(MigrationReceipt, bool), ControlError> {
        let store = {
            let runtime = self.runtime.read().await;
            runtime.read_handle().execution_store()
        }
        .ok_or_else(|| {
            ControlError::from_core(&CoreError::MigrationUnsupported, ErrorPhase::Persistence)
        })?;
        if !store.capabilities().migration_apply {
            return Err(ControlError::from_core(
                &CoreError::MigrationUnsupported,
                ErrorPhase::Persistence,
            ));
        }
        let fingerprint = Self::migration_command_fingerprint(&MigrationFingerprintInput {
            scope: product_scope,
            execution,
            request,
            plan_expires_at,
        })?;
        if let Some(record) = store
            .lookup_migration_receipt_by_command(product_scope, execution, &request.command_id)
            .await
            .map_err(core_error)?
        {
            return Self::migration_receipt_from_record(record, &fingerprint, true);
        }
        let identity = ControlReceiptIdentity {
            scope: product_scope.clone(),
            execution: execution.clone(),
            command_id: request.command_id.clone(),
        };
        let claim = match store
            .claim_scoped_control_receipt(ControlReceiptClaimRequest {
                identity,
                fingerprint: fingerprint.clone(),
                owner_id: format!(
                    "{}-{}",
                    ProcessId(),
                    NEXT_CONTROL_RECEIPT_OWNER.fetch_add(1, Ordering::Relaxed)
                ),
                lease_ms: CONTROL_RECEIPT_LEASE_MS,
            })
            .await
            .map_err(core_error)?
        {
            ControlReceiptClaimOutcome::Claimed { claim } => claim,
            ControlReceiptClaimOutcome::Existing { record } => {
                let receipt =
                    serde_json::from_slice::<MigrationReceipt>(&record.receipt).map_err(|_| {
                        ControlError::new(
                            ControlErrorCode::Internal,
                            "migration receipt is invalid",
                        )
                    })?;
                return if record.fingerprint == fingerprint {
                    Ok((receipt, true))
                } else {
                    Err(ControlError::from_core(
                        &CoreError::MigrationCommandConflict,
                        ErrorPhase::Persistence,
                    ))
                };
            }
            ControlReceiptClaimOutcome::Conflict { .. } => {
                return Err(ControlError::from_core(
                    &CoreError::MigrationCommandConflict,
                    ErrorPhase::Persistence,
                ));
            }
            ControlReceiptClaimOutcome::InProgress { .. } => {
                return Err(ControlError::new(
                    ControlErrorCode::Unavailable,
                    "migration command is already being applied",
                ));
            }
        };
        let apply = match TimeTimeout(
            Duration::from_secs(5),
            self.apply_claimed_migration(ClaimedMigration {
                control_scope,
                product_scope,
                execution,
                request,
                plan_expires_at,
                principal,
                store: store.as_ref(),
                claim: &claim,
            }),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(ControlError::new(
                ControlErrorCode::DeadlineExceeded,
                "migration apply exceeded its 5 second deadline",
            )),
        };
        let error = match apply {
            Ok(receipt) => return Ok((receipt, false)),
            Err(error) => error,
        };
        match store
            .lookup_migration_receipt_by_command(product_scope, execution, &request.command_id)
            .await
        {
            Ok(Some(record)) => Self::migration_receipt_from_record(record, &fingerprint, true),
            Ok(None) => {
                let _ = store.release_scoped_control_receipt_claim(&claim).await;
                Err(error)
            }
            Err(_) => Err(error),
        }
    }

    async fn apply_claimed_migration(
        &self,
        input: ClaimedMigration<'_>,
    ) -> Result<MigrationReceipt, ControlError> {
        let ClaimedMigration {
            control_scope,
            product_scope,
            execution,
            request,
            plan_expires_at,
            principal,
            store,
            claim,
        } = input;
        if plan_expires_at <= Utc::now() {
            return Err(ControlError::from_core(
                &CoreError::MigrationPlanStale,
                ErrorPhase::Persistence,
            ));
        }
        let latest_expiry = Utc::now() + chrono::Duration::seconds(DEFAULT_PREVIEW_TTL_SECONDS);
        if plan_expires_at > latest_expiry {
            return Err(ControlError::invalid(
                "plan_expires_at exceeds the migration plan lifetime",
            ));
        }
        let prepared = self
            .prepare_migration(
                control_scope,
                product_scope,
                execution,
                &request.target_version,
                &request.transform_digest,
                Some(plan_expires_at),
            )
            .await?;
        if prepared.store.capabilities() != store.capabilities() {
            return Err(ControlError::from_core(
                &CoreError::MigrationUnsupported,
                ErrorPhase::Persistence,
            ));
        }
        if prepared.view.revision != request.expected_revision
            || prepared.plan.revision != request.expected_revision
            || prepared.plan.plan_digest != request.plan_digest
        {
            return Err(ControlError::from_core(
                &CoreError::MigrationPlanStale,
                ErrorPhase::Persistence,
            ));
        }
        if !prepared.claims.is_empty()
            || prepared.plan.class == MigrationPlanStatus::Blocked
            || !prepared.plan.blockers.is_empty()
        {
            return Err(ControlError::from_core(
                &CoreError::MigrationBlocked,
                ErrorPhase::Persistence,
            ));
        }
        let now = Utc::now();
        if now >= plan_expires_at {
            return Err(ControlError::from_core(
                &CoreError::MigrationPlanStale,
                ErrorPhase::Persistence,
            ));
        }
        let after = prepared
            .plan
            .apply_to(&prepared.view, &prepared.target, now)
            .map_err(Self::migration_planning_error)?;
        let migration_id = Self::migration_id(product_scope, execution, &request.command_id)?;
        let transform_id = if prepared.plan.transform_digest.is_some() {
            MIGRATION_MAP_FORMAT
        } else {
            "identity"
        };
        let receipt =
            MigrationReceipt {
                migration_id,
                scope: product_scope.clone(),
                execution: execution.clone(),
                command_id: request.command_id.clone(),
                expected_revision: Some(request.expected_revision),
                principal: Some(principal),
                source_ref: prepared.plan.source.clone(),
                target_ref: prepared.plan.target.clone(),
                plan_digest: prepared.plan.plan_digest.clone(),
                pin_digest_before: prepared.plan.pin_digest_before.clone().ok_or_else(|| {
                    Self::migration_planning_error(MigrationPlanningError::StalePlan)
                })?,
                pin_digest_after: prepared.plan.pin_digest_after.clone().ok_or_else(|| {
                    Self::migration_planning_error(MigrationPlanningError::StalePlan)
                })?,
                transform_id: transform_id.into(),
                transform_version: 1,
                applied_revision: after.revision,
                applied_at: now,
            };
        let receipt_json = serde_json::to_vec(&receipt).map_err(|_| {
            ControlError::new(
                ControlErrorCode::Internal,
                "migration receipt could not be encoded",
            )
        })?;
        let mut delta = TransitionDelta::from_transition(
            &prepared.view,
            &after,
            format!("migration:{}", receipt.migration_id),
            execution.clone(),
            None,
            None,
            None,
        )
        .map_err(core_error)?;
        delta.control_receipt = Some(ControlReceiptCommit {
            claim: claim.clone(),
            receipt_template: receipt_json,
        });
        delta.state_migration = Some(StateMigrationCommit {
            receipt: receipt.clone(),
            target_definition: Arc::clone(&after.definition),
        });
        prepared
            .store
            .commit_state_migration(&prepared.node_context, delta, Effects::default())
            .await
            .map_err(|error| {
                if error == CoreError::ExecutionConflict {
                    ControlError::from_core(&CoreError::MigrationPlanStale, ErrorPhase::Persistence)
                } else if error == CoreError::InvalidFencing {
                    ControlError::from_core(
                        &CoreError::MigrationFenceStale,
                        ErrorPhase::Persistence,
                    )
                } else {
                    ControlError::from_core(&error, ErrorPhase::Persistence)
                }
            })?;
        Ok(receipt)
    }

    pub(super) async fn handle_get_migration_receipt(
        &self,
        context: ControlRequestContext,
        request: pb::GetMigrationReceiptRequest,
    ) -> Result<pb::MigrationReceiptResponse, ControlError> {
        let scope = request
            .scope
            .ok_or_else(|| ControlError::invalid("scope is required"))?;
        let control_scope = control_scope(Some(scope))?;
        self.authorize_control_scope(
            &context,
            &control_scope,
            AuthorizationPermission::ExecutionMigrateRead,
            "get_migration_receipt",
        )
        .await?;
        let migration_id = request.migration_id;
        let command_id = request.command_id;
        let execution = request.execution;
        let by_migration_id = !migration_id.trim().is_empty();
        let by_command_id = execution.is_some() && !command_id.trim().is_empty();
        if by_migration_id == by_command_id || execution.is_some() != !command_id.trim().is_empty()
        {
            return Err(ControlError::invalid(
                "provide either migration_id or execution and command_id",
            ));
        }
        let execution = execution
            .map(|execution| CoreExecutionRef::new(execution.execution_id, execution.run_id))
            .transpose()
            .map_err(core_error)?;
        let product_scope = ProductScope::new(
            &control_scope.organization,
            &control_scope.namespace,
            &control_scope.environment,
        )
        .map_err(core_error)?;
        let store = {
            let runtime = self.runtime.read().await;
            runtime.read_handle().execution_store()
        }
        .ok_or_else(|| {
            ControlError::from_core(&CoreError::MigrationUnsupported, ErrorPhase::Planning)
        })?;
        let record = if by_migration_id {
            store
                .get_migration_receipt(&product_scope, &migration_id)
                .await
        } else {
            let execution = execution
                .as_ref()
                .ok_or_else(|| ControlError::invalid("execution is required with command_id"))?;
            store
                .lookup_migration_receipt_by_command(&product_scope, execution, &command_id)
                .await
        }
        .map_err(core_error)?
        .ok_or_else(|| {
            ControlError::from_core(&CoreError::MigrationNotAvailable, ErrorPhase::Planning)
        })?;
        record.validate().map_err(|_| {
            ControlError::new(ControlErrorCode::Internal, "migration receipt is invalid")
        })?;
        if record.receipt.scope != product_scope
            || execution
                .as_ref()
                .is_some_and(|execution| record.receipt.execution != *execution)
            || (!command_id.is_empty() && record.receipt.command_id != command_id)
            || (!migration_id.is_empty() && record.receipt.migration_id != migration_id)
        {
            return Err(ControlError::new(
                ControlErrorCode::Internal,
                "migration receipt is invalid",
            ));
        }
        Ok(Self::migration_receipt_response(record.receipt, false))
    }

    async fn record_migration_audit(
        &self,
        input: MigrationAuditRequest<'_>,
    ) -> Result<(), ControlError> {
        let MigrationAuditRequest {
            identity,
            scope,
            workflow_id,
            command_id,
            expected_revision,
            kind,
            state,
            applied_revision,
        } = input;
        let audit = self.admin_audit.as_ref().ok_or_else(|| {
            ControlError::from_core(&CoreError::AdminAuditUnavailable, ErrorPhase::Persistence)
        })?;
        let selector = AdminSelector::Workflow {
            scope: scope.clone(),
            workflow_id: workflow_id.to_owned(),
        };
        let event = AdminAuditEvent::from_identity(
            identity,
            AdminAuditEventInput {
                kind,
                scope: AdminScope::Workflow {
                    scope: scope.clone(),
                    workflow_id: workflow_id.to_owned(),
                },
                command_id: AdminCommandId::new(command_id).map_err(core_error)?,
                permission: AuthorizationPermission::ExecutionMigrateApply,
                selector,
                expected_revision: Some(expected_revision),
                applied_revision,
                state,
            },
        )
        .map_err(core_error)?;
        audit
            .record(event, AdminAuditPolicy::Required)
            .await
            .map_err(core_error)
    }

    fn migration_command_fingerprint(
        input: &MigrationFingerprintInput<'_>,
    ) -> Result<String, ControlError> {
        let MigrationFingerprintInput {
            scope,
            execution,
            request,
            plan_expires_at,
        } = input;
        let canonical = CanonicalJson::canonicalize(&json!({
            "schemaVersion": 1,
            "scope": scope,
            "execution": execution,
            "planDigest": request.plan_digest,
            "expectedRevision": request.expected_revision,
            "commandId": request.command_id,
            "targetVersion": request.target_version,
            "transformDigest": request.transform_digest,
            "planExpiresAt": plan_expires_at,
        }));
        let encoded = serde_json::to_vec(&canonical).map_err(|_| {
            ControlError::new(
                ControlErrorCode::Internal,
                "migration command could not be fingerprinted",
            )
        })?;
        let mut digest = Sha256::new();
        digest.update(b"flektor.execution-migration-command.fingerprint.v1\0");
        digest.update(encoded);
        Ok(format!("sha256:{}", hex::encode(digest.finalize())))
    }

    fn migration_id(
        scope: &ProductScope,
        execution: &CoreExecutionRef,
        command_id: &str,
    ) -> Result<String, ControlError> {
        let canonical = CanonicalJson::canonicalize(&json!({
            "scope": scope,
            "execution": execution,
            "commandId": command_id,
        }));
        let encoded = serde_json::to_vec(&canonical).map_err(|_| {
            ControlError::new(
                ControlErrorCode::Internal,
                "migration identity could not be encoded",
            )
        })?;
        let mut digest = Sha256::new();
        digest.update(b"flektor.execution-migration-id.v1\0");
        digest.update(encoded);
        Ok(format!("mig_{}", hex::encode(digest.finalize())))
    }

    pub(super) fn migration_receipt_from_record(
        record: MigrationReceiptRecord,
        expected_fingerprint: &str,
        duplicate: bool,
    ) -> Result<(MigrationReceipt, bool), ControlError> {
        record.validate().map_err(|_| {
            ControlError::new(ControlErrorCode::Internal, "migration receipt is invalid")
        })?;
        if record.fingerprint != expected_fingerprint {
            return Err(ControlError::from_core(
                &CoreError::MigrationCommandConflict,
                ErrorPhase::Persistence,
            ));
        }
        Ok((record.receipt, duplicate))
    }

    pub(super) fn migration_receipt_response(
        receipt: MigrationReceipt,
        duplicate: bool,
    ) -> pb::MigrationReceiptResponse {
        let version = |version: MigrationVersionDigest| pb::MigrationVersionDigest {
            workflow_id: version.workflow_id,
            version: version.version,
            digest: version.digest,
        };
        pb::MigrationReceiptResponse {
            migration_id: receipt.migration_id,
            execution: Some(core_ref(&receipt.execution)),
            source: Some(version(receipt.source_ref)),
            target: Some(version(receipt.target_ref)),
            plan_digest: receipt.plan_digest,
            transform_id: receipt.transform_id,
            transform_version: receipt.transform_version,
            duplicate,
            applied_at: receipt.applied_at.to_rfc3339(),
            applied_revision: receipt.applied_revision,
            command_id: receipt.command_id,
            scope: Some(pb::Scope {
                organization: receipt.scope.organization_id,
                project: receipt.scope.project_id,
                environment: receipt.scope.environment,
            }),
            expected_revision: receipt.expected_revision,
            principal: receipt.principal,
            pin_digest_before: receipt.pin_digest_before,
            pin_digest_after: receipt.pin_digest_after,
        }
    }

    pub(in crate::embedded_host) async fn build_migration_plan(
        &self,
        control_scope: &ControlScope,
        product_scope: &ProductScope,
        execution: &CoreExecutionRef,
        target_version: &str,
        transform_digest: &str,
    ) -> Result<pb::MigrationPlan, ControlError> {
        let prepared = self
            .prepare_migration(
                control_scope,
                product_scope,
                execution,
                target_version,
                transform_digest,
                None,
            )
            .await?;
        Ok(Self::migration_plan_response(prepared.plan))
    }

    pub(in crate::embedded_host) async fn apply_batch_migration(
        &self,
        authority: &BatchExecutionAuthority,
        scope: &ProductScope,
        execution: &CoreExecutionRef,
        target_version: &str,
        plan: &pb::MigrationPlan,
        command_id: &str,
    ) -> Result<pb::MigrationReceiptResponse, ControlError> {
        let control_scope = ControlScope {
            organization: scope.organization_id.clone(),
            namespace: scope.project_id.clone(),
            environment: scope.environment.clone(),
        };
        let plan_expires_at = DateTime::parse_from_rfc3339(&plan.expires_at)
            .map_err(|_| ControlError::invalid("migration plan expiry is invalid"))?
            .with_timezone(&Utc);
        let request = pb::ApplyMigrationRequest {
            scope: Some(pb::Scope {
                organization: scope.organization_id.clone(),
                project: scope.project_id.clone(),
                environment: scope.environment.clone(),
            }),
            execution: Some(pb::ExecutionRef {
                execution_id: execution.execution_id.to_string(),
                run_id: execution.run_id.to_string(),
            }),
            plan_digest: plan.plan_digest.clone(),
            expected_revision: plan.revision,
            command_id: command_id.into(),
            plan_expires_at: plan.expires_at.clone(),
            target_version: target_version.into(),
            transform_digest: plan.transform_digest.clone(),
        };
        let (receipt, duplicate) = self
            .apply_migration_after_audit(
                &control_scope,
                scope,
                execution,
                &request,
                authority.subject().into(),
                plan_expires_at,
            )
            .await?;
        Ok(Self::migration_receipt_response(receipt, duplicate))
    }

    async fn prepare_migration(
        &self,
        control_scope: &ControlScope,
        product_scope: &ProductScope,
        execution: &CoreExecutionRef,
        target_version: &str,
        transform_digest: &str,
        expires_at: Option<DateTime<Utc>>,
    ) -> Result<PreparedMigration, ControlError> {
        let (handle, store) = {
            let runtime = self.runtime.read().await;
            let handle = runtime.read_handle();
            let store = handle.execution_store();
            (handle, store)
        };
        let unavailable = || {
            ControlError::from_core(
                &CoreError::MigrationNotAvailable,
                error::ErrorPhase::Planning,
            )
        };
        let store = store.ok_or_else(unavailable)?;
        if expires_at.is_some() && !store.capabilities().migration_apply {
            return Err(ControlError::from_core(
                &CoreError::MigrationUnsupported,
                ErrorPhase::Persistence,
            ));
        }

        let metadata = ExecutionContext {
            scope: product_scope.clone(),
            namespace: control_scope.namespace.clone(),
            environment: control_scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let node_context =
            NodeContext::new().with_execution(execution, "migration-plan", &metadata);
        let view = store
            .load(&node_context, execution)
            .await
            .map_err(|error| ControlError::from_core(&error, error::ErrorPhase::Planning))?
            .ok_or_else(unavailable)?;
        if view.metadata.scope.organization_id != control_scope.organization
            || view.metadata.namespace != control_scope.namespace
            || view.metadata.environment != control_scope.environment
            || view
                .pins
                .definition
                .as_ref()
                .is_none_or(|pin| pin.scope != *product_scope)
        {
            return Err(unavailable());
        }

        let target = handle
            .lookup_workflow(product_scope, &view.definition.workflow.id, target_version)
            .await
            .map_err(registry_error)?
            .ok_or_else(unavailable)?;
        let now = Utc::now();
        let claims = store
            .active_claims_for_execution(&node_context, execution, now)
            .await
            .map_err(|_| unavailable())?;
        if expires_at.is_some() {
            self.validate_migration_claim_membership(&node_context, &claims, now)
                .await?;
        }
        let requested_digest = (!transform_digest.is_empty()).then_some(transform_digest);
        let plan = match expires_at {
            Some(expires_at) => MigrationPlan::build_until(
                &view,
                &target,
                &claims,
                requested_digest,
                now,
                expires_at,
            ),
            None => MigrationPlan::build(
                &view,
                &target,
                &claims,
                requested_digest,
                now,
                chrono::Duration::seconds(DEFAULT_PREVIEW_TTL_SECONDS),
            ),
        }
        .map_err(Self::migration_planning_error)?;
        let (target_pins, pin_blockers) = match &target.program {
            workflow::WorkflowProgram::Graph { document } => handle
                .plan_migration_pins(document, view.pins.protocol.clone())
                .map_err(|error| ControlError::from_core(&error, ErrorPhase::Planning))?,
            _ => (Default::default(), Vec::new()),
        };
        let mut target_pins = target_pins;
        target_pins.definition = Some(target.binding().map_err(|_| {
            ControlError::from_core(&CoreError::MigrationNotAvailable, ErrorPhase::Planning)
        })?);
        target_pins.definition_provenance = Some(target.artifact.provenance.clone());
        target_pins
            .runtime_profile
            .clone_from(&view.pins.runtime_profile);
        target_pins.deployment.clone_from(&view.pins.deployment);
        let plan = plan
            .with_target_pins(target_pins, pin_blockers)
            .map_err(Self::migration_planning_error)?;
        Ok(PreparedMigration {
            store,
            node_context,
            view,
            target,
            plan,
            claims,
        })
    }

    async fn validate_migration_claim_membership(
        &self,
        context: &NodeContext,
        claims: &[NodeClaim],
        now: DateTime<Utc>,
    ) -> Result<(), ControlError> {
        if claims.is_empty() {
            return Ok(());
        }
        let membership = {
            let runtime = self.runtime.read().await;
            runtime.host().ports().engine_membership()
        }
        .ok_or_else(|| {
            ControlError::from_core(&CoreError::MigrationFenceStale, ErrorPhase::Persistence)
        })?;
        let descriptors = membership
            .list(
                context,
                EngineMembershipQuery {
                    states: BTreeSet::from([
                        EngineMembershipState::Active,
                        EngineMembershipState::Draining,
                    ]),
                    limit: MAX_ENGINE_LIST_LIMIT,
                    ..EngineMembershipQuery::default()
                },
            )
            .await
            .map_err(|_| {
                ControlError::from_core(&CoreError::MigrationFenceStale, ErrorPhase::Persistence)
            })?;
        if claims.iter().any(|claim| {
            let (Some(instance_id), Some(epoch)) =
                (claim.engine_instance_id.as_deref(), claim.engine_epoch)
            else {
                return true;
            };
            claim.owner_id != instance_id
                || !descriptors.iter().any(|descriptor| {
                    descriptor.registration.instance_id == instance_id
                        && descriptor.epoch == epoch
                        && matches!(
                            descriptor.state,
                            EngineMembershipState::Active | EngineMembershipState::Draining
                        )
                        && descriptor.expires_at > now
                })
        }) {
            return Err(ControlError::from_core(
                &CoreError::MigrationFenceStale,
                ErrorPhase::Persistence,
            ));
        }
        Ok(())
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    pub(super) fn migration_planning_error(error: MigrationPlanningError) -> ControlError {
        let core = match error {
            MigrationPlanningError::NotAvailable | MigrationPlanningError::TargetNotAvailable => {
                CoreError::MigrationNotAvailable
            }
            MigrationPlanningError::StaleTransform | MigrationPlanningError::StalePlan => {
                CoreError::MigrationPlanStale
            }
            MigrationPlanningError::TooLarge => CoreError::PayloadTooLarge {
                limit: "migration.planBytes".into(),
                measured: MAX_MIGRATION_PLAN_BYTES + 1,
                max: MAX_MIGRATION_PLAN_BYTES,
                offloadable: false,
            },
            MigrationPlanningError::InvalidMap => CoreError::MigrationBlocked,
        };
        ControlError::from_core(&core, ErrorPhase::Planning)
    }

    fn migration_plan_response(plan: workflow::MigrationPlan) -> pb::MigrationPlan {
        let version = |version: workflow::MigrationVersionDigest| pb::MigrationVersionDigest {
            workflow_id: version.workflow_id,
            version: version.version,
            digest: version.digest,
        };
        let wait = |wait: MigrationWaitSummary| pb::MigrationWaitSummary {
            node: wait.node,
            kind: wait.kind,
            deadline: wait
                .deadline
                .map_or_else(String::new, |deadline| deadline.to_rfc3339()),
            preserved: wait.preserved,
            code: wait.code,
        };
        pb::MigrationPlan {
            revision: plan.revision,
            source: Some(version(plan.source)),
            target: Some(version(plan.target)),
            transform_digest: plan.transform_digest.unwrap_or_default(),
            classification: plan.class.as_str().into(),
            steps: plan
                .steps
                .into_iter()
                .map(|step| pb::MigrationPlanStep {
                    node: step.node,
                    source_node: step.source_node.unwrap_or_default(),
                    status: step.status.as_str().into(),
                    classification: step.class.as_str().into(),
                    code: step.code,
                    explanation: step.explanation,
                })
                .collect(),
            waits: plan.waits.into_iter().map(wait).collect(),
            timers: plan.timers.into_iter().map(wait).collect(),
            activations: plan
                .activations
                .into_iter()
                .map(|activation| pb::MigrationActivationSummary {
                    node: activation.node,
                    lease_expires_at: activation
                        .lease_expires_at
                        .map_or_else(String::new, |deadline| deadline.to_rfc3339()),
                })
                .collect(),
            required_values: plan.required_values,
            blockers: plan
                .blockers
                .into_iter()
                .map(|blocker| pb::MigrationBlocker {
                    code: blocker.code,
                    node: blocker.node.unwrap_or_default(),
                    unblocks_at: blocker
                        .unblocks_at
                        .map_or_else(String::new, |deadline| deadline.to_rfc3339()),
                    explanation: blocker.explanation,
                })
                .collect(),
            pin_digest_before: plan.pin_digest_before.unwrap_or_default(),
            pin_digest_after: plan.pin_digest_after.unwrap_or_default(),
            expires_at: plan.expires_at.to_rfc3339(),
            plan_digest: plan.plan_digest,
        }
    }

    pub(super) fn fail_requested_start_result(
        &self,
        scope: &ControlScope,
        collect_result: bool,
        execution_id: &str,
        run_id: &str,
    ) {
        if !collect_result || execution_id.trim().is_empty() {
            return;
        }
        let run_id = if run_id.is_empty() { "run-0" } else { run_id };
        let Ok(execution) = CoreExecutionRef::new(execution_id, run_id) else {
            return;
        };
        self.result_reservations.fail(
            &result_session_key(scope, &execution),
            ControlError::new(
                ControlErrorCode::NotFound,
                "the execution failed to start and will not produce a terminal result",
            ),
        );
    }

    /// Classifies a new result reservation: only a running execution waits without a window.
    pub(super) async fn reservation_start(
        &self,
        scope: &ControlScope,
        execution: &CoreExecutionRef,
    ) -> Result<ReservationStart, ControlError> {
        match self.view(execution).await {
            Ok(view) => {
                ensure_scope(&view, scope)?;
                Ok(if view.status.is_terminal() {
                    ReservationStart::AwaitingStart
                } else {
                    ReservationStart::Running
                })
            }
            Err(error) if error.code == ControlErrorCode::NotFound => {
                Ok(ReservationStart::AwaitingStart)
            }
            Err(error) => Err(error),
        }
    }

    pub(super) async fn duplicate_control_receipt(
        &self,
        identity: &ControlReceiptIdentity,
        expected_fingerprint: &str,
        record: ControlReceiptRecord,
    ) -> Result<pb::CommandReceipt, ControlError> {
        if record.fingerprint != expected_fingerprint {
            return Err(ControlError::new(
                ControlErrorCode::Conflict,
                "control command_id was already used with a different request",
            ));
        }
        self.receipt_from_record(identity, record, true).await
    }

    pub(super) async fn receipt_from_record(
        &self,
        identity: &ControlReceiptIdentity,
        record: ControlReceiptRecord,
        duplicate: bool,
    ) -> Result<pb::CommandReceipt, ControlError> {
        record.validate().map_err(core_error)?;
        let mut receipt = self.decode_control_receipt(&record.receipt).await?;
        if let Some(applied_revision) = record.applied_revision {
            receipt.applied_revision = applied_revision;
        }
        if let Some(applied_at) = record.applied_at {
            receipt.applied_at = applied_at.to_rfc3339();
        }
        let execution = receipt
            .execution
            .as_ref()
            .map(|reference| {
                CoreExecutionRef::new(reference.execution_id.clone(), reference.run_id.clone())
                    .map_err(core_error)
            })
            .transpose()?
            .ok_or_else(|| {
                ControlError::new(
                    ControlErrorCode::Internal,
                    "control receipt is missing its execution reference",
                )
            })?;
        if receipt.command_id != identity.command_id || execution != identity.execution {
            return Err(ControlError::new(
                ControlErrorCode::Internal,
                "control receipt identity does not match its storage key",
            ));
        }
        if duplicate {
            receipt.status = pb::CommandStatus::Duplicate as i32;
        }
        Ok(receipt)
    }
}
