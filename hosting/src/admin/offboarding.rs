use super::*;

struct OffboardingProgress {
    state_store: Arc<dyn StateStorePort>,
    organization_id: String,
    receipt_key: String,
    receipt: TenantOffboardingReceipt,
    revision: i64,
}

impl OffboardingProgress {
    fn has_stage(&self, stage: TenantOffboardingStage) -> bool {
        self.receipt.stages.iter().any(|entry| entry.stage == stage)
    }
}

impl HostAdminCommands {
    pub(super) async fn offboard_organization(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        identity: &VerifiedIdentity,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<AdminOperationOutcome, CoreError> {
        let AdminSelector::Tenant { tenant_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "organization offboarding requires a tenant selector".into(),
            });
        };
        let AdminCommandBody::OffboardOrganization {
            preview_id,
            preview_digest,
            running_policy,
            archive_policy,
            wait_timeout_ms,
        } = &command.body
        else {
            return Err(CoreError::InvalidCommand {
                reason: "organization offboarding command is invalid".into(),
            });
        };
        let state_store = self.offboarding_state_store().await?;
        let preview = Self::validated_offboarding_preview(
            &*state_store,
            tenant_id,
            preview_id,
            preview_digest,
            *running_policy,
            *archive_policy,
        )
        .await?;
        if *archive_policy == OffboardingArchivePolicy::Export && self.archive_control.is_none() {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "TenantArchiveControlPort".into(),
            });
        }
        let mut progress =
            Self::load_offboarding_progress(state_store, tenant_id, command, &preview).await?;
        if progress.receipt.completed {
            return Ok(AdminOperationOutcome::applied(
                u64::try_from(progress.revision).map_err(|_| CoreError::ExecutionConflict)?,
            ));
        }
        let execution_store = self.offboarding_execution_store().await?;
        self.pause_offboarding_admission(&mut progress, claim)
            .await?;
        self.handle_running_offboarding_executions(
            &mut progress,
            preview_id,
            *running_policy,
            *wait_timeout_ms,
            &preview,
            &*execution_store,
        )
        .await?;
        self.export_offboarding_archives(
            &mut progress,
            *archive_policy,
            &preview,
            identity,
            &*execution_store,
        )
        .await?;
        self.remove_offboarding_registrations(&mut progress, &preview, &*execution_store)
            .await?;
        self.purge_offboarding_executions(
            &mut progress,
            preview_id,
            &preview,
            identity,
            &*execution_store,
        )
        .await?;
        self.remove_offboarding_schedules(&mut progress, &preview)
            .await?;
        self.remove_offboarding_quota(&mut progress, &preview)
            .await?;
        self.remove_offboarding_secret_allowlist(&mut progress, &preview)
            .await?;
        progress.receipt.completed = true;
        progress.revision = Self::save_offboarding_value(
            &*progress.state_store,
            tenant_id,
            &progress.receipt_key,
            progress.revision,
            &progress.receipt,
        )
        .await?;
        Ok(AdminOperationOutcome::applied(
            u64::try_from(progress.revision).map_err(|_| CoreError::ExecutionConflict)?,
        ))
    }

    async fn validated_offboarding_preview(
        state_store: &dyn StateStorePort,
        tenant_id: &str,
        preview_id: &str,
        preview_digest: &str,
        running_policy: OffboardingRunningPolicy,
        archive_policy: OffboardingArchivePolicy,
    ) -> Result<TenantOffboardingPreview, CoreError> {
        let preview_key = Self::preview_state_key(preview_id)?;
        let Some((preview, _)) = Self::load_offboarding_value::<TenantOffboardingPreview>(
            state_store,
            tenant_id,
            &preview_key,
        )
        .await?
        else {
            return Err(CoreError::ExecutionNotFound);
        };
        preview.validate()?;
        let digest = Self::offboarding_preview_digest(
            &preview.organization_id,
            preview.generated_at,
            preview.expires_at,
            preview.running_policy,
            preview.archive_policy,
            &preview.counts,
        )?;
        if preview.organization_id != tenant_id
            || preview.preview_id != preview_id
            || preview.digest != preview_digest
            || preview.digest != digest
            || preview.running_policy != running_policy
            || preview.archive_policy != archive_policy
        {
            return Err(CoreError::AdminCommandConflict);
        }
        Ok(preview)
    }

    async fn load_offboarding_progress(
        state_store: Arc<dyn StateStorePort>,
        tenant_id: &str,
        command: &AdminCommand<AdminCommandBody>,
        preview: &TenantOffboardingPreview,
    ) -> Result<OffboardingProgress, CoreError> {
        let receipt_key = Self::receipt_state_key(&preview.preview_id)?;
        let (receipt, revision) = match Self::load_offboarding_value::<TenantOffboardingReceipt>(
            &*state_store,
            tenant_id,
            &receipt_key,
        )
        .await?
        {
            Some((receipt, revision)) => (receipt, revision),
            None => {
                if preview.expires_at <= Utc::now() {
                    return Err(CoreError::InvalidCommand {
                        reason: "organization offboarding preview expired".into(),
                    });
                }
                let receipt = TenantOffboardingReceipt {
                    organization_id: tenant_id.to_owned(),
                    command_id: command.command_id.clone(),
                    preview_id: preview.preview_id.clone(),
                    stages: Vec::new(),
                    completed: false,
                };
                let revision = Self::save_offboarding_value(
                    &*state_store,
                    tenant_id,
                    &receipt_key,
                    0,
                    &receipt,
                )
                .await?;
                (receipt, revision)
            }
        };
        if receipt.organization_id != tenant_id || receipt.preview_id != preview.preview_id {
            return Err(CoreError::ScopeNotFound);
        }
        if receipt.stages.is_empty() && preview.expires_at <= Utc::now() {
            return Err(CoreError::InvalidCommand {
                reason: "organization offboarding preview expired".into(),
            });
        }
        Ok(OffboardingProgress {
            state_store,
            organization_id: tenant_id.to_owned(),
            receipt_key,
            receipt,
            revision,
        })
    }

    async fn record_offboarding_progress(
        progress: &mut OffboardingProgress,
        stage: TenantOffboardingStage,
        affected_records: u64,
    ) -> Result<(), CoreError> {
        Self::record_offboarding_stage(
            &*progress.state_store,
            &progress.organization_id,
            &progress.receipt_key,
            &mut progress.receipt,
            &mut progress.revision,
            stage,
            affected_records,
        )
        .await
    }

    async fn pause_offboarding_admission(
        &self,
        progress: &mut OffboardingProgress,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<(), CoreError> {
        if progress.has_stage(TenantOffboardingStage::AdmissionPaused) {
            return Ok(());
        }
        let selector = AdmissionSelector::Organization {
            organization_id: progress.organization_id.clone(),
        };
        let current = self.runtime.read().await.admission_state(&selector).await?;
        let already_paused = current.is_paused();
        let expected_revision = current.revision();
        if !already_paused {
            self.runtime
                .write()
                .await
                .pause_admission_with_admin_identity(
                    selector,
                    "organization offboarding",
                    None,
                    Some(expected_revision),
                    claim,
                )
                .await?;
        }
        Self::record_offboarding_progress(
            progress,
            TenantOffboardingStage::AdmissionPaused,
            u64::from(!already_paused),
        )
        .await
    }

    async fn handle_running_offboarding_executions(
        &self,
        progress: &mut OffboardingProgress,
        preview_id: &str,
        running_policy: OffboardingRunningPolicy,
        wait_timeout_ms: Option<u64>,
        preview: &TenantOffboardingPreview,
        execution_store: &dyn ExecutionStore,
    ) -> Result<(), CoreError> {
        if progress.has_stage(TenantOffboardingStage::RunningExecutionsHandled) {
            return Ok(());
        }
        let current_counts = self.offboarding_counts(&progress.organization_id).await?;
        let mut expected_counts = preview.counts.clone();
        let mut observed_counts = current_counts;
        expected_counts.active_executions = 0;
        observed_counts.active_executions = 0;
        if expected_counts != observed_counts {
            return Err(CoreError::ExecutionConflict);
        }
        self.wait_for_organization_executions(
            &progress.organization_id,
            preview_id,
            running_policy,
            wait_timeout_ms,
            execution_store,
        )
        .await?;
        Self::record_offboarding_progress(
            progress,
            TenantOffboardingStage::RunningExecutionsHandled,
            preview.counts.active_executions,
        )
        .await
    }

    async fn export_offboarding_archives(
        &self,
        progress: &mut OffboardingProgress,
        archive_policy: OffboardingArchivePolicy,
        preview: &TenantOffboardingPreview,
        identity: &VerifiedIdentity,
        execution_store: &dyn ExecutionStore,
    ) -> Result<(), CoreError> {
        if progress.has_stage(TenantOffboardingStage::ArchivesHandled) {
            return Ok(());
        }
        if archive_policy == OffboardingArchivePolicy::Export {
            let archive_control =
                self.archive_control
                    .as_ref()
                    .ok_or_else(|| CoreError::AdapterNotConfigured {
                        adapter: "TenantArchiveControlPort".into(),
                    })?;
            let mut cursor: Option<ExecutionScanCursor> = None;
            loop {
                let page = execution_store
                    .list_execution_scan_page(
                        &NodeContext::new(),
                        cursor.as_ref(),
                        MAX_EXECUTION_SCAN_PAGE_SIZE,
                    )
                    .await?;
                for execution in page.executions {
                    if execution.metadata.scope.organization_id != progress.organization_id {
                        continue;
                    }
                    if !execution.status.is_terminal() {
                        return Err(CoreError::ExecutionConflict);
                    }
                    let context = Self::offboarding_execution_context(
                        &execution,
                        identity,
                        "organization-offboarding",
                    );
                    archive_control
                        .export_execution(&context, &execution.execution)
                        .await?;
                }
                cursor = Self::next_offboarding_cursor(cursor.as_ref(), page.next_cursor)?;
                if cursor.is_none() {
                    break;
                }
            }
        }
        Self::record_offboarding_progress(
            progress,
            TenantOffboardingStage::ArchivesHandled,
            if archive_policy == OffboardingArchivePolicy::Export {
                preview.counts.executions
            } else {
                0
            },
        )
        .await?;
        Ok(())
    }

    async fn remove_offboarding_registrations(
        &self,
        progress: &mut OffboardingProgress,
        preview: &TenantOffboardingPreview,
        execution_store: &dyn ExecutionStore,
    ) -> Result<(), CoreError> {
        if progress.has_stage(TenantOffboardingStage::RegistrationsRemoved) {
            return Ok(());
        }
        execution_store
            .remove_organization_registrations(&progress.organization_id)
            .await?;
        let count = preview
            .counts
            .workflows
            .saturating_add(preview.counts.entities)
            .saturating_add(preview.counts.source_bindings);
        Self::record_offboarding_progress(
            progress,
            TenantOffboardingStage::RegistrationsRemoved,
            count,
        )
        .await
    }

    async fn purge_offboarding_executions(
        &self,
        progress: &mut OffboardingProgress,
        preview_id: &str,
        preview: &TenantOffboardingPreview,
        identity: &VerifiedIdentity,
        execution_store: &dyn ExecutionStore,
    ) -> Result<(), CoreError> {
        if progress.has_stage(TenantOffboardingStage::ExecutionsPurged) {
            return Ok(());
        }
        let archive_control = self.archive_control.as_ref();
        let volatile_cleanup = self.runtime.read().await.read_handle().volatile_cleanup();
        let mut cursor: Option<ExecutionScanCursor> = None;
        loop {
            let page = execution_store
                .list_execution_scan_page(
                    &NodeContext::new(),
                    cursor.as_ref(),
                    MAX_EXECUTION_SCAN_PAGE_SIZE,
                )
                .await?;
            for execution in page.executions {
                if execution.metadata.scope.organization_id != progress.organization_id {
                    continue;
                }
                if !execution.status.is_terminal() {
                    return Err(CoreError::ExecutionConflict);
                }
                let context = Self::offboarding_execution_context(
                    &execution,
                    identity,
                    "organization-offboarding",
                );
                let archived = match archive_control {
                    Some(control) => control.has_archive(&context, &execution.execution).await?,
                    None => false,
                };
                if archived {
                    archive_control
                        .ok_or_else(|| CoreError::AdapterNotConfigured {
                            adapter: "TenantArchiveControlPort".into(),
                        })?
                        .purge_archived_execution(
                            &context,
                            &execution.execution,
                            &Self::offboarding_command_id(
                                preview_id,
                                "purge-archive",
                                &execution.execution,
                            ),
                        )
                        .await?;
                } else {
                    // An in-memory Host without an event sink never delivers its pending events, so
                    // only the coordinated cleanup can release them.
                    let report = match &volatile_cleanup {
                        Some(cleanup) => {
                            let scope = ControlScope {
                                organization: progress.organization_id.clone(),
                                namespace: execution.metadata.namespace.clone(),
                                environment: execution.metadata.environment.clone(),
                            };
                            cleanup
                                .cleanup_execution(&context, &scope, &execution.execution)
                                .await?
                                .purge
                        }
                        None => {
                            execution_store
                                .purge_execution(
                                    &context,
                                    &execution.execution,
                                    PurgeScope::Everything,
                                )
                                .await?
                        }
                    };
                    if !report.retained.is_empty() {
                        return Err(CoreError::ExecutionConflict);
                    }
                }
            }
            cursor = Self::next_offboarding_cursor(cursor.as_ref(), page.next_cursor)?;
            if cursor.is_none() {
                break;
            }
        }
        Self::record_offboarding_progress(
            progress,
            TenantOffboardingStage::ExecutionsPurged,
            preview.counts.executions,
        )
        .await
    }

    fn offboarding_execution_context(
        execution: &ExecutionView,
        identity: &VerifiedIdentity,
        invocation_id: &str,
    ) -> NodeContext {
        let mut metadata = execution.metadata.clone();
        metadata.principal = identity.principal.clone();
        NodeContext::new().with_execution(&execution.execution, invocation_id, &metadata)
    }

    fn next_offboarding_cursor(
        cursor: Option<&ExecutionScanCursor>,
        next_cursor: Option<ExecutionScanCursor>,
    ) -> Result<Option<ExecutionScanCursor>, CoreError> {
        if cursor == next_cursor.as_ref() && next_cursor.is_some() {
            return Err(CoreError::Store {
                reason: "organization execution scan did not advance".into(),
            });
        }
        Ok(next_cursor)
    }

    async fn remove_offboarding_schedules(
        &self,
        progress: &mut OffboardingProgress,
        preview: &TenantOffboardingPreview,
    ) -> Result<(), CoreError> {
        if progress.has_stage(TenantOffboardingStage::SchedulesRemoved) {
            return Ok(());
        }
        match &self.schedule_store {
            Some(store) => {
                store
                    .remove_organization_schedules(&progress.organization_id)
                    .await?
            }
            None if preview.counts.schedules == 0 => 0,
            None => {
                return Err(CoreError::AdapterNotConfigured {
                    adapter: "ScheduleStorePort.organization_offboarding".into(),
                });
            }
        };
        Self::record_offboarding_progress(
            progress,
            TenantOffboardingStage::SchedulesRemoved,
            preview.counts.schedules,
        )
        .await
    }

    async fn remove_offboarding_quota(
        &self,
        progress: &mut OffboardingProgress,
        preview: &TenantOffboardingPreview,
    ) -> Result<(), CoreError> {
        if progress.has_stage(TenantOffboardingStage::QuotasAndUsageRemoved) {
            return Ok(());
        }
        let flow_control = {
            self.runtime
                .read()
                .await
                .host()
                .ports()
                .flow_control
                .clone()
        };
        if let Some(flow_control) = flow_control {
            flow_control
                .remove_tenant_quota_and_usage(&NodeContext::new(), &progress.organization_id)
                .await?;
        } else if preview.counts.quota_configured {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "FlowControlStorePort.tenant_quotas".into(),
            });
        }
        Self::record_offboarding_progress(
            progress,
            TenantOffboardingStage::QuotasAndUsageRemoved,
            u64::from(preview.counts.quota_configured),
        )
        .await
    }

    async fn remove_offboarding_secret_allowlist(
        &self,
        progress: &mut OffboardingProgress,
        preview: &TenantOffboardingPreview,
    ) -> Result<(), CoreError> {
        if progress.has_stage(TenantOffboardingStage::SecretAllowlistRemoved) {
            return Ok(());
        }
        match &self.secret_allowlists {
            Some(control) => control.remove_organization(&progress.organization_id)?,
            None if !preview.counts.secret_allowlist_configured => false,
            None => {
                return Err(CoreError::AdapterNotConfigured {
                    adapter: "TenantSecretAllowlistControlPort".into(),
                });
            }
        };
        Self::record_offboarding_progress(
            progress,
            TenantOffboardingStage::SecretAllowlistRemoved,
            u64::from(preview.counts.secret_allowlist_configured),
        )
        .await
    }

    pub(super) fn offboarding_preview_digest(
        organization_id: &str,
        generated_at: chrono::DateTime<Utc>,
        expires_at: chrono::DateTime<Utc>,
        running_policy: OffboardingRunningPolicy,
        archive_policy: OffboardingArchivePolicy,
        counts: &TenantOffboardingCounts,
    ) -> Result<String, CoreError> {
        let bytes = serde_json::to_vec(&(
            organization_id,
            generated_at,
            expires_at,
            running_policy,
            archive_policy,
            counts,
        ))
        .map_err(|_| CoreError::InvalidCommand {
            reason: "offboarding preview is invalid".into(),
        })?;
        Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
    }
}
