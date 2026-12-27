use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use tokio::sync::{Mutex as AsyncMutex, Notify};

use crate::contracts::ports::{AdminCommandClaim, HostAdminStorePort};
use crate::domain::context::ProductScope;
use crate::domain::error::CoreError;
use crate::domain::runtime::{AdmissionPause, AdmissionSelector, AdmissionState};
use crate::domain::runtime::{AdmissionPauseEntry, AdmissionSnapshot};
use crate::domain::workflow::DEFAULT_BACKLOG_PAUSE_ADMISSION_AFTER_MS;
use crate::telemetry::Metrics;

pub(crate) const MAX_ADMISSION_SELECTORS: usize = 256;
const MAX_PAUSE_REASON_BYTES: usize = 256;

#[derive(Clone)]
pub(crate) struct AdmissionGate {
    inner: Arc<AdmissionGateInner>,
}

struct AdmissionGateInner {
    ledger: Mutex<AdmissionLedger>,
    backlog: Mutex<BacklogAdmissionState>,
    transition: AsyncMutex<()>,
    admin_store: Option<Arc<dyn HostAdminStorePort>>,
    restored: AtomicBool,
    active_starts: AtomicUsize,
    starts_changed: Notify,
}

/// One backlog observation as the admission gate reads it.
#[derive(Clone, Copy, Default)]
pub(crate) struct BacklogSample {
    pub(crate) outbox: &'static str,
    pub(crate) oldest_age_ms: Option<u64>,
    /// The age comes from the delayed-job fallback.
    pub(crate) from_delayed_job: bool,
    /// An outbox holds pending items of unknown age.
    pub(crate) unmeasured_outbox: bool,
    /// The delayed-job fallback holds work of unknown age.
    pub(crate) unmeasured_delayed_job: bool,
}

struct BacklogAdmissionState {
    from_delayed_job: bool,
    outbox: &'static str,
    oldest_age_ms: Option<u64>,
    pressure_active: bool,
    pause_admission_after_ms: u64,
}

impl Default for BacklogAdmissionState {
    fn default() -> Self {
        Self {
            from_delayed_job: false,
            outbox: "job",
            oldest_age_ms: None,
            pressure_active: false,
            pause_admission_after_ms: DEFAULT_BACKLOG_PAUSE_ADMISSION_AFTER_MS,
        }
    }
}

impl Default for AdmissionGateInner {
    fn default() -> Self {
        Self {
            ledger: Mutex::new(AdmissionLedger::default()),
            backlog: Mutex::new(BacklogAdmissionState::default()),
            transition: AsyncMutex::new(()),
            admin_store: None,
            restored: AtomicBool::new(true),
            active_starts: AtomicUsize::new(0),
            starts_changed: Notify::new(),
        }
    }
}

#[derive(Clone, Default)]
struct AdmissionLedger {
    revision: u64,
    host: Option<AdmissionPause>,
    tenants: BTreeMap<ProductScope, AdmissionPause>,
    organizations: BTreeMap<String, AdmissionPause>,
    workflows: BTreeMap<ProductScope, BTreeMap<String, AdmissionPause>>,
}

#[must_use]
pub(crate) struct AdmissionPermit {
    inner: Arc<AdmissionGateInner>,
}

impl AdmissionGate {
    pub(crate) fn with_store(admin_store: Option<Arc<dyn HostAdminStorePort>>) -> Self {
        Self {
            inner: Arc::new(AdmissionGateInner {
                ledger: Mutex::new(AdmissionLedger::default()),
                backlog: Mutex::new(BacklogAdmissionState::default()),
                transition: AsyncMutex::new(()),
                restored: AtomicBool::new(admin_store.is_none()),
                admin_store,
                active_starts: AtomicUsize::new(0),
                starts_changed: Notify::new(),
            }),
        }
    }

    async fn ensure_restored(&self) -> Result<(), CoreError> {
        if self.inner.restored.load(Ordering::Acquire) {
            return Ok(());
        }
        let Some(store) = &self.inner.admin_store else {
            self.inner.restored.store(true, Ordering::Release);
            return Ok(());
        };
        let _transition = self.inner.transition.lock().await;
        if self.inner.restored.load(Ordering::Acquire) {
            return Ok(());
        }
        let Some(snapshot) = store.load_admission_snapshot().await? else {
            self.inner.restored.store(true, Ordering::Release);
            return Ok(());
        };
        snapshot.validate()?;
        let mut ledger = self.lock_ledger()?;
        *ledger = AdmissionLedger::from_snapshot(snapshot);
        self.inner.restored.store(true, Ordering::Release);
        Ok(())
    }

    pub(crate) async fn admit(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        now: DateTime<Utc>,
    ) -> Result<AdmissionPermit, CoreError> {
        self.ensure_restored().await?;
        if self.has_expired_matching_pause(scope, workflow_id, now)? {
            self.expire_matching_durable(scope, workflow_id, now)
                .await?;
        }
        {
            let backlog = self.inner.backlog.lock().map_err(|_| CoreError::Message {
                message: "admission backlog state is unavailable".into(),
            })?;
            if backlog.pressure_active {
                Metrics::host_admission_rejection();
                return Err(CoreError::HostBacklogPressure {
                    outbox: backlog.outbox,
                    oldest_pending_age_ms: backlog.oldest_age_ms.unwrap_or_default(),
                    pause_admission_after_ms: backlog.pause_admission_after_ms,
                });
            }
        }
        let ledger = self.inner.ledger.lock().map_err(|_| CoreError::Message {
            message: "admission gate lock is poisoned".into(),
        })?;
        Self::record_metrics(&ledger, now);
        if let Some(pause) = ledger.matching_pause(scope, workflow_id) {
            Metrics::host_admission_rejection();
            let retry_after_ms = pause.expires_at.map(|expires_at| {
                expires_at
                    .signed_duration_since(now)
                    .num_milliseconds()
                    .max(0) as u64
            });
            return Err(CoreError::HostAdmissionPaused { retry_after_ms });
        }
        self.inner.active_starts.fetch_add(1, Ordering::AcqRel);
        Ok(AdmissionPermit {
            inner: Arc::clone(&self.inner),
        })
    }

    /// Applies one backlog observation and returns whether its age calls for a warning.
    ///
    /// Work of unknown age is no evidence of a drained backlog, so it keeps an earlier pause and
    /// its last measurement. It never starts one. A delayed job without an age keeps only a pause
    /// that a delayed job started: it says nothing about an outbox that has drained.
    pub(crate) fn observe_outbox_backlog(
        &self,
        sample: BacklogSample,
        warn_after_ms: u64,
        pause_after_ms: u64,
    ) -> Result<bool, CoreError> {
        let mut backlog = self.inner.backlog.lock().map_err(|_| CoreError::Message {
            message: "admission backlog state is unavailable".into(),
        })?;
        let oldest_age_ms = sample.oldest_age_ms;
        let warning = oldest_age_ms.is_some_and(|age| age >= warn_after_ms);
        let unmeasured =
            sample.unmeasured_outbox || (sample.unmeasured_delayed_job && backlog.from_delayed_job);
        if unmeasured && !warning && backlog.pressure_active {
            backlog.pause_admission_after_ms = pause_after_ms;
            Metrics::host_backlog_pressure(true);
            return Ok(false);
        }
        let pressure_active = oldest_age_ms.is_some_and(|age| {
            age >= pause_after_ms || (backlog.pressure_active && age >= warn_after_ms)
        });
        if oldest_age_ms.is_some() {
            backlog.outbox = sample.outbox;
        }
        backlog.from_delayed_job = sample.from_delayed_job;
        backlog.oldest_age_ms = oldest_age_ms;
        backlog.pressure_active = pressure_active;
        backlog.pause_admission_after_ms = pause_after_ms;
        Metrics::host_backlog_pressure(pressure_active);
        Ok(warning)
    }

    #[cfg(test)]
    pub(crate) async fn pause(
        &self,
        selector: AdmissionSelector,
        reason: String,
        max_duration: Option<Duration>,
        expected_revision: Option<u64>,
        now: DateTime<Utc>,
    ) -> Result<AdmissionState, CoreError> {
        self.pause_with_admin_command(selector, reason, max_duration, expected_revision, now, None)
            .await
    }

    pub(crate) async fn pause_with_admin_command(
        &self,
        selector: AdmissionSelector,
        reason: String,
        max_duration: Option<Duration>,
        expected_revision: Option<u64>,
        now: DateTime<Utc>,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<AdmissionState, CoreError> {
        self.ensure_restored().await?;
        selector.validate()?;
        Self::validate_reason(&reason)?;
        let expires_at = max_duration
            .map(ChronoDuration::from_std)
            .transpose()
            .map_err(|_| CoreError::InvalidCommand {
                reason: "admission duration is too large".into(),
            })?
            .map(|duration| {
                now.checked_add_signed(duration)
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "admission duration is too large".into(),
                    })
            })
            .transpose()?;
        let _transition = self.inner.transition.lock().await;
        let mut ledger = self.lock_ledger()?.clone();
        let previous_revision = ledger.revision;
        ledger.expire_all(now)?;
        Self::validate_revision(&ledger, expected_revision)?;
        if ledger.pause(&selector).is_none() {
            if ledger.entry_count() >= MAX_ADMISSION_SELECTORS {
                return Err(CoreError::InvalidCommand {
                    reason: "host admission selector limit reached".into(),
                });
            }
            ledger.advance_revision()?;
            let pause = AdmissionPause {
                reason,
                since: now,
                expires_at,
                revision: ledger.revision,
            };
            ledger.insert(selector.clone(), pause);
        }
        if ledger.revision != previous_revision || claim.is_some() {
            self.persist_snapshot(previous_revision, &ledger, claim)
                .await?;
            *self.lock_ledger()? = ledger.clone();
        }
        Self::record_metrics(&ledger, now);
        Ok(ledger.state(&selector))
    }

    #[cfg(test)]
    pub(crate) async fn resume(
        &self,
        selector: &AdmissionSelector,
        expected_revision: Option<u64>,
        now: DateTime<Utc>,
    ) -> Result<AdmissionState, CoreError> {
        self.resume_with_admin_command(selector, expected_revision, now, None)
            .await
    }

    pub(crate) async fn resume_with_admin_command(
        &self,
        selector: &AdmissionSelector,
        expected_revision: Option<u64>,
        now: DateTime<Utc>,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<AdmissionState, CoreError> {
        self.ensure_restored().await?;
        selector.validate()?;
        let _transition = self.inner.transition.lock().await;
        let mut ledger = self.lock_ledger()?.clone();
        let previous_revision = ledger.revision;
        ledger.expire_all(now)?;
        Self::validate_revision(&ledger, expected_revision)?;
        if ledger.pause(selector).is_some() {
            ledger.advance_revision()?;
            ledger.remove(selector);
        }
        if ledger.revision != previous_revision || claim.is_some() {
            self.persist_snapshot(previous_revision, &ledger, claim)
                .await?;
            *self.lock_ledger()? = ledger.clone();
        }
        Self::record_metrics(&ledger, now);
        Ok(AdmissionState::Open {
            revision: ledger.revision,
        })
    }

    pub(crate) async fn state(
        &self,
        selector: &AdmissionSelector,
        now: DateTime<Utc>,
    ) -> Result<AdmissionState, CoreError> {
        self.ensure_restored().await?;
        selector.validate()?;
        if self.has_expired_pause(now)? {
            self.expire_all_durable(now).await?;
        }
        let ledger = self.lock_ledger()?;
        Self::record_metrics(&ledger, now);
        Ok(ledger.state(selector))
    }

    pub(crate) async fn has_paused_selectors(&self, now: DateTime<Utc>) -> Result<bool, CoreError> {
        self.ensure_restored().await?;
        if self.has_expired_pause(now)? {
            self.expire_all_durable(now).await?;
        }
        let ledger = self.lock_ledger()?;
        Self::record_metrics(&ledger, now);
        Ok(ledger.entry_count() > 0)
    }

    fn has_expired_matching_pause(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, CoreError> {
        let ledger = self.lock_ledger()?;
        Ok(ledger.has_expired_matching(scope, workflow_id, now))
    }

    fn has_expired_pause(&self, now: DateTime<Utc>) -> Result<bool, CoreError> {
        let ledger = self.lock_ledger()?;
        Ok(ledger.has_expired(now))
    }

    async fn expire_matching_durable(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let _transition = self.inner.transition.lock().await;
        let mut ledger = self.lock_ledger()?.clone();
        let previous_revision = ledger.revision;
        ledger.expire_matching(scope, workflow_id, now)?;
        if ledger.revision != previous_revision {
            self.persist_snapshot(previous_revision, &ledger, None)
                .await?;
            *self.lock_ledger()? = ledger.clone();
        }
        Self::record_metrics(&ledger, now);
        Ok(())
    }

    async fn expire_all_durable(&self, now: DateTime<Utc>) -> Result<(), CoreError> {
        let _transition = self.inner.transition.lock().await;
        let mut ledger = self.lock_ledger()?.clone();
        let previous_revision = ledger.revision;
        ledger.expire_all(now)?;
        if ledger.revision != previous_revision {
            self.persist_snapshot(previous_revision, &ledger, None)
                .await?;
            *self.lock_ledger()? = ledger.clone();
        }
        Self::record_metrics(&ledger, now);
        Ok(())
    }

    async fn persist_snapshot(
        &self,
        expected_revision: u64,
        ledger: &AdmissionLedger,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<(), CoreError> {
        let Some(store) = &self.inner.admin_store else {
            return if claim.is_some() {
                Err(CoreError::AdapterNotConfigured {
                    adapter: "HostAdminStorePort.atomic_admin_admission".into(),
                })
            } else {
                Ok(())
            };
        };
        let snapshot = ledger.snapshot();
        snapshot.validate()?;
        match claim {
            Some(claim) => {
                store
                    .compare_and_set_admin_admission_snapshot(expected_revision, &snapshot, claim)
                    .await
            }
            None => {
                store
                    .compare_and_set_admission_snapshot(expected_revision, &snapshot)
                    .await
            }
        }
    }

    pub(crate) async fn wait_for_admitted_starts(&self) {
        loop {
            let changed = self.inner.starts_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.inner.active_starts.load(Ordering::Acquire) == 0 {
                return;
            }
            changed.await;
        }
    }

    fn lock_ledger(&self) -> Result<MutexGuard<'_, AdmissionLedger>, CoreError> {
        self.inner.ledger.lock().map_err(|_| CoreError::Message {
            message: "admission gate lock is poisoned".into(),
        })
    }

    fn validate_revision(
        ledger: &AdmissionLedger,
        expected_revision: Option<u64>,
    ) -> Result<(), CoreError> {
        if let Some(expected_revision) = expected_revision
            && expected_revision != ledger.revision
        {
            return Err(CoreError::AdminRevisionConflict {
                expected: expected_revision,
                actual: ledger.revision,
            });
        }
        Ok(())
    }

    fn validate_reason(reason: &str) -> Result<(), CoreError> {
        if reason.trim().is_empty()
            || reason.len() > MAX_PAUSE_REASON_BYTES
            || reason.chars().any(char::is_control)
        {
            return Err(CoreError::InvalidCommand {
                reason: "admission pause reason is invalid".into(),
            });
        }
        Ok(())
    }

    fn record_metrics(ledger: &AdmissionLedger, now: DateTime<Utc>) {
        let age_seconds = ledger.oldest_pause_since().map_or(0.0, |since| {
            now.signed_duration_since(since).num_milliseconds().max(0) as f64 / 1_000.0
        });
        Metrics::host_admission_state(ledger.entry_count() == 0);
        Metrics::host_admission_paused_seconds(age_seconds);
    }
}

impl Default for AdmissionGate {
    fn default() -> Self {
        Self {
            inner: Arc::new(AdmissionGateInner::default()),
        }
    }
}

impl AdmissionLedger {
    fn from_snapshot(snapshot: AdmissionSnapshot) -> Self {
        let mut ledger = Self {
            revision: snapshot.revision,
            ..Self::default()
        };
        for entry in snapshot.pauses {
            ledger.insert(entry.selector, entry.pause);
        }
        ledger
    }

    fn snapshot(&self) -> AdmissionSnapshot {
        let mut pauses = BTreeMap::new();
        if let Some(pause) = &self.host {
            pauses.insert(AdmissionSelector::Host, pause.clone());
        }
        pauses.extend(
            self.tenants
                .iter()
                .map(|(scope, pause)| (AdmissionSelector::Tenant(scope.clone()), pause.clone())),
        );
        pauses.extend(self.organizations.iter().map(|(organization_id, pause)| {
            (
                AdmissionSelector::Organization {
                    organization_id: organization_id.clone(),
                },
                pause.clone(),
            )
        }));
        pauses.extend(self.workflows.iter().flat_map(|(scope, workflows)| {
            workflows.iter().map(|(workflow_id, pause)| {
                (
                    AdmissionSelector::Workflow {
                        scope: scope.clone(),
                        workflow_id: workflow_id.clone(),
                    },
                    pause.clone(),
                )
            })
        }));
        AdmissionSnapshot {
            revision: self.revision,
            pauses: pauses
                .into_iter()
                .map(|(selector, pause)| AdmissionPauseEntry { selector, pause })
                .collect(),
        }
    }

    fn oldest_pause_since(&self) -> Option<DateTime<Utc>> {
        self.host
            .iter()
            .chain(self.tenants.values())
            .chain(self.organizations.values())
            .chain(self.workflows.values().flat_map(BTreeMap::values))
            .map(|pause| pause.since)
            .min()
    }

    fn pause(&self, selector: &AdmissionSelector) -> Option<&AdmissionPause> {
        match selector {
            AdmissionSelector::Host => self.host.as_ref(),
            AdmissionSelector::Tenant(scope) => self.tenants.get(scope),
            AdmissionSelector::Organization { organization_id } => {
                self.organizations.get(organization_id)
            }
            AdmissionSelector::Workflow { scope, workflow_id } => self
                .workflows
                .get(scope)
                .and_then(|workflows| workflows.get(workflow_id)),
        }
    }

    fn matching_pause(&self, scope: &ProductScope, workflow_id: &str) -> Option<&AdmissionPause> {
        self.workflows
            .get(scope)
            .and_then(|workflows| workflows.get(workflow_id))
            .or_else(|| self.tenants.get(scope))
            .or_else(|| self.organizations.get(&scope.organization_id))
            .or(self.host.as_ref())
    }

    fn state(&self, selector: &AdmissionSelector) -> AdmissionState {
        let Some(mut pause) = self.pause(selector).cloned() else {
            return AdmissionState::Open {
                revision: self.revision,
            };
        };
        pause.revision = self.revision;
        AdmissionState::Paused { pause }
    }

    fn insert(&mut self, selector: AdmissionSelector, pause: AdmissionPause) {
        match selector {
            AdmissionSelector::Host => self.host = Some(pause),
            AdmissionSelector::Tenant(scope) => {
                self.tenants.insert(scope, pause);
            }
            AdmissionSelector::Organization { organization_id } => {
                self.organizations.insert(organization_id, pause);
            }
            AdmissionSelector::Workflow { scope, workflow_id } => {
                self.workflows
                    .entry(scope)
                    .or_default()
                    .insert(workflow_id, pause);
            }
        }
    }

    fn remove(&mut self, selector: &AdmissionSelector) -> Option<AdmissionPause> {
        match selector {
            AdmissionSelector::Host => self.host.take(),
            AdmissionSelector::Tenant(scope) => self.tenants.remove(scope),
            AdmissionSelector::Organization { organization_id } => {
                self.organizations.remove(organization_id)
            }
            AdmissionSelector::Workflow { scope, workflow_id } => {
                let workflows = self.workflows.get_mut(scope)?;
                let removed = workflows.remove(workflow_id);
                if workflows.is_empty() {
                    self.workflows.remove(scope);
                }
                removed
            }
        }
    }

    fn entry_count(&self) -> usize {
        usize::from(self.host.is_some())
            + self.tenants.len()
            + self.organizations.len()
            + self.workflows.values().map(BTreeMap::len).sum::<usize>()
    }

    fn has_expired_matching(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        now: DateTime<Utc>,
    ) -> bool {
        let workflow = self
            .workflows
            .get(scope)
            .and_then(|workflows| workflows.get(workflow_id));
        let tenant = self.tenants.get(scope);
        let organization = self.organizations.get(&scope.organization_id);
        [workflow, tenant, organization, self.host.as_ref()]
            .into_iter()
            .flatten()
            .any(|pause| pause.expires_at.is_some_and(|expires| expires <= now))
    }

    fn has_expired(&self, now: DateTime<Utc>) -> bool {
        self.host
            .iter()
            .chain(self.tenants.values())
            .chain(self.organizations.values())
            .chain(self.workflows.values().flat_map(BTreeMap::values))
            .any(|pause| pause.expires_at.is_some_and(|expires| expires <= now))
    }

    fn expire_matching(
        &mut self,
        scope: &ProductScope,
        workflow_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let workflow_revision = self
            .workflows
            .get(scope)
            .and_then(|workflows| workflows.get(workflow_id))
            .filter(|pause| pause.expires_at.is_some_and(|expires| expires <= now))
            .map(|pause| pause.revision);
        let tenant_revision = self
            .tenants
            .get(scope)
            .filter(|pause| pause.expires_at.is_some_and(|expires| expires <= now))
            .map(|pause| pause.revision);
        let organization_revision = self
            .organizations
            .get(&scope.organization_id)
            .filter(|pause| pause.expires_at.is_some_and(|expires| expires <= now))
            .map(|pause| pause.revision);
        let host_revision = self
            .host
            .as_ref()
            .filter(|pause| pause.expires_at.is_some_and(|expires| expires <= now))
            .map(|pause| pause.revision);
        self.advance_revisions(
            usize::from(workflow_revision.is_some())
                + usize::from(tenant_revision.is_some())
                + usize::from(organization_revision.is_some())
                + usize::from(host_revision.is_some()),
        )?;
        if let Some(revision) = workflow_revision {
            self.remove(&AdmissionSelector::Workflow {
                scope: scope.clone(),
                workflow_id: workflow_id.into(),
            });
            tracing::info!(
                event = "host_admission_transition",
                action = "expired",
                selector_kind = "workflow",
                revision
            );
        }
        if let Some(revision) = tenant_revision {
            self.tenants.remove(scope);
            tracing::info!(
                event = "host_admission_transition",
                action = "expired",
                selector_kind = "tenant",
                revision
            );
        }
        if let Some(revision) = organization_revision {
            self.organizations.remove(&scope.organization_id);
            tracing::info!(
                event = "host_admission_transition",
                action = "expired",
                selector_kind = "tenant",
                revision
            );
        }
        if let Some(revision) = host_revision {
            self.host = None;
            tracing::info!(
                event = "host_admission_transition",
                action = "expired",
                selector_kind = "host",
                revision
            );
        }
        Ok(())
    }

    fn expire_all(&mut self, now: DateTime<Utc>) -> Result<(), CoreError> {
        let mut expired = Vec::new();
        if self
            .host
            .as_ref()
            .is_some_and(|pause| pause.expires_at.is_some_and(|expires| expires <= now))
        {
            expired.push(AdmissionSelector::Host);
        }
        expired.extend(
            self.tenants
                .iter()
                .filter(|(_, pause)| pause.expires_at.is_some_and(|expires| expires <= now))
                .map(|(scope, _)| AdmissionSelector::Tenant(scope.clone())),
        );
        expired.extend(
            self.organizations
                .iter()
                .filter(|(_, pause)| pause.expires_at.is_some_and(|expires| expires <= now))
                .map(|(organization_id, _)| AdmissionSelector::Organization {
                    organization_id: organization_id.clone(),
                }),
        );
        expired.extend(self.workflows.iter().flat_map(|(scope, workflows)| {
            workflows
                .iter()
                .filter(|(_, pause)| pause.expires_at.is_some_and(|expires| expires <= now))
                .map(|(workflow_id, _)| AdmissionSelector::Workflow {
                    scope: scope.clone(),
                    workflow_id: workflow_id.clone(),
                })
        }));
        self.advance_revisions(expired.len())?;
        for selector in expired {
            let revision = self.pause(&selector).map_or(0, |pause| pause.revision);
            self.remove(&selector);
            tracing::info!(
                event = "host_admission_transition",
                action = "expired",
                selector_kind = selector.kind(),
                revision
            );
        }
        Ok(())
    }

    fn advance_revisions(&mut self, count: usize) -> Result<(), CoreError> {
        let increment = u64::try_from(count).map_err(|_| CoreError::InvalidCommand {
            reason: "host admission revision exhausted".into(),
        })?;
        self.revision = self
            .revision
            .checked_add(increment)
            .ok_or(CoreError::InvalidCommand {
                reason: "host admission revision exhausted".into(),
            })?;
        Ok(())
    }

    fn advance_revision(&mut self) -> Result<(), CoreError> {
        self.advance_revisions(1)
    }
}

impl Drop for AdmissionPermit {
    fn drop(&mut self) {
        if self.inner.active_starts.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.inner.starts_changed.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests;
