use std::time::Duration;

use crate::contracts::ports::AdminCommandClaim;
use crate::domain::error::CoreError;
use crate::domain::runtime::{AdmissionSelector, AdmissionState};

use super::Orchestrator;

impl Orchestrator {
    /// Pauses starts for the selected Host scope and waits for already admitted starts to persist.
    pub async fn pause_admission(
        &self,
        selector: AdmissionSelector,
        reason: &str,
        max_duration: Option<Duration>,
        expected_revision: Option<u64>,
    ) -> Result<AdmissionState, CoreError> {
        let state = self
            .set_admission_pause(selector, reason, max_duration, expected_revision)
            .await?;
        self.wait_for_admitted_starts().await;
        Ok(state)
    }

    /// Closes admission before the caller applies its own deadline to draining.
    pub async fn set_admission_pause(
        &self,
        selector: AdmissionSelector,
        reason: &str,
        max_duration: Option<Duration>,
        expected_revision: Option<u64>,
    ) -> Result<AdmissionState, CoreError> {
        self.set_admission_pause_for_admin(selector, reason, max_duration, expected_revision, None)
            .await
    }

    pub async fn set_admission_pause_for_admin(
        &self,
        selector: AdmissionSelector,
        reason: &str,
        max_duration: Option<Duration>,
        expected_revision: Option<u64>,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<AdmissionState, CoreError> {
        let gate = self.engine.admission_gate();
        gate.pause_with_admin_command(
            selector,
            reason.into(),
            max_duration,
            expected_revision,
            self.engine.now(),
            claim,
        )
        .await
    }

    pub async fn wait_for_admitted_starts(&self) {
        self.engine
            .admission_gate()
            .wait_for_admitted_starts()
            .await;
    }

    /// Resumes starts for the selected Host scope.
    pub async fn resume_admission(
        &self,
        selector: &AdmissionSelector,
        expected_revision: Option<u64>,
    ) -> Result<AdmissionState, CoreError> {
        self.resume_admission_for_admin(selector, expected_revision, None)
            .await
    }

    pub async fn resume_admission_for_admin(
        &self,
        selector: &AdmissionSelector,
        expected_revision: Option<u64>,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<AdmissionState, CoreError> {
        let gate = self.engine.admission_gate();
        gate.resume_with_admin_command(selector, expected_revision, self.engine.now(), claim)
            .await
    }

    /// Reads the current state for one Host admission selector.
    pub async fn admission_state(
        &self,
        selector: &AdmissionSelector,
    ) -> Result<AdmissionState, CoreError> {
        self.engine
            .admission_gate()
            .state(selector, self.engine.now())
            .await
    }

    /// Returns whether any Host, tenant, or workflow selector is paused.
    pub async fn has_paused_admission(&self) -> Result<bool, CoreError> {
        self.engine
            .admission_gate()
            .has_paused_selectors(self.engine.now())
            .await
    }
}
