use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::domain::error::CoreError;

#[derive(Default)]
pub(super) struct MessageAdmission {
    counts: Mutex<AdmissionCounts>,
}

#[derive(Default)]
struct AdmissionCounts {
    scopes: BTreeMap<String, usize>,
    executions: BTreeMap<ExecutionAdmissionKey, usize>,
}

impl MessageAdmission {
    pub(super) fn try_acquire(
        &self,
        scope: &str,
        execution_id: &str,
        run_id: &str,
        scope_limit: u64,
        execution_limit: u64,
    ) -> Result<MessageAdmissionPermit<'_>, CoreError> {
        let mut counts = self.lock_counts();
        let scope_key = scope.to_owned();
        let execution_key = ExecutionAdmissionKey::new(scope, execution_id, run_id);
        let scope_count = counts.scopes.get(scope).copied().unwrap_or_default();
        let execution_count = counts
            .executions
            .get(&execution_key)
            .copied()
            .unwrap_or_default();

        if execution_count >= usize::try_from(execution_limit).unwrap_or(usize::MAX) {
            return Err(CoreError::MessageInflightLimitExceeded {
                limit: execution_limit,
            });
        }
        if scope_count >= usize::try_from(scope_limit).unwrap_or(usize::MAX) {
            return Err(CoreError::MessageInflightLimitExceeded { limit: scope_limit });
        }

        *counts.scopes.entry(scope_key.clone()).or_default() += 1;
        *counts.executions.entry(execution_key.clone()).or_default() += 1;
        drop(counts);

        Ok(MessageAdmissionPermit {
            admission: self,
            scope: scope_key,
            execution: execution_key,
        })
    }

    fn release(&self, scope: &str, execution: &ExecutionAdmissionKey) {
        self.lock_counts().release(scope, execution);
    }

    fn lock_counts(&self) -> MutexGuard<'_, AdmissionCounts> {
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ExecutionAdmissionKey {
    scope: String,
    execution_id: String,
    run_id: String,
}

impl ExecutionAdmissionKey {
    fn new(scope: &str, execution_id: &str, run_id: &str) -> Self {
        Self {
            scope: scope.to_owned(),
            execution_id: execution_id.to_owned(),
            run_id: run_id.to_owned(),
        }
    }
}

impl AdmissionCounts {
    fn release(&mut self, scope: &str, execution: &ExecutionAdmissionKey) {
        Self::decrement(&mut self.executions, execution);
        if let Some(count) = self.scopes.get_mut(scope) {
            *count -= 1;
            if *count == 0 {
                self.scopes.remove(scope);
            }
        }
    }

    fn decrement<K: Ord>(counts: &mut BTreeMap<K, usize>, key: &K) {
        if let Some(count) = counts.get_mut(key) {
            *count -= 1;
            if *count == 0 {
                counts.remove(key);
            }
        }
    }
}

#[must_use]
pub(super) struct MessageAdmissionPermit<'a> {
    admission: &'a MessageAdmission,
    scope: String,
    execution: ExecutionAdmissionKey,
}

impl Drop for MessageAdmissionPermit<'_> {
    fn drop(&mut self) {
        self.admission.release(&self.scope, &self.execution);
    }
}

#[cfg(test)]
mod tests {
    use super::MessageAdmission;
    use crate::domain::error::CoreError;

    #[test]
    fn scope_and_workflow_limits_are_enforced_and_released() {
        // Arrange
        let admission = MessageAdmission::default();
        let first = admission
            .try_acquire("scope", "execution", "run-1", 2, 1)
            .expect("first permit");

        // Act
        let execution_limit = admission.try_acquire("scope", "execution", "run-1", 2, 1);
        let other_execution = admission.try_acquire("scope", "execution", "run-2", 2, 1);
        drop(first);
        let released = admission.try_acquire("scope", "execution", "run-1", 2, 1);

        // Assert
        assert!(matches!(
            execution_limit,
            Err(CoreError::MessageInflightLimitExceeded { limit: 1 })
        ));
        assert!(other_execution.is_ok());
        assert!(released.is_ok());
    }

    #[test]
    fn scope_limit_counts_messages_across_executions() {
        // Arrange
        let admission = MessageAdmission::default();
        let first = admission
            .try_acquire("scope", "execution-a", "run-1", 1, 2)
            .expect("first permit");

        // Act
        let second = admission.try_acquire("scope", "execution-b", "run-1", 1, 2);

        // Assert
        assert!(matches!(
            second,
            Err(CoreError::MessageInflightLimitExceeded { limit: 1 })
        ));
        drop(first);
    }

    #[test]
    fn execution_limit_is_scoped_to_a_single_run() {
        // Arrange
        let admission = MessageAdmission::default();
        let first_run = admission
            .try_acquire("scope", "workflow", "run-1", 2, 1)
            .expect("first run permit");

        // Act
        let second_run = admission.try_acquire("scope", "workflow", "run-2", 2, 1);

        // Assert
        assert!(second_run.is_ok());
        drop(first_run);
    }
}
