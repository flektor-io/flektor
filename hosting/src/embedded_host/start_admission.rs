//! Process-local admission bound for newly started stateless executions.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::domain::error::CoreError;

#[derive(Default)]
pub(super) struct StatelessStartAdmission {
    active: AtomicUsize,
}

pub(super) struct StatelessStartLease {
    active: Arc<StatelessStartAdmission>,
}

impl StatelessStartAdmission {
    pub(super) fn reserve(
        self: &Arc<Self>,
        limit: usize,
    ) -> Result<StatelessStartLease, CoreError> {
        let mut current = self.active.load(Ordering::Acquire);
        loop {
            if current >= limit {
                return Err(CoreError::HostExecutionAdmissionFull {
                    current_count: current,
                    limit,
                });
            }
            match self.active.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(StatelessStartLease {
                        active: Arc::clone(self),
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }
}

impl Drop for StatelessStartLease {
    fn drop(&mut self) {
        let previous = self.active.active.fetch_sub(1, Ordering::Release);
        debug_assert!(previous > 0, "stateless start admission lease underflow");
    }
}

#[cfg(test)]
mod tests {
    use super::StatelessStartAdmission;
    use crate::domain::error::CoreError;
    use std::sync::Arc;

    #[test]
    fn start_capacity_is_released_when_a_terminal_lease_drops() {
        let admission = Arc::new(StatelessStartAdmission::default());
        let first = admission.reserve(1).expect("first start is admitted");
        assert!(matches!(
            admission.reserve(1),
            Err(CoreError::HostExecutionAdmissionFull {
                current_count: 1,
                limit: 1
            })
        ));

        drop(first);

        let next = admission
            .reserve(1)
            .expect("terminal lease released capacity");
        drop(next);
    }
}
