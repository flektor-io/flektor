use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::telemetry::Metrics;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListenerKind {
    Engine,
    Control,
    Admin,
    Worker,
    Ingress,
}

impl ListenerKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Engine => "engine",
            Self::Control => "control",
            Self::Admin => "admin",
            Self::Worker => "worker",
            Self::Ingress => "ingress",
        }
    }
}

#[derive(Clone)]
pub struct ListenerConnectionBudget {
    kind: ListenerKind,
    maximum: usize,
    current: Arc<AtomicUsize>,
}

impl ListenerConnectionBudget {
    #[must_use]
    pub fn new(kind: ListenerKind, maximum: usize) -> Self {
        Self {
            kind,
            maximum,
            current: Arc::new(AtomicUsize::new(0)),
        }
    }

    #[must_use]
    pub fn current(&self) -> usize {
        self.current.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn maximum(&self) -> usize {
        self.maximum
    }

    #[must_use]
    pub fn kind(&self) -> ListenerKind {
        self.kind
    }

    pub(crate) fn shares_budget(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.current, &other.current)
    }

    pub fn try_acquire(&self) -> Option<ListenerConnectionPermit> {
        let mut current = self.current.load(Ordering::Acquire);
        loop {
            if current >= self.maximum {
                Metrics::listener_connection_rejected(self.kind.as_str());
                return None;
            }
            match self.current.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    Metrics::listener_connections_current(self.kind.as_str(), current + 1);
                    return Some(ListenerConnectionPermit {
                        kind: self.kind,
                        current: Arc::clone(&self.current),
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }
}

pub struct ListenerConnectionPermit {
    kind: ListenerKind,
    current: Arc<AtomicUsize>,
}

impl Drop for ListenerConnectionPermit {
    fn drop(&mut self) {
        let previous = self.current.fetch_sub(1, Ordering::AcqRel);
        Metrics::listener_connections_current(self.kind.as_str(), previous.saturating_sub(1));
    }
}

#[cfg(test)]
mod tests {
    use super::{ListenerConnectionBudget, ListenerKind};

    #[test]
    fn listener_budget_rejects_over_capacity_and_releases_after_close() {
        // Arrange
        let budget = ListenerConnectionBudget::new(ListenerKind::Engine, 2);
        let first = budget.try_acquire().expect("first connection");
        let second = budget.try_acquire().expect("second connection");

        // Act
        let rejected = budget.try_acquire();
        drop(first);
        let replacement = budget.try_acquire();

        // Assert
        assert!(rejected.is_none());
        assert_eq!(budget.current(), 2);
        assert!(replacement.is_some());
        drop((second, replacement));
        assert_eq!(budget.current(), 0);
    }
}
