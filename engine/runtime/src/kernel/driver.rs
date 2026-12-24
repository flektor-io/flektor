use crate::domain::state::StateMutation;
use crate::domain::state::{ExecutionView, Job};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Selects the durable write protocol for a transaction.
///
/// # Invariants
///
/// `SaveAndEnqueue` and `CompareAndSwap` require execution fencing. Lifecycle
/// writes use their dedicated coordination rules and do not request the
/// ordinary execution fence.
///
/// # Examples
///
/// ```
/// use flektor_runtime::execution::WriteMode;
///
/// assert!(WriteMode::CompareAndSwap.requires_fencing());
/// assert!(!WriteMode::Lifecycle.requires_fencing());
/// ```
pub enum WriteMode {
    SaveAndEnqueue,
    CompareAndSwap,
    Lifecycle,
}

impl WriteMode {
    /// Returns the stable diagnostic label for this write protocol.
    pub const fn label(self) -> &'static str {
        match self {
            WriteMode::SaveAndEnqueue => "save-and-enqueue",
            WriteMode::CompareAndSwap => "compare-and-swap",
            WriteMode::Lifecycle => "lifecycle",
        }
    }

    /// Reports whether a transaction must validate the current execution fence.
    pub const fn requires_fencing(self) -> bool {
        !matches!(self, WriteMode::Lifecycle)
    }
}

pub struct TxnMutation<T> {
    pub expected_revision: i64,
    pub snapshot: ExecutionView,
    pub jobs: Vec<Job>,
    pub write: WriteMode,
    pub state_mutation: Option<StateMutation>,
    pub value: T,
}

pub enum TxnOutcome<T> {
    Commit(Box<TxnMutation<T>>),
    Noop {
        snapshot: Box<ExecutionView>,
        value: T,
    },
}

impl<T> TxnOutcome<T> {
    pub fn commit(mutation: TxnMutation<T>) -> Self {
        Self::Commit(Box::new(mutation))
    }

    pub(crate) fn noop(snapshot: ExecutionView, value: T) -> Self {
        Self::Noop {
            snapshot: Box::new(snapshot),
            value,
        }
    }
}

impl TxnOutcome<()> {
    /// Saves `snapshot` over the revision it was derived from and enqueues `jobs` with it.
    pub(crate) fn enqueue(expected_revision: i64, snapshot: ExecutionView, jobs: Vec<Job>) -> Self {
        Self::commit(TxnMutation {
            expected_revision,
            snapshot,
            jobs,
            write: WriteMode::SaveAndEnqueue,
            state_mutation: None,
            value: (),
        })
    }
}

pub struct Txn<T> {
    pub snapshot: ExecutionView,
    pub value: T,
    pub committed: bool,
}
