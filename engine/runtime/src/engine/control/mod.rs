use crate::engine::{ExecutionView, TxnOutcome};

mod commands;
pub(crate) mod stream;
pub(crate) use commands::{control_wake_for, prepare_cancelled_try_job};

pub(super) fn no_op_transition(current: ExecutionView) -> TxnOutcome<()> {
    TxnOutcome::Noop {
        snapshot: Box::new(current),
        value: (),
    }
}
