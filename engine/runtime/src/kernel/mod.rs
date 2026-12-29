//! Transaction and execution-kernel abstractions for workflow processing.
//!
//! Kernel APIs make write ordering, fencing, and backend capabilities explicit
//! while keeping storage implementations behind contract ports.

pub mod complete;
pub mod driver;
pub mod lifecycle;
pub mod saga;
pub mod start;
pub mod suspend;

mod engine;
#[cfg(test)]
mod tests;

pub use driver::{Txn, TxnMutation, TxnOutcome, WriteMode};
pub(crate) use engine::{Backend, engine_start_options};
pub use engine::{
    ControlCommand, DurableOptions, ExecutionKernel, ExecutionResult, InProcessOptions,
    KernelContext, KernelError, Signal, StartOptions, WakeReason,
};
