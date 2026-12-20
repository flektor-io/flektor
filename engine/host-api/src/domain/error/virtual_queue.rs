use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
/// Reason a virtual queue item cannot transition to another state.
pub enum VirtualQueueTransitionReason {
    /// An item that has finished cannot be transitioned again.
    #[error("finished queue items cannot transition")]
    FinishedItem,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
/// Failure while reading or transitioning a virtual queue item.
pub enum VirtualQueueError {
    /// The requested item does not exist.
    #[error("virtual queue item not found: <redacted>")]
    ItemNotFound {
        /// Identifier of the queue item that was not found.
        item_id: String,
    },
    /// The requested state transition is invalid.
    #[error("invalid virtual queue transition: <redacted>")]
    InvalidTransition(VirtualQueueTransitionReason),
    /// The queue is paused and does not accept the requested operation.
    #[error("virtual queue is paused")]
    Paused,
}
