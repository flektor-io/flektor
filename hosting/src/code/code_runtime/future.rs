/// Maximum number of nested durable futures permitted in a Code workflow.
pub const MAX_FUTURE_DEPTH: usize = 64;
/// Maximum number of sibling durable futures permitted in a Code workflow.
pub const MAX_FUTURE_FANOUT: usize = 256;
/// Stable error code returned when a Code future deadline elapses.
pub const DEADLINE_EXCEEDED: &str = "deadline_exceeded";
#[derive(Clone, Debug, PartialEq, Eq)]
/// Durable future tree and deadline metadata returned by Code operations.
pub struct CodeFuture {
    /// Completion tree that the worker can attach to or await.
    pub tree: DurableFuture,
    /// Deadlines associated with the future tree, in milliseconds.
    pub deadlines: Vec<u32>,
}
impl CodeFuture {
    /// Creates a future that completes when the specified command id is ready.
    pub fn completion(id: u32) -> Self {
        Self {
            tree: DurableFuture::Completion { id },
            deadlines: Vec::new(),
        }
    }
}
