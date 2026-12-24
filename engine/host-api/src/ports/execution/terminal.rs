use sha2::{Digest, Sha256};

use crate::domain::context::ExecutionRef;

/// Identifies one execution in a wake-up hint without exposing its execution or run id.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TerminalWakeId(String);

impl TerminalWakeId {
    const HEX_LENGTH: usize = 64;

    /// Derives the identifier that every process computes for `execution`.
    pub fn for_execution(execution: &ExecutionRef) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"flektor.terminal-wake.v1\0");
        digest.update(execution.execution_id.as_bytes());
        digest.update(b"\0");
        digest.update(execution.run_id.as_bytes());
        Self(hex::encode(digest.finalize()))
    }

    /// Reads an identifier received from another process. Any other text is not a wake-up.
    pub fn parse(text: &str) -> Option<Self> {
        (text.len() == Self::HEX_LENGTH
            && text
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')))
        .then(|| Self(text.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A hint from a store that shares executions between processes.
///
/// Hints can be lost, repeated, or late. A receiver must read the execution to learn its state.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TerminalWakeup {
    /// Hints arrive from now on. Hints sent earlier may be missing.
    Connected,
    /// Hints stopped arriving.
    Disconnected,
    /// The execution probably reached a terminal status.
    Terminal(TerminalWakeId),
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use crate::ports::execution::terminal::TerminalWakeId;

    #[test]
    fn wake_ids_are_stable_distinct_and_opaque() {
        // Arrange
        let execution = ExecutionRef::new("order-secret", "run-0").expect("execution");
        let other_run = ExecutionRef::new("order-secret", "run-1").expect("execution");

        // Act
        let id = TerminalWakeId::for_execution(&execution);

        // Assert
        assert_eq!(id, TerminalWakeId::for_execution(&execution));
        assert_ne!(id, TerminalWakeId::for_execution(&other_run));
        assert_eq!(TerminalWakeId::parse(id.as_str()), Some(id.clone()));
        assert!(!id.as_str().contains("order"));
        assert_eq!(TerminalWakeId::parse("probe"), None);
        assert_eq!(TerminalWakeId::parse(&"Z".repeat(64)), None);
    }
}
