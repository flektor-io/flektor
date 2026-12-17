use std::collections::BTreeMap;
use std::sync::Mutex;

use crate::semantic::kernel::implementation::{
    CommandEnvelope, Decision, FactEnvelope, JournalSlice,
};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ExecutionJournalError {
    #[error("execution journal sequence conflict")]
    SequenceConflict,
    #[error("execution journal lock is poisoned")]
    LockPoisoned,
    #[error("execution journal operation failed: <redacted>")]
    Backend(String),
}

impl From<String> for ExecutionJournalError {
    fn from(message: String) -> Self {
        Self::Backend(message)
    }
}

impl From<&str> for ExecutionJournalError {
    fn from(message: &str) -> Self {
        Self::Backend(message.to_owned())
    }
}

pub trait ExecutionJournal: Send + Sync {
    fn load(&self, execution_id: &str) -> Result<JournalSlice, ExecutionJournalError>;
    fn command_result(
        &self,
        execution_id: &str,
        command_id: &str,
    ) -> Result<Option<AppendResult>, ExecutionJournalError>;
    fn append(
        &self,
        envelope: &CommandEnvelope,
        decision: Decision,
    ) -> Result<AppendResult, ExecutionJournalError>;
}

#[derive(Clone, Debug, PartialEq)]
pub struct AppendResult {
    pub sequence: u64,
    pub decision: Decision,
    pub duplicate: bool,
}

#[derive(Default)]
pub struct InMemoryJournal {
    pub(super) executions: Mutex<BTreeMap<String, InMemoryExecution>>,
}

#[derive(Default)]
pub(super) struct InMemoryExecution {
    tail: Vec<FactEnvelope>,
    commands: BTreeMap<String, AppendResult>,
}

impl ExecutionJournal for InMemoryJournal {
    fn load(&self, execution_id: &str) -> Result<JournalSlice, ExecutionJournalError> {
        let executions = self
            .executions
            .lock()
            .map_err(|_| ExecutionJournalError::LockPoisoned)?;
        Ok(JournalSlice {
            snapshot: None,
            tail: executions
                .get(execution_id)
                .map_or_else(Vec::new, |execution| execution.tail.clone()),
        })
    }

    fn command_result(
        &self,
        execution_id: &str,
        command_id: &str,
    ) -> Result<Option<AppendResult>, ExecutionJournalError> {
        self.executions
            .lock()
            .map_err(|_| ExecutionJournalError::LockPoisoned)
            .map(|executions| {
                executions
                    .get(execution_id)
                    .and_then(|execution| execution.commands.get(command_id))
                    .cloned()
            })
    }

    fn append(
        &self,
        envelope: &CommandEnvelope,
        decision: Decision,
    ) -> Result<AppendResult, ExecutionJournalError> {
        let mut executions = self
            .executions
            .lock()
            .map_err(|_| ExecutionJournalError::LockPoisoned)?;
        let execution = executions.entry(envelope.execution_id.clone()).or_default();
        if let Some(existing) = execution.commands.get(&envelope.command_id) {
            return Ok(AppendResult {
                sequence: existing.sequence,
                decision: existing.decision.clone(),
                duplicate: true,
            });
        }
        let actual = execution.tail.last().map_or(0, |fact| fact.sequence);
        if actual != envelope.expected_sequence {
            return Err(ExecutionJournalError::SequenceConflict);
        }
        for fact in &decision.facts {
            let sequence = execution.tail.last().map_or(1, |entry| entry.sequence + 1);
            execution.tail.push(FactEnvelope {
                sequence,
                fact: fact.clone(),
            });
        }
        let result = AppendResult {
            sequence: execution.tail.last().map_or(actual, |entry| entry.sequence),
            decision,
            duplicate: false,
        };
        execution
            .commands
            .insert(envelope.command_id.clone(), result.clone());
        Ok(result)
    }
}
