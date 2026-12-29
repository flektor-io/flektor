use async_trait::async_trait;

use crate::ports::{
    ConnectorKey, CoreError, ExternalExecutionJournalClaim, ExternalExecutionJournalClaimOutcome,
    ExternalExecutionJournalRequest, NodeContext,
};

pub const EXTERNAL_EXECUTION_JOURNAL_PORT_NAME: &str = "external_execution_journal";

#[async_trait]
pub trait ExternalExecutionJournalPort: Send + Sync {
    async fn claim(
        &self,
        context: &NodeContext,
        request: ExternalExecutionJournalRequest,
    ) -> Result<ExternalExecutionJournalClaimOutcome, CoreError>;

    async fn complete(
        &self,
        context: &NodeContext,
        claim: &ExternalExecutionJournalClaim,
        receipt: &[u8],
    ) -> Result<(), CoreError>;

    async fn release(
        &self,
        context: &NodeContext,
        claim: &ExternalExecutionJournalClaim,
    ) -> Result<(), CoreError>;
}

pub struct ExternalExecutionJournalConnectorKey;

impl ConnectorKey for ExternalExecutionJournalConnectorKey {
    type Port = dyn ExternalExecutionJournalPort;

    const NAME: &'static str = EXTERNAL_EXECUTION_JOURNAL_PORT_NAME;
}
