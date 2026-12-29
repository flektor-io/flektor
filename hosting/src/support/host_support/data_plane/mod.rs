pub mod capability;
pub mod cdc;
pub mod etl;
pub mod host_backend;

pub use capability::{
    CdcLoadMetadata, CdcWindowCapabilityRequest, DATA_PLANE_CDC_WINDOW_CAPABILITY,
    DATA_PLANE_LOAD_CAPABILITY, DATA_PLANE_QUALITY_CAPABILITY, DataPlaneCapabilityBackend,
    DataPlaneCapabilityInvoker, DataPlaneInvocationContext, DataPlaneQuarantine,
    EmptyWindowOutcome, EmptyWindowPolicy, LoadCapabilityRequest, QualityCapabilityRequest,
    RetentionPolicy,
};
pub use host_backend::{
    CdcWindowResult, DataPlaneCdcPort, DataPlaneFencingPort, DataPlaneHostBackend,
    DataPlaneQualityPort, DataPlaneSecretPort, QualityResult,
};

#[cfg(test)]
mod tests;

pub use cdc::{
    CdcConsumerService, CdcConsumerSnapshot, CdcJournal, CdcJournalAction, CdcJournalEntry,
    CdcPendingBatch, CdcProfile, CdcShardSnapshot, CdcSimulationReport, CdcSimulatorCrash,
    CdcStateCoordinator, CdcStateRef, ChangeBatch, ChangePosition, ChangeRecord, ChangeWindow,
    CheckpointRecovery, CheckpointRetentionPolicy, ConsumerLease, ConsumerLeaseStore,
    ConsumerLifecycle, DeduplicationScope, DeterministicCdcSimulator, DeterministicChangeSource,
    DurableConsumer, RetentionGapRecord,
};
pub use etl::{
    BatchIdentity, DeadLetterRecord, DurableLoadLedger, EtlCoordinator, EtlCoordinatorRequest,
    EtlCoordinatorResult, EtlRole, LoadLedger, QualityAction, QualityGate, SchemaPolicy,
    SourcePosition, SourceSnapshot,
};
