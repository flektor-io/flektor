#![cfg(not(target_arch = "wasm32"))]

#[cfg(feature = "testing")]
mod provider_fault_kit;

#[cfg(feature = "testing")]
pub use provider_fault_kit::{
    CancellationReport, DataProviderHarness, ExternalExecutionHarness, FaultBehavior,
    FaultyHttpServer, FixtureS3Server, ManagedExternalProcess, MassCancellationHarness,
    ProviderFaultKitError, RecordedRequest, RedactionError, RedactionLocation, RedactionProbe,
    S3FixtureCredentials, SeededFaultOutcome, SeededFaults, SeededLatencyProfile,
};
