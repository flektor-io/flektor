use async_trait::async_trait;

/// The verified content identity selected for a plugin at Host startup.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostPluginIdentity {
    pub package_id: String,
    pub version: String,
    pub target_triple: String,
    pub artifact_sha256: String,
}

/// Runtime state reported for a Host-owned plugin process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HostPluginState {
    Starting,
    Active,
    Draining,
    Stopped,
    Failed,
    #[default]
    Unknown,
}

/// Secret-free desired and applied plugin identities exposed by Host status.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostPluginPackageStatus {
    pub desired_identity: Option<HostPluginIdentity>,
    pub applied_identity: Option<HostPluginIdentity>,
    pub state: HostPluginState,
    pub installed: bool,
    pub verified: bool,
    pub active: bool,
    pub failed: bool,
    pub pin_count: u64,
    pub pins_available: bool,
}

/// A bounded snapshot of Host-owned plugin packages.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostPluginStatusSnapshot {
    pub packages: Vec<HostPluginPackageStatus>,
    pub truncated: bool,
}

/// Supplies bounded plugin lifecycle snapshots to the Host status response.
#[async_trait]
pub trait HostPluginStatusProvider: Send + Sync + 'static {
    async fn snapshot(&self, limit: usize) -> HostPluginStatusSnapshot;
}
