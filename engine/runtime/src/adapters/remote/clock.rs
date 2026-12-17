use crate::contracts::port_bridge::{PortBridgeRequest, PortBridgeTransport};
use crate::domain::context::{Clock, NodeContext};
use chrono::{DateTime, Utc};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::AtomicI64 as SyncAtomicAtomicI64;
use std::sync::atomic::Ordering as SyncAtomicOrdering;
use std::time::Duration;
use tokio::runtime::Handle as RuntimeHandle;
use tokio::time::sleep as TimeSleep;

pub struct RemoteClock {
    offset_ms: SyncAtomicAtomicI64,
}

impl RemoteClock {
    pub fn new() -> Self {
        Self {
            offset_ms: SyncAtomicAtomicI64::new(0),
        }
    }

    pub fn remote(
        transport: Arc<dyn PortBridgeTransport>,
        refresh_interval: Duration,
    ) -> Arc<Self> {
        let clock = Arc::new(Self::new());
        if RuntimeHandle::try_current().is_ok() {
            let weak = Arc::downgrade(&clock);
            let interval = refresh_interval.max(Duration::from_millis(100));
            tokio::spawn(async move {
                while let Some(clock) = weak.upgrade() {
                    clock.refresh_once(&transport).await;
                    drop(clock);
                    TimeSleep(interval).await;
                }
            });
        }
        clock
    }

    pub(super) async fn refresh_once(&self, transport: &Arc<dyn PortBridgeTransport>) {
        let context = NodeContext::new();
        let result = transport
            .invoke(PortBridgeRequest::new(&context, "clock", "now", json!([])))
            .await;
        if let Ok(value) = result
            && let Some(timestamp) = value.as_i64()
        {
            let local = Utc::now().timestamp_millis();
            self.offset_ms
                .store(timestamp.saturating_sub(local), SyncAtomicOrdering::Relaxed);
        }
    }
}

impl Default for RemoteClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for RemoteClock {
    fn now(&self) -> DateTime<Utc> {
        let timestamp = Utc::now()
            .timestamp_millis()
            .saturating_add(self.offset_ms.load(SyncAtomicOrdering::Relaxed));
        DateTime::from_timestamp_millis(timestamp).unwrap_or_else(Utc::now)
    }
}
