use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::port_bridge::{PortBridgeHealth, PortBridgeRequest, PortBridgeTransport};
use flektor_contracts::ports::ResourceLifecycle;
use serde_json::{Value, json};

use super::{AuxiliaryPortBridge, RemoteAuxiliaryPort};
use crate::runtime::RuntimeBuilder;

struct SinkBridge {
    ports: Vec<RemoteAuxiliaryPort>,
    healthy: AtomicBool,
    closed: AtomicBool,
}

impl SinkBridge {
    fn offering(ports: &[RemoteAuxiliaryPort]) -> Arc<Self> {
        Arc::new(Self {
            ports: ports.to_vec(),
            healthy: AtomicBool::new(true),
            closed: AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl PortBridgeTransport for SinkBridge {
    async fn invoke(&self, _request: PortBridgeRequest) -> Result<Value, CoreError> {
        Ok(json!(null))
    }

    async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
        Ok(self
            .ports
            .iter()
            .map(|port| port.wire_name().to_owned())
            .collect())
    }

    async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
        Ok(PortBridgeHealth {
            ok: self.healthy.load(Ordering::Acquire),
            status: "test".into(),
            reason: None,
        })
    }

    async fn close(&self) -> Result<(), CoreError> {
        self.closed.store(true, Ordering::Release);
        Ok(())
    }
}

#[test]
fn every_auxiliary_port_is_found_by_its_wire_name() {
    // Arrange
    let ports = RemoteAuxiliaryPort::ALL;

    // Act
    let found = RemoteAuxiliaryPort::from_wire_names(ports.map(RemoteAuxiliaryPort::wire_name));

    // Assert
    assert_eq!(found, Some(ports.to_vec()));
}

#[test]
fn a_port_of_the_durable_set_is_not_auxiliary() {
    // Arrange
    let names = [
        "executionStore",
        "stateStore",
        "jobQueue",
        "jobConsumer",
        "timerPort",
    ];

    // Act
    let mixed = names.map(|name| RemoteAuxiliaryPort::from_wire_names(["logSink", name]));

    // Assert
    assert!(mixed.iter().all(Option::is_none));
}

#[tokio::test]
async fn each_auxiliary_port_starts_alone_over_the_in_memory_host() {
    for port in RemoteAuxiliaryPort::ALL {
        // Arrange
        let bridge = SinkBridge::offering(&[port]);
        let builder = RuntimeBuilder::new().with_remote_auxiliary_ports(bridge, vec![port]);

        // Act
        let mut runtime = builder.build().await.expect("one auxiliary port");
        runtime.serve().expect("serve runtime");
        let readiness = runtime.host().readiness().await;

        // Assert
        assert!(runtime.host().is_in_memory(), "{}", port.wire_name());
        assert!(readiness.ready, "{}", port.wire_name());
    }
}

#[tokio::test]
async fn a_lone_log_sink_replaces_only_the_log_sink() {
    // Arrange
    let bridge = SinkBridge::offering(&[RemoteAuxiliaryPort::LogSink]);
    let baseline = RuntimeBuilder::new().build().await.expect("baseline");

    // Act
    let runtime = RuntimeBuilder::new()
        .with_remote_auxiliary_ports(bridge, vec![RemoteAuxiliaryPort::LogSink])
        .build()
        .await
        .expect("lone log sink");

    // Assert
    let baseline = baseline.host().ports();
    let ports = runtime.host().ports();
    assert!(ports.log_sink.is_some());
    assert_eq!(ports.metrics.is_some(), baseline.metrics.is_some());
    assert_eq!(ports.event_sink.is_some(), baseline.event_sink.is_some());
    assert_eq!(ports.secrets.is_some(), baseline.secrets.is_some());
}

#[tokio::test]
async fn a_bridge_that_does_not_offer_the_port_stops_the_startup() {
    // Arrange
    let bridge = SinkBridge::offering(&[RemoteAuxiliaryPort::MetricsSink]);
    let builder = RuntimeBuilder::new()
        .with_remote_auxiliary_ports(bridge, vec![RemoteAuxiliaryPort::LogSink]);

    // Act
    let result = builder.build().await;

    // Assert
    assert!(matches!(result.err(), Some(CoreError::Store { .. })));
}

#[tokio::test]
async fn the_bridge_reports_its_health_and_closes() {
    // Arrange
    let transport = SinkBridge::offering(&[RemoteAuxiliaryPort::AssetResolver]);
    let bridge =
        AuxiliaryPortBridge::new(transport.clone(), vec![RemoteAuxiliaryPort::AssetResolver]);

    // Act
    let healthy = bridge.health().await;
    transport.healthy.store(false, Ordering::Release);
    let unhealthy = bridge.health().await;
    let closed = bridge.shutdown(Duration::from_secs(1)).await;

    // Assert
    assert!(healthy.is_ok());
    assert!(unhealthy.is_err());
    assert!(closed.is_ok());
    assert!(transport.closed.load(Ordering::Acquire));
}
