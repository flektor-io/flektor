use std::collections::BTreeSet;
use std::hash::{BuildHasher, RandomState};
use std::io::{Error, ErrorKind};
use std::net::{Ipv4Addr, TcpListener};
use std::ops::Range;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use testcontainers_modules::testcontainers::{
    ContainerAsync, ContainerRequest, Image, ImageExt, TestcontainersError,
    core::IntoContainerPort, runners::AsyncRunner,
};
use tokio::time::{sleep, timeout};

/// Below the ephemeral range of Linux and macOS, so that no outgoing connection takes a port before
/// Docker binds it.
const HOST_PORTS: Range<u16> = 20_000..32_000;
const PORT_ATTEMPTS: u16 = 64;
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);
const PUBLISH_POLL: Duration = Duration::from_millis(50);

/// Ports handed out by this process. A port stays free until Docker publishes it, so parallel tests
/// could otherwise draw the same one.
static HANDED_OUT: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());

/// A host port for a fixture container that no local process already serves.
///
/// Docker publishes on the wildcard address and does not see loopback listeners, so a port that it
/// assigns can belong to another program, which then receives the fixture's connections.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FixturePort(u16);

impl FixturePort {
    pub fn free() -> Result<Self, Error> {
        let random = RandomState::new();
        (0..PORT_ATTEMPTS)
            .map(|attempt| {
                let offset = random.hash_one(attempt) % HOST_PORTS.len() as u64;
                Self(HOST_PORTS.start + offset as u16)
            })
            .find(|port| port.is_free() && port.reserve())
            .ok_or_else(|| Error::from(ErrorKind::AddrInUse))
    }

    /// Checks both addresses: macOS accepts a listener on one while another program holds the other.
    fn is_free(self) -> bool {
        [Ipv4Addr::LOCALHOST, Ipv4Addr::UNSPECIFIED]
            .into_iter()
            .all(|address| TcpListener::bind((address, self.0)).is_ok())
    }

    /// Returns `false` when this process already handed out the port.
    fn reserve(self) -> bool {
        HANDED_OUT
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(self.0)
    }

    #[must_use]
    pub const fn number(self) -> u16 {
        self.0
    }

    /// Starts a container that serves `port`, and returns once Docker reports where it is published.
    pub async fn start<I: Image>(
        request: impl Into<ContainerRequest<I>>,
        port: u16,
    ) -> Result<ContainerAsync<I>, TestcontainersError> {
        let host_port = Self::free().map_err(TestcontainersError::other)?;
        let container = request
            .into()
            .with_mapped_port(host_port.number(), port.tcp())
            .start()
            .await?;
        timeout(PUBLISH_TIMEOUT, async {
            while container.get_host_port_ipv4(port).await.is_err() {
                sleep(PUBLISH_POLL).await;
            }
        })
        .await
        .map_err(TestcontainersError::other)?;
        Ok(container)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::io::Error;
    use std::net::{Ipv4Addr, TcpListener};

    use super::{FixturePort, HOST_PORTS};

    #[test]
    fn a_port_served_on_either_address_is_not_free() -> Result<(), Error> {
        for address in [Ipv4Addr::LOCALHOST, Ipv4Addr::UNSPECIFIED] {
            // Arrange
            let port = FixturePort::free()?;
            let served = TcpListener::bind((address, port.number()))?;

            // Act
            let while_served = port.is_free();
            drop(served);

            // Assert
            assert!(HOST_PORTS.contains(&port.number()));
            assert!(!while_served);
            assert!(port.is_free());
        }
        Ok(())
    }

    #[test]
    fn a_port_is_handed_out_once() -> Result<(), Error> {
        // Arrange
        let requested = 500;

        // Act
        let ports = (0..requested)
            .map(|_| FixturePort::free().map(FixturePort::number))
            .collect::<Result<BTreeSet<_>, _>>()?;

        // Assert
        assert_eq!(ports.len(), requested);
        Ok(())
    }
}
