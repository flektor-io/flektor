use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reqwest::redirect::Policy;
use reqwest::{Client, ClientBuilder};
use thiserror::Error;
use url::Url;

use crate::ports::{AuthorizedUrl, PinnedAddresses, PinnedAddressesError};

const PINNED_CLIENT_CAPACITY: usize = 64;
const PINNED_CLIENT_TTL: Duration = Duration::from_secs(60);
const MAX_PINNED_ADDRESSES_PER_HOST: usize = 32;

pub use crate::tls::{TlsProviderInitializationError, initialize_tls_provider};

/// Failures while preparing a client restricted to authorized DNS addresses.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PinnedClientError {
    #[error("egress DNS pin is missing for the requested host")]
    MissingPin,
    #[error("egress DNS pin metadata is invalid")]
    InvalidMetadata,
    #[error("egress pinned client pool lock is unavailable")]
    PoolUnavailable,
    #[error("egress pinned client could not be constructed: <redacted>")]
    ClientBuild(String),
    #[error("egress target must include a host")]
    MissingHost,
}

impl From<PinnedAddressesError> for PinnedClientError {
    fn from(_error: PinnedAddressesError) -> Self {
        Self::InvalidMetadata
    }
}

struct PinnedClientKey {
    host: String,
    port: u16,
    addresses: Vec<IpAddr>,
}

impl PinnedClientKey {
    fn new(host: &str, port: u16, addresses: &[IpAddr]) -> Self {
        let mut addresses = addresses.to_vec();
        addresses.sort_unstable();
        addresses.dedup();
        Self {
            host: host.trim_end_matches('.').to_ascii_lowercase(),
            port,
            addresses,
        }
    }
}

impl PartialEq for PinnedClientKey {
    fn eq(&self, other: &Self) -> bool {
        self.host == other.host && self.port == other.port && self.addresses == other.addresses
    }
}

impl Eq for PinnedClientKey {}

struct PinnedClientEntry {
    key: PinnedClientKey,
    client: Client,
    expires_at: Instant,
}

/// Reuses bounded HTTP clients that connect only to egress-authorized addresses.
#[derive(Clone)]
pub struct PinnedClientPool {
    timeout: Option<Duration>,
    literal_client: Client,
    entries: Arc<Mutex<VecDeque<PinnedClientEntry>>>,
}

impl PinnedClientPool {
    /// Creates a pool with optional request timeout and automatic redirects disabled.
    pub fn new(timeout: Option<Duration>) -> Result<Self, PinnedClientError> {
        initialize_tls_provider()
            .map_err(|error| PinnedClientError::ClientBuild(error.to_string()))?;
        if timeout.is_some_and(|timeout| timeout.is_zero()) {
            return Err(PinnedClientError::ClientBuild(
                "client timeout must be positive".into(),
            ));
        }
        let literal_client = Self::builder_with_timeout(timeout)
            .build()
            .map_err(|error| PinnedClientError::ClientBuild(error.to_string()))?;
        Ok(Self {
            timeout,
            literal_client,
            entries: Arc::new(Mutex::new(VecDeque::with_capacity(PINNED_CLIENT_CAPACITY))),
        })
    }

    /// Returns a client for a URL using only the address set carried in `pinned`.
    pub fn client_for_url(
        &self,
        url: &Url,
        pinned: &PinnedAddresses,
    ) -> Result<Client, PinnedClientError> {
        let host = url.host_str().ok_or(PinnedClientError::MissingHost)?;
        if host.trim_matches(['[', ']']).parse::<IpAddr>().is_ok() {
            return Ok(self.literal_client.clone());
        }
        let port = url
            .port_or_known_default()
            .ok_or(PinnedClientError::MissingHost)?;
        let addresses = pinned
            .lookup(host, port)
            .ok_or(PinnedClientError::MissingPin)?;
        self.client_for_addresses(host, port, addresses, Instant::now())
    }

    /// Returns a client for an authorization result without rebuilding its metadata form.
    pub fn client_for_authorized(
        &self,
        authorized: &AuthorizedUrl,
    ) -> Result<Client, PinnedClientError> {
        let url = authorized.url();
        let host = url.host_str().ok_or(PinnedClientError::MissingHost)?;
        if host.trim_matches(['[', ']']).parse::<IpAddr>().is_ok() {
            return Ok(self.literal_client.clone());
        }
        let port = url
            .port_or_known_default()
            .ok_or(PinnedClientError::MissingHost)?;
        self.client_for_addresses(host, port, authorized.addresses(), Instant::now())
    }

    fn client_for_addresses(
        &self,
        host: &str,
        port: u16,
        addresses: &[IpAddr],
        now: Instant,
    ) -> Result<Client, PinnedClientError> {
        if addresses.is_empty() {
            return Err(PinnedClientError::MissingPin);
        }
        if addresses.len() > MAX_PINNED_ADDRESSES_PER_HOST {
            return Err(PinnedClientError::InvalidMetadata);
        }
        let key = PinnedClientKey::new(host, port, addresses);
        {
            let mut entries = self
                .entries
                .lock()
                .map_err(|_| PinnedClientError::PoolUnavailable)?;
            if let Some(index) = entries.iter().position(|entry| entry.key == key) {
                if entries[index].expires_at > now {
                    let entry = entries
                        .remove(index)
                        .ok_or(PinnedClientError::PoolUnavailable)?;
                    let client = entry.client.clone();
                    entries.push_back(entry);
                    #[cfg(feature = "metrics")]
                    metrics::counter!("flektor_egress_pinned_client_pool_reuses_total")
                        .increment(1);
                    return Ok(client);
                }
                entries.remove(index);
            }
        }

        let client = self.build_pinned_client(&key)?;
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| PinnedClientError::PoolUnavailable)?;
        entries.retain(|entry| entry.expires_at > now);
        if let Some(index) = entries.iter().position(|entry| entry.key == key) {
            let entry = entries
                .remove(index)
                .ok_or(PinnedClientError::PoolUnavailable)?;
            let cached = entry.client.clone();
            entries.push_back(entry);
            #[cfg(feature = "metrics")]
            metrics::counter!("flektor_egress_pinned_client_pool_reuses_total").increment(1);
            return Ok(cached);
        }
        if entries.len() == PINNED_CLIENT_CAPACITY {
            entries.pop_front();
        }
        entries.push_back(PinnedClientEntry {
            key,
            client: client.clone(),
            expires_at: now + PINNED_CLIENT_TTL,
        });
        #[cfg(feature = "metrics")]
        metrics::counter!("flektor_egress_pinned_client_pool_misses_total").increment(1);
        Ok(client)
    }

    fn build_pinned_client(&self, key: &PinnedClientKey) -> Result<Client, PinnedClientError> {
        let addresses = key
            .addresses
            .iter()
            .map(|address| SocketAddr::new(*address, key.port))
            .collect::<Vec<_>>();
        self.builder()
            .resolve_to_addrs(&key.host, &addresses)
            .build()
            .map_err(|error| PinnedClientError::ClientBuild(error.to_string()))
    }

    fn builder(&self) -> ClientBuilder {
        Self::builder_with_timeout(self.timeout)
    }

    fn builder_with_timeout(timeout: Option<Duration>) -> ClientBuilder {
        let builder = Client::builder().redirect(Policy::none());
        if let Some(timeout) = timeout {
            builder.timeout(timeout)
        } else {
            builder
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;
    use std::time::{Duration, Instant};

    use url::Url;

    use crate::PinnedAddresses;
    use crate::egress::{PINNED_CLIENT_CAPACITY, PinnedClientError, PinnedClientPool};

    #[test]
    fn pinned_pool_is_bounded_and_keyed_by_address_set() {
        // Arrange
        let pool = PinnedClientPool::new(None).expect("pool");
        let now = Instant::now();
        let first_address: IpAddr = "203.0.113.1".parse().expect("address");
        let second_address: IpAddr = "203.0.113.2".parse().expect("address");

        // Act
        pool.client_for_addresses("same.test", 443, &[first_address], now)
            .expect("first client");
        pool.client_for_addresses("same.test", 443, &[second_address], now)
            .expect("second client");
        let distinct_entries = pool.entries.lock().expect("pool lock").len();
        pool.client_for_addresses("same.test", 443, &[first_address], now)
            .expect("most recent client");
        for index in 0..(PINNED_CLIENT_CAPACITY - 1) {
            pool.client_for_addresses(&format!("host-{index}.test"), 443, &[first_address], now)
                .expect("bounded client");
        }

        // Assert
        assert_eq!(distinct_entries, 2);
        let entries = pool.entries.lock().expect("pool lock");
        assert_eq!(entries.len(), PINNED_CLIENT_CAPACITY);
        assert!(entries.iter().any(|entry| entry.key.host == "host-62.test"));
        assert!(entries.iter().any(|entry| {
            entry.key.host == "same.test" && entry.key.addresses == [first_address]
        }));
        assert!(!entries.iter().any(|entry| {
            entry.key.host == "same.test" && entry.key.addresses == [second_address]
        }));
        drop(entries);
        pool.client_for_addresses("last.test", 443, &[first_address], now)
            .expect("least recent client is evicted");
        assert!(
            pool.entries
                .lock()
                .expect("pool lock")
                .iter()
                .all(|entry| entry.key.host != "same.test")
        );
    }

    #[test]
    fn missing_dns_pin_fails_without_constructing_a_request_client() {
        // Arrange
        let pool = PinnedClientPool::new(None).expect("pool");
        let url = Url::parse("https://missing.test/resource").expect("url");

        // Act
        let result = pool.client_for_url(&url, &PinnedAddresses::default());

        // Assert
        assert_eq!(result.unwrap_err(), PinnedClientError::MissingPin);
        assert!(pool.entries.lock().expect("pool lock").is_empty());
    }

    #[test]
    fn pinned_pool_rejects_excessive_address_sets_before_client_building() {
        // Arrange
        let pool = PinnedClientPool::new(None).expect("pool");
        let addresses = (1..=33)
            .map(|last_octet| format!("203.0.113.{last_octet}").parse().expect("address"))
            .collect::<Vec<IpAddr>>();

        // Act
        let result =
            pool.client_for_addresses("many-addresses.test", 443, &addresses, Instant::now());

        // Assert
        assert_eq!(result.unwrap_err(), PinnedClientError::InvalidMetadata);
        assert!(pool.entries.lock().expect("pool lock").is_empty());
    }

    #[test]
    fn pinned_client_pool_expires_entries_after_the_configured_ttl() {
        // Arrange
        let pool = PinnedClientPool::new(None).expect("pool");
        let now = Instant::now();
        let address: IpAddr = "203.0.113.10".parse().expect("address");

        // Act
        pool.client_for_addresses("expiry.test", 443, &[address], now)
            .expect("initial client");
        let later = now + Duration::from_secs(61);
        pool.client_for_addresses("expiry.test", 443, &[address], later)
            .expect("replacement client");

        // Assert
        let entries = pool.entries.lock().expect("pool lock");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].expires_at, later + Duration::from_secs(60));
    }
}
