#![cfg(all(feature = "egress", feature = "host", feature = "testing"))]

use flektor_host::host::HostBuilder;
use rustls::crypto::CryptoProvider as CryptoCryptoProvider;

#[test]
fn building_a_host_installs_the_ring_provider_for_http_clients() {
    // Arrange
    assert!(CryptoCryptoProvider::get_default().is_none());

    // Act
    let _host = HostBuilder::in_memory()
        .build()
        .expect("in-memory Host builds");
    let client = reqwest::Client::builder()
        .build()
        .expect("the Host-installed ring provider builds HTTP clients");

    // Assert
    assert!(CryptoCryptoProvider::get_default().is_some());
    drop(client);
}
