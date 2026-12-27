//! Process-wide Rustls crypto provider shared by every Flektor HTTP and gRPC client.
//!
//! Workspace `reqwest` uses `rustls-no-provider`, so a client must not be built before the `ring`
//! provider is installed. Installation is idempotent and keeps an application-installed provider.

use rustls::crypto::CryptoProvider as CryptoCryptoProvider;
#[allow(
    deprecated,
    reason = "Keep the established ring provider until a post-quantum-capable provider migration is reviewed."
)]
use rustls::crypto::ring::default_provider as CryptoRingDefaultProvider;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::OnceLock;

use thiserror::Error;

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[error("Rustls ring crypto provider is unavailable")]
pub struct TlsProviderInitializationError;

#[cfg(not(target_arch = "wasm32"))]
static TLS_PROVIDER: OnceLock<()> = OnceLock::new();

#[doc(hidden)]
#[allow(
    deprecated,
    reason = "Keep the established ring provider until a post-quantum-capable provider migration is reviewed."
)]
pub fn initialize_tls_provider() -> Result<(), TlsProviderInitializationError> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        TLS_PROVIDER.get_or_init(|| {
            let _ = CryptoRingDefaultProvider().install_default();
        });
        CryptoCryptoProvider::get_default()
            .map(|_| ())
            .ok_or(TlsProviderInitializationError)
    }
    #[cfg(target_arch = "wasm32")]
    {
        Ok(())
    }
}

#[cfg(test)]
#[cfg(not(target_arch = "wasm32"))]
mod tests {
    use super::initialize_tls_provider;
    use rustls::crypto::CryptoProvider as CryptoCryptoProvider;

    #[test]
    fn initialization_is_idempotent_and_leaves_a_default_provider() {
        // Act
        let first = initialize_tls_provider();
        let second = initialize_tls_provider();

        // Assert
        assert_eq!(first, Ok(()));
        assert_eq!(second, Ok(()));
        assert!(CryptoCryptoProvider::get_default().is_some());
    }
}
