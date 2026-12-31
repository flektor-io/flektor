//! Local secret providers offered by an explicitly enabled Host feature.

pub mod composite;
#[cfg(feature = "secret-env")]
pub mod env;
#[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
pub mod file;
#[cfg(all(feature = "secret-vault", not(target_arch = "wasm32")))]
pub mod vault;
