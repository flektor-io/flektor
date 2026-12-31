use std::error::Error;
use std::sync::Arc;

use flektor_host::plugin_host::SidecarLauncher;
use flektor_plugin_sdk::{HTTP_GRAPHQL_CAPABILITY, HTTP_REQUEST_CAPABILITY};
use flektor_provider_http::{HttpProvider, package};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY])?
        .into_capability_provider()?;
    SidecarLauncher::run_package_sidecar_with_provider(package(), Arc::new(provider)).await?;
    Ok(())
}
