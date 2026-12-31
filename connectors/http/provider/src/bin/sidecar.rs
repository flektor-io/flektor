use std::env;
use std::error::Error;
use std::sync::Arc;

use flektor_connector_http_provider::{HttpProvider, package};
use flektor_host::plugin_host::SidecarLauncher;
use flektor_plugin_sdk::{HTTP_GRAPHQL_CAPABILITY, HTTP_REQUEST_CAPABILITY};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let package = package();
    if env::args().any(|argument| argument == "--flektor-package-metadata") {
        println!(
            "{}",
            SidecarLauncher::package_release_metadata_json(&package)?
        );
        return Ok(());
    }
    let provider = HttpProvider::new([HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY])?
        .into_capability_provider()?;
    SidecarLauncher::run_package_sidecar_with_provider(package, Arc::new(provider)).await?;
    Ok(())
}
