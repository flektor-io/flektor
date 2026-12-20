use std::env;
use std::error::Error;

use flektor_connector_messaging_provider::MessagingProvider;
use flektor_host::plugin_host::SidecarLauncher;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let package = MessagingProvider::package();
    if env::args().any(|argument| argument == "--flektor-package-metadata") {
        println!(
            "{}",
            SidecarLauncher::package_release_metadata_json(&package)?
        );
        return Ok(());
    }
    SidecarLauncher::run_package_sidecar(package).await?;
    Ok(())
}
