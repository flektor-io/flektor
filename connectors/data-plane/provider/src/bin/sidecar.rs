use flektor_connector_data_plane_provider::DataPlaneProvider;
use flektor_host::plugin_host::SidecarLauncher;
use std::env;
use std::error::Error;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let package = DataPlaneProvider::package();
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
