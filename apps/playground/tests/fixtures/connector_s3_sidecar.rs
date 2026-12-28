use std::error::Error;

use flektor_host::plugin_host::SidecarLauncher;
use flektor_provider_aws_s3::package;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    SidecarLauncher::run_package_sidecar(package()).await?;
    Ok(())
}
