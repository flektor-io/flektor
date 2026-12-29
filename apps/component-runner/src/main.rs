use flektor_host::plugin_host::{SidecarLaunchError, SidecarLauncher};

#[tokio::main]
async fn main() -> Result<(), SidecarLaunchError> {
    SidecarLauncher::run_wasm_component_from_env().await
}
