use std::error::Error;
use tokio::signal::ctrl_c as SignalCtrlC;

use flektor_console::{ConsoleSettings, ConsoleState, router};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let settings = ConsoleSettings::from_env()?;
    let state = ConsoleState::with_admin_endpoint(settings.host_endpoint, settings.admin_endpoint)?;
    let listener = TcpListener::bind(settings.listen).await?;
    println!("Flektor Console listening on {}", settings.listen);
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async {
            let _ = SignalCtrlC().await;
        })
        .await?;
    Ok(())
}
