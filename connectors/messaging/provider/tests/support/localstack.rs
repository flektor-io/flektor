use testcontainers_modules::localstack::LocalStack;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt, TestcontainersError};

const LOCALSTACK_PORT: u16 = 4566;
const START_ATTEMPTS: usize = 3;

/// Starts LocalStack and returns it with its mapped port.
///
/// Docker sometimes reports no port mapping for a container that already logged that it is ready.
/// Such a container never becomes reachable, so the fixture replaces it a bounded number of times.
pub async fn start_localstack(
    services: &str,
) -> Result<(ContainerAsync<LocalStack>, u16), TestcontainersError> {
    let mut attempt = 1;
    loop {
        let container = LocalStack::default()
            .with_tag("3.8.1")
            .with_env_var("SERVICES", services)
            .start()
            .await?;
        match container.get_host_port_ipv4(LOCALSTACK_PORT).await {
            Ok(port) => return Ok((container, port)),
            Err(TestcontainersError::PortNotExposed { .. }) if attempt < START_ATTEMPTS => {
                attempt += 1;
            }
            Err(error) => return Err(error),
        }
    }
}
