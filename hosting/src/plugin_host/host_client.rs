#[cfg(unix)]
use std::io::Error as IoError;
use std::path::Path;
#[cfg(unix)]
use std::path::PathBuf;

use crate::plugin_host::MAX_GRPC_MESSAGE_BYTES;
use crate::plugin_host::grpc::{
    CapabilityInvocation, CapabilityResult, PluginHostResolveSecretRequest,
    plugin_host_service_client,
};
#[cfg(unix)]
use crate::plugin_host::unix_transport::{check_peer_uid, socket_owner};
#[cfg(unix)]
use hyper_util::rt::TokioIo;
#[cfg(unix)]
use tokio::net::UnixStream;
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};
#[cfg(unix)]
use tower::service_fn;

pub async fn resolve_secret(
    endpoint: &str,
    auth_token: &str,
    plugin_id: &str,
    invocation_id: &str,
    invocation_token: &str,
    handle: &str,
) -> Result<Vec<u8>, tonic::Status> {
    let channel = connect(endpoint).await?;
    let mut client = plugin_host_service_client::PluginHostServiceClient::new(channel)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);
    let response = client
        .resolve_secret(Request::new(PluginHostResolveSecretRequest {
            auth_token: auth_token.into(),
            plugin_id: plugin_id.into(),
            invocation_id: invocation_id.into(),
            handle: handle.into(),
            invocation_token: invocation_token.into(),
        }))
        .await?;
    Ok(response.into_inner().value)
}

pub async fn invoke_capability(
    endpoint: &str,
    request: CapabilityInvocation,
) -> Result<CapabilityResult, tonic::Status> {
    let channel = connect(endpoint).await?;
    let mut client = plugin_host_service_client::PluginHostServiceClient::new(channel)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);
    Ok(client
        .invoke_capability(Request::new(request))
        .await?
        .into_inner())
}

async fn connect(endpoint: &str) -> Result<Channel, tonic::Status> {
    if let Some(path) = endpoint.strip_prefix("unix:") {
        if !Path::new(path).is_absolute() || path.as_bytes().contains(&0) {
            return Err(tonic::Status::invalid_argument(
                "invalid Unix socket endpoint",
            ));
        }
        #[cfg(unix)]
        {
            let path = PathBuf::from(path);
            return Endpoint::from_static("http://[::]:50051")
                .connect_with_connector(service_fn(move |_| {
                    let path = path.clone();
                    async move {
                        let expected_peer_uid = socket_owner(&path)?;
                        let stream = UnixStream::connect(path).await?;
                        check_peer_uid(&stream, expected_peer_uid)?;
                        Ok::<_, IoError>(TokioIo::new(stream))
                    }
                }))
                .await
                .map_err(|_| tonic::Status::unavailable("Unix socket connection failed"));
        }
        #[cfg(not(unix))]
        return Err(tonic::Status::unavailable("Unix sockets are unavailable"));
    }
    let endpoint = Endpoint::from_shared(format!("http://{endpoint}"))
        .map_err(|_| tonic::Status::invalid_argument("invalid plugin endpoint"))?;
    endpoint
        .connect()
        .await
        .map_err(|_| tonic::Status::unavailable("plugin connection failed"))
}

#[cfg(test)]
mod tests {
    use crate::plugin_host::grpc::CapabilityInvocation;
    use crate::plugin_host::host_client::{invoke_capability, resolve_secret};

    #[tokio::test]
    async fn malformed_endpoints_are_rejected_before_connecting() {
        // Arrange
        let request = CapabilityInvocation::default();

        // Act
        let secret = resolve_secret(
            "[invalid",
            "token",
            "plugin",
            "inv",
            "invocation-token",
            "handle",
        )
        .await;
        let capability = invoke_capability("[invalid", request).await;

        // Assert
        assert!(secret.is_err());
        assert!(capability.is_err());
    }
}
