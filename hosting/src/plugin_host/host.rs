use std::sync::Arc;
use tokio::net::TcpListener as NetTcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
#[cfg(unix)]
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream as WrappersTcpListenerStream;
#[cfg(unix)]
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Error as TransportError;

use async_trait::async_trait;
use tonic::{Request, Response, Status, transport::Server};

use crate::plugin_host::grpc::plugin_host_service_server::{
    PluginHostService, PluginHostServiceServer,
};
use flektor_plugin_sdk::CapabilityDescriptor;

use crate::plugin_host::MAX_GRPC_MESSAGE_BYTES;
use crate::plugin_host::grpc::{
    CapabilityInvocation, CapabilityResult, PluginHostResolveSecretRequest, ResolveSecretResponse,
};
#[cfg(unix)]
use crate::plugin_host::unix_transport::check_peer_uid;

#[async_trait]
pub trait HostSecretResolver: Send + Sync + 'static {
    async fn resolve_secret(
        &self,
        request: PluginHostResolveSecretRequest,
    ) -> Result<Vec<u8>, Status>;

    async fn invoke_capability(
        &self,
        _request: CapabilityInvocation,
    ) -> Result<CapabilityResult, Status> {
        Err(Status::permission_denied("capability access denied"))
    }
}

#[async_trait]
pub trait HostCapabilityProvider: Send + Sync + 'static {
    /// Returns capability metadata when the provider is backed by a validated catalog.
    fn capability_descriptor(&self, _capability: &str) -> Option<&CapabilityDescriptor> {
        None
    }

    async fn invoke(&self, request: CapabilityInvocation) -> Result<CapabilityResult, Status>;
}

pub struct PluginHostSecretServer<R> {
    resolver: Arc<R>,
}

impl<R> PluginHostSecretServer<R>
where
    R: HostSecretResolver,
{
    pub fn new(resolver: Arc<R>) -> Self {
        Self { resolver }
    }

    pub async fn serve_listener(self, listener: NetTcpListener) -> Result<(), TransportError> {
        let service = PluginHostServiceServer::new(self)
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);
        Server::builder()
            .add_service(service)
            .serve_with_incoming(WrappersTcpListenerStream::new(listener))
            .await
    }

    #[cfg(unix)]
    pub(crate) async fn serve_unix_listener(
        self,
        listener: UnixListener,
        expected_peer_uid: u32,
    ) -> Result<(), TransportError> {
        let service = PluginHostServiceServer::new(self)
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);
        let incoming =
            UnixListenerStream::new(listener).filter_map(move |connection| match connection {
                Ok(stream) if check_peer_uid(&stream, expected_peer_uid).is_ok() => {
                    Some(Ok(stream))
                }
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            });
        Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming)
            .await
    }
}

#[tonic::async_trait]
impl<R> PluginHostService for PluginHostSecretServer<R>
where
    R: HostSecretResolver,
{
    async fn resolve_secret(
        &self,
        request: Request<PluginHostResolveSecretRequest>,
    ) -> Result<Response<ResolveSecretResponse>, Status> {
        let value = self.resolver.resolve_secret(request.into_inner()).await?;
        Ok(Response::new(ResolveSecretResponse { value }))
    }

    async fn invoke_capability(
        &self,
        request: Request<CapabilityInvocation>,
    ) -> Result<Response<CapabilityResult>, Status> {
        let result = self
            .resolver
            .invoke_capability(request.into_inner())
            .await?;
        Ok(Response::new(result))
    }
}
