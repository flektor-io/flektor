use axum::body::Bytes as BodyBytes;
use std::env;
use std::net::SocketAddr;
use std::time::Duration;
use tonic::transport::Error as TransportError;

use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{any, get};
use axum::{Json, Router};
use bytes::BytesMut;
use flektor_contracts::tls;
use flektor_contracts::tls::TlsProviderInitializationError;
use flektor_host::transport_impl::flektor_admin_v1 as admin;
use flektor_host::transport_impl::{CONTRACT_DIGEST, CONTRACT_VERSION};
use futures::StreamExt;
use prost_types::{ListValue, Struct, Value as ProtoValue, value::Kind};
use reqwest::redirect::Policy;
use serde::Serialize;
use serde_json::Value;
use thiserror::Error;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request as GrpcRequest, Status};
use url::Url;

const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(30);
const ALLOWED_CONTROL_METHODS: [&str; 16] = [
    "/flektor.engine.v1.EngineService/Negotiate",
    "/flektor.control.v1.ControlService/GetHostStatus",
    "/flektor.control.v1.ControlService/GetPendingExecutionStatus",
    "/flektor.control.v1.ControlService/GetExecution",
    "/flektor.control.v1.ControlService/QueryExecutions",
    "/flektor.control.v1.ControlService/ListTimeline",
    "/flektor.control.v1.ControlService/GetExecutionTrace",
    "/flektor.control.v1.ControlService/SubmitControl",
    "/flektor.control.v1.ControlService/GetControlReceipt",
    "/flektor.control.v1.ControlService/GetInfo",
    "/flektor.control.v1.ControlService/ListSchedules",
    "/flektor.control.v1.ControlService/GetSchedule",
    "/flektor.control.v1.ControlService/GetScheduleReceipt",
    "/flektor.control.v1.ControlService/PauseSchedule",
    "/flektor.control.v1.ControlService/ResumeSchedule",
    "/flektor.control.v1.ControlService/TriggerSchedule",
];
const ALLOWED_ADMIN_METHODS: [&str; 6] = [
    "/flektor.admin.v1.HostAdminService/ListWorkers",
    "/flektor.admin.v1.HostAdminService/ListDeployments",
    "/flektor.admin.v1.HostAdminService/GetDeployment",
    "/flektor.admin.v1.HostAdminService/SetBuildState",
    "/flektor.admin.v1.HostAdminService/SetRolloutPolicy",
    "/flektor.admin.v1.HostAdminService/GetAdminReceipt",
];

#[derive(Clone)]
pub struct ConsoleSettings {
    pub listen: SocketAddr,
    pub host_endpoint: Url,
    pub admin_endpoint: Option<Url>,
    pub tls_terminated: bool,
    pub authentication_terminated: bool,
}

#[derive(Debug, Error)]
pub enum SettingsError {
    #[error("FLEKTOR_CONSOLE_HOST_ENDPOINT must be configured")]
    MissingHostEndpoint,
    #[error("FLEKTOR_CONSOLE_HOST_ENDPOINT must be an HTTP or HTTPS origin without credentials")]
    InvalidHostEndpoint,
    #[error("FLEKTOR_CONSOLE_ADMIN_ENDPOINT must be an HTTP or HTTPS origin without credentials")]
    InvalidAdminEndpoint,
    #[error("FLEKTOR_CONSOLE_LISTEN is not a valid socket address")]
    InvalidListenAddress,
    #[error("non-loopback listeners require externally terminated TLS")]
    ExternalTlsRequired,
    #[error("non-loopback listeners require external authentication")]
    ExternalAuthenticationRequired,
    #[error("non-loopback administrative endpoints require HTTPS")]
    AdminTlsRequired,
}

impl ConsoleSettings {
    pub fn from_env() -> Result<Self, SettingsError> {
        let listen = env::var("FLEKTOR_CONSOLE_LISTEN").ok();
        let host_endpoint = env::var("FLEKTOR_CONSOLE_HOST_ENDPOINT").ok();
        let admin_endpoint = env::var("FLEKTOR_CONSOLE_ADMIN_ENDPOINT").ok();
        let tls_terminated = env::var("FLEKTOR_CONSOLE_TLS_TERMINATED").ok();
        let authentication_terminated = env::var("FLEKTOR_CONSOLE_AUTHENTICATED").ok();
        Self::from_values(
            listen.as_deref(),
            host_endpoint.as_deref(),
            admin_endpoint.as_deref(),
            tls_terminated.as_deref(),
            authentication_terminated.as_deref(),
        )
    }

    fn from_values(
        listen: Option<&str>,
        host_endpoint: Option<&str>,
        admin_endpoint: Option<&str>,
        tls_terminated: Option<&str>,
        authentication_terminated: Option<&str>,
    ) -> Result<Self, SettingsError> {
        let listen = listen
            .unwrap_or("127.0.0.1:7070")
            .parse()
            .map_err(|_| SettingsError::InvalidListenAddress)?;
        let host_endpoint = host_endpoint
            .ok_or(SettingsError::MissingHostEndpoint)?
            .parse()
            .map_err(|_| SettingsError::InvalidHostEndpoint)?;
        let admin_endpoint = admin_endpoint
            .map(str::parse)
            .transpose()
            .map_err(|_| SettingsError::InvalidAdminEndpoint)?;
        let tls_terminated = tls_terminated.is_some_and(|value| value.eq_ignore_ascii_case("true"));
        let authentication_terminated =
            authentication_terminated.is_some_and(|value| value.eq_ignore_ascii_case("true"));
        let settings = Self {
            listen,
            host_endpoint,
            admin_endpoint,
            tls_terminated,
            authentication_terminated,
        };
        settings.validate()?;
        Ok(settings)
    }

    pub fn validate(&self) -> Result<(), SettingsError> {
        let valid_scheme = matches!(self.host_endpoint.scheme(), "http" | "https");
        let valid_origin = self.host_endpoint.path() == "/"
            && self.host_endpoint.query().is_none()
            && self.host_endpoint.fragment().is_none()
            && self.host_endpoint.username().is_empty()
            && self.host_endpoint.password().is_none()
            && self.host_endpoint.host().is_some();
        if !valid_scheme || !valid_origin {
            return Err(SettingsError::InvalidHostEndpoint);
        }
        if let Some(endpoint) = &self.admin_endpoint {
            let valid_scheme = matches!(endpoint.scheme(), "http" | "https");
            let valid_origin = endpoint.path() == "/"
                && endpoint.query().is_none()
                && endpoint.fragment().is_none()
                && endpoint.username().is_empty()
                && endpoint.password().is_none()
                && endpoint.host().is_some();
            if !valid_scheme || !valid_origin {
                return Err(SettingsError::InvalidAdminEndpoint);
            }
            let local_host = endpoint
                .host_str()
                .is_some_and(|host| matches!(host, "localhost" | "127.0.0.1" | "::1" | "[::1]"));
            if endpoint.scheme() != "https" && !local_host {
                return Err(SettingsError::AdminTlsRequired);
            }
        }
        if !self.listen.ip().is_loopback() && !self.tls_terminated {
            return Err(SettingsError::ExternalTlsRequired);
        }
        if !self.listen.ip().is_loopback() && !self.authentication_terminated {
            return Err(SettingsError::ExternalAuthenticationRequired);
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct ConsoleState {
    host_endpoint: Url,
    client: reqwest::Client,
    admin_channel: Option<Channel>,
}

#[derive(Debug, Error)]
pub enum ConsoleStateError {
    #[error("the console TLS provider could not be initialized")]
    TlsProvider(#[from] TlsProviderInitializationError),
    #[error("the console HTTP client could not be built")]
    HttpClient(#[from] reqwest::Error),
    #[error("the administrative endpoint is invalid")]
    InvalidAdminEndpoint,
    #[error("the administrative endpoint TLS configuration is invalid")]
    AdminTls(#[from] TransportError),
}

impl ConsoleState {
    pub fn new(host_endpoint: Url) -> Result<Self, ConsoleStateError> {
        Self::with_timeout(host_endpoint, UPSTREAM_TIMEOUT)
    }

    fn with_timeout(host_endpoint: Url, timeout: Duration) -> Result<Self, ConsoleStateError> {
        tls::initialize_tls_provider()?;
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(timeout)
            .redirect(Policy::none())
            .build()?;
        Ok(Self {
            host_endpoint,
            client,
            admin_channel: None,
        })
    }

    pub fn with_admin_endpoint(
        host_endpoint: Url,
        admin_endpoint: Option<Url>,
    ) -> Result<Self, ConsoleStateError> {
        tls::initialize_tls_provider()?;
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(UPSTREAM_TIMEOUT)
            .redirect(Policy::none())
            .build()?;
        let admin_channel = admin_endpoint
            .map(|url| Self::admin_channel(&url))
            .transpose()?;
        Ok(Self {
            host_endpoint,
            client,
            admin_channel,
        })
    }

    fn admin_channel(url: &Url) -> Result<Channel, ConsoleStateError> {
        let mut endpoint = Endpoint::from_shared(url.as_str().to_owned())
            .map_err(|_| ConsoleStateError::InvalidAdminEndpoint)?
            .connect_timeout(Duration::from_secs(3))
            .timeout(UPSTREAM_TIMEOUT);
        if url.scheme() == "https" {
            endpoint = endpoint.tls_config(ClientTlsConfig::new().with_webpki_roots())?;
        }
        Ok(endpoint.connect_lazy())
    }

    fn upstream_url(&self, path_and_query: &str) -> Result<Url, ()> {
        self.host_endpoint.join(path_and_query).map_err(|_| ())
    }
}

pub fn router(state: ConsoleState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/assets/console.js", get(script))
        .route("/assets/console.css", get(stylesheet))
        .route("/console-info", get(console_info))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .fallback(any(proxy))
        .with_state(state)
}

async fn index() -> Response<Body> {
    static_response(
        StatusCode::OK,
        "text/html; charset=utf-8",
        include_bytes!("../web/dist/index.html"),
    )
}

async fn script() -> Response<Body> {
    static_response(
        StatusCode::OK,
        "text/javascript; charset=utf-8",
        include_bytes!("../web/dist/assets/console.js"),
    )
}

async fn stylesheet() -> Response<Body> {
    static_response(
        StatusCode::OK,
        "text/css; charset=utf-8",
        include_bytes!("../web/dist/assets/console.css"),
    )
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ConsoleInfoResponse {
    admin_enabled: bool,
    contract_version: &'static str,
    contract_digest: &'static str,
}

async fn console_info(State(state): State<ConsoleState>) -> Response<Body> {
    json_response(
        StatusCode::OK,
        &ConsoleInfoResponse {
            admin_enabled: state.admin_channel.is_some(),
            contract_version: CONTRACT_VERSION,
            contract_digest: CONTRACT_DIGEST,
        },
    )
}

async fn healthz() -> Response<Body> {
    json_response(
        StatusCode::OK,
        &HealthResponse {
            status: "ok",
            version: env!("CARGO_PKG_VERSION"),
        },
    )
}

async fn readyz(State(state): State<ConsoleState>) -> Response<Body> {
    let Ok(url) = state.upstream_url("/readyz") else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "Host endpoint is unavailable",
        );
    };
    match state.client.get(url).send().await {
        Ok(response) if response.status().is_success() => json_response(
            StatusCode::OK,
            &HealthResponse {
                status: "ready",
                version: env!("CARGO_PKG_VERSION"),
            },
        ),
        Ok(_) | Err(_) => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "Host endpoint is unavailable",
        ),
    }
}

async fn proxy(State(state): State<ConsoleState>, request: Request<Body>) -> Response<Body> {
    let path = request.uri().path().to_owned();
    let admin_method = ALLOWED_ADMIN_METHODS.contains(&path.as_str());
    if !ALLOWED_CONTROL_METHODS.contains(&path.as_str()) && !admin_method {
        return error_response(StatusCode::NOT_FOUND, "not_found", "Route not found");
    }
    if request.method() != Method::POST {
        return error_response(
            StatusCode::METHOD_NOT_ALLOWED,
            "invalid_argument",
            "Control methods require POST",
        );
    }
    let Some(authorization) = bearer_header(request.headers()) else {
        return error_response(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "A bearer credential is required",
        );
    };
    let Some(content_type) = request.headers().get(CONTENT_TYPE).cloned() else {
        return error_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "invalid_argument",
            "Connect JSON content type is required",
        );
    };
    if !content_type.to_str().is_ok_and(|value| {
        value
            .split(';')
            .next()
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"))
    }) {
        return error_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "invalid_argument",
            "Connect JSON content type is required",
        );
    }
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or(path.as_str(), |value| value.as_str());
    let Ok(url) = state.upstream_url(path_and_query) else {
        return error_response(
            StatusCode::BAD_GATEWAY,
            "unavailable",
            "Host endpoint is unavailable",
        );
    };
    let headers = request.headers().clone();
    let Ok(body) = to_bytes(request.into_body(), MAX_REQUEST_BYTES).await else {
        return error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "resource_exhausted",
            "Request body exceeds the console limit",
        );
    };
    if admin_method {
        return admin_proxy(&state, &path, &authorization, body).await;
    }
    let mut upstream_request = state
        .client
        .request(reqwest::Method::POST, url)
        .header(AUTHORIZATION.as_str(), authorization)
        .header(CONTENT_TYPE.as_str(), content_type);
    for name in ["connect-protocol-version", "connect-timeout-ms"] {
        if let Some(value) = headers.get(name) {
            upstream_request = upstream_request.header(name, value);
        }
    }
    let upstream = match upstream_request.body(body).send().await {
        Ok(response) => response,
        Err(error) if error.is_timeout() => {
            return error_response(
                StatusCode::GATEWAY_TIMEOUT,
                "deadline_exceeded",
                "Host request timed out; its result may be uncertain",
            );
        }
        Err(_) => {
            return error_response(
                StatusCode::BAD_GATEWAY,
                "unavailable",
                "Host endpoint is unavailable",
            );
        }
    };
    let status =
        StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let upstream_content_type = upstream.headers().get(CONTENT_TYPE).cloned();
    let mut stream = upstream.bytes_stream();
    let mut response_body = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let Ok(chunk) = chunk else {
            return error_response(
                StatusCode::BAD_GATEWAY,
                "unavailable",
                "Host response could not be read",
            );
        };
        if response_body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return error_response(
                StatusCode::BAD_GATEWAY,
                "resource_exhausted",
                "Host response exceeds the console limit",
            );
        }
        response_body.extend_from_slice(&chunk);
    }
    let mut response = Response::builder().status(status);
    if let Some(content_type) = upstream_content_type {
        response = response.header(CONTENT_TYPE, content_type);
    }
    secure_response(
        response
            .body(Body::from(response_body.freeze()))
            .unwrap_or_else(|_| {
                error_response(
                    StatusCode::BAD_GATEWAY,
                    "internal",
                    "Host response could not be returned",
                )
            }),
    )
}

async fn admin_proxy(
    state: &ConsoleState,
    path: &str,
    authorization: &HeaderValue,
    body: BodyBytes,
) -> Response<Body> {
    let Some(channel) = state.admin_channel.as_ref() else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "Host administrative operations are not configured",
        );
    };
    let Ok(authorization) = authorization
        .to_str()
        .ok()
        .and_then(|value| MetadataValue::<Ascii>::try_from(value).ok())
        .ok_or(())
    else {
        return error_response(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "A valid administrative bearer credential is required",
        );
    };
    let value = match serde_json::from_slice::<Value>(&body) {
        Ok(value) if value.is_object() => value,
        _ => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "invalid_argument",
                "Administrative request must be a JSON object",
            );
        }
    };
    let mut client = admin::host_admin_service_client::HostAdminServiceClient::new(channel.clone())
        .max_decoding_message_size(MAX_RESPONSE_BYTES)
        .max_encoding_message_size(MAX_REQUEST_BYTES);
    let result = match path {
        "/flektor.admin.v1.HostAdminService/ListWorkers" => {
            let mut request = GrpcRequest::new(admin::ListWorkersRequest {
                scope: Some(host_admin_scope()),
                page_size: u32::try_from(json_u64(&value, "pageSize").unwrap_or(25).clamp(1, 100))
                    .unwrap_or(100),
                page_token: json_string(&value, "pageToken").unwrap_or_default(),
            });
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
            client.list_workers(request).await.map(|response| {
                let response = response.into_inner();
                serde_json::json!({
                    "items": response.items.into_iter().map(|worker| worker_summary_json(&worker)).collect::<Vec<_>>(),
                    "deploymentBuilds": response.deployment_builds.into_iter().map(deployment_build_json).collect::<Vec<_>>(),
                    "nextPageToken": (!response.next_page_token.is_empty()).then_some(response.next_page_token),
                })
            })
        }
        "/flektor.admin.v1.HostAdminService/ListDeployments" => {
            let Some(product_scope) = deployment_product_scope(&value) else {
                return invalid_admin_request("productScope is required");
            };
            let mut request = GrpcRequest::new(admin::ListDeploymentsRequest {
                scope: Some(host_admin_scope()),
                product_scope: Some(product_scope),
                limit: u32::try_from(json_u64(&value, "limit").unwrap_or(25).clamp(1, 100))
                    .unwrap_or(100),
                page_token: json_string(&value, "pageToken").unwrap_or_default(),
            });
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
            client.list_deployments(request).await.map(|response| {
                let response = response.into_inner();
                serde_json::json!({
                    "builds": response.builds.into_iter().map(deployment_build_json).collect::<Vec<_>>(),
                    "nextPageToken": (!response.next_page_token.is_empty()).then_some(response.next_page_token),
                })
            })
        }
        "/flektor.admin.v1.HostAdminService/GetDeployment" => {
            let Some(product_scope) = deployment_product_scope(&value) else {
                return invalid_admin_request("productScope is required");
            };
            let Some(deployment) = json_string(&value, "deployment") else {
                return invalid_admin_request("deployment is required");
            };
            let mut request = GrpcRequest::new(admin::GetDeploymentRequest {
                scope: Some(host_admin_scope()),
                product_scope: Some(product_scope),
                deployment,
            });
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
            client.get_deployment(request).await.map(|response| {
                let response = response.into_inner();
                serde_json::json!({
                    "builds": response.builds.into_iter().map(deployment_build_json).collect::<Vec<_>>(),
                    "nextPageToken": (!response.next_page_token.is_empty()).then_some(response.next_page_token),
                })
            })
        }
        "/flektor.admin.v1.HostAdminService/SetBuildState" => {
            let Some(product_scope) = deployment_product_scope(&value) else {
                return invalid_admin_request("productScope is required");
            };
            let Some((command_id, expected_revision, reason)) = admin_command_metadata(&value)
            else {
                return invalid_admin_request("commandId and expectedRevision are required");
            };
            let (Some(deployment), Some(build_id), Some(build_state)) = (
                json_string(&value, "deployment"),
                json_string(&value, "buildId"),
                json_string(&value, "state"),
            ) else {
                return invalid_admin_request("deployment, buildId, and state are required");
            };
            let mut request = GrpcRequest::new(admin::SetBuildStateRequest {
                scope: Some(host_admin_scope()),
                command: Some(admin_command(command_id, expected_revision, reason)),
                product_scope: Some(product_scope),
                deployment,
                build_id,
                state: build_state,
            });
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
            client
                .set_build_state(request)
                .await
                .map(|response| admin_receipt_json(response.into_inner()))
        }
        "/flektor.admin.v1.HostAdminService/SetRolloutPolicy" => {
            let Some(product_scope) = deployment_product_scope(&value) else {
                return invalid_admin_request("productScope is required");
            };
            let Some((command_id, expected_revision, reason)) = admin_command_metadata(&value)
            else {
                return invalid_admin_request("commandId and expectedRevision are required");
            };
            let Some(workflow_id) = json_string(&value, "workflowId") else {
                return invalid_admin_request("workflowId is required");
            };
            let Some(policy) = value.get("policy").cloned() else {
                return invalid_admin_request("policy is required");
            };
            let Ok(policy) = json_value_to_proto(policy) else {
                return invalid_admin_request(
                    "policy contains a number outside the supported range",
                );
            };
            let Kind::StructValue(policy) = policy.kind.unwrap_or(Kind::NullValue(0)) else {
                return invalid_admin_request("policy must be a JSON object");
            };
            let mut request = GrpcRequest::new(admin::SetRolloutPolicyRequest {
                scope: Some(host_admin_scope()),
                command: Some(admin_command(command_id, expected_revision, reason)),
                product_scope: Some(product_scope),
                workflow_id,
                policy: Some(policy),
            });
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
            client
                .set_rollout_policy(request)
                .await
                .map(|response| admin_receipt_json(response.into_inner()))
        }
        "/flektor.admin.v1.HostAdminService/GetAdminReceipt" => {
            let Some(command_id) = json_string(&value, "commandId") else {
                return invalid_admin_request("commandId is required");
            };
            let mut request = GrpcRequest::new(admin::GetAdminReceiptRequest {
                scope: Some(host_admin_scope()),
                command_id,
            });
            request
                .metadata_mut()
                .insert("authorization", authorization);
            client
                .get_admin_receipt(request)
                .await
                .map(|response| admin_receipt_json(response.into_inner()))
        }
        _ => {
            return error_response(StatusCode::NOT_FOUND, "not_found", "Route not found");
        }
    };
    match result {
        Ok(value) => match serde_json::to_vec(&value) {
            Ok(body) if body.len() <= MAX_RESPONSE_BYTES => secure_response(
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from(body))
                    .unwrap_or_else(|_| {
                        error_response(
                            StatusCode::BAD_GATEWAY,
                            "internal",
                            "Host response could not be returned",
                        )
                    }),
            ),
            Ok(_) => error_response(
                StatusCode::BAD_GATEWAY,
                "resource_exhausted",
                "Host response exceeds the console limit",
            ),
            Err(_) => error_response(
                StatusCode::BAD_GATEWAY,
                "internal",
                "Host response could not be returned",
            ),
        },
        Err(status) => admin_status_response(&status),
    }
}

fn host_admin_scope() -> admin::HostAdminScope {
    admin::HostAdminScope {
        selector: Some(admin::host_admin_scope::Selector::Host(admin::HostScope {})),
    }
}

fn deployment_product_scope(value: &Value) -> Option<admin::DeploymentProductScope> {
    let scope = value.get("productScope")?;
    Some(admin::DeploymentProductScope {
        organization_id: json_string(scope, "organizationId")?,
        project_id: json_string(scope, "projectId")?,
        environment: json_string(scope, "environment")?,
    })
}

fn admin_command_metadata(value: &Value) -> Option<(String, u64, String)> {
    Some((
        json_string(value, "commandId")?,
        json_u64(value, "expectedRevision")?,
        json_string(value, "reason")
            .unwrap_or_else(|| "Operator action from Flektor Console".into()),
    ))
}

fn admin_command(
    command_id: String,
    expected_revision: u64,
    reason: String,
) -> admin::AdminCommandMetadata {
    admin::AdminCommandMetadata {
        command_id,
        expected_revision: Some(expected_revision),
        reason,
    }
}

fn json_string(value: &Value, key: &str) -> Option<String> {
    value.get(key)?.as_str().map(str::to_owned)
}

fn json_u64(value: &Value, key: &str) -> Option<u64> {
    value.get(key)?.as_u64()
}

fn worker_summary_json(worker: &admin::WorkerSummary) -> Value {
    serde_json::json!({
        "workerId": worker.worker_id,
        "generation": worker.generation,
        "buildId": worker.build_id,
        "draining": worker.draining,
        "availableSlots": worker.available_slots,
        "activeLeases": worker.active_leases,
        "capabilities": worker.capabilities,
        "protocolRange": worker.protocol_range,
        "lastSeen": worker.last_seen,
    })
}

fn deployment_build_json(build: admin::DeploymentBuild) -> Value {
    serde_json::json!({
        "organizationId": build.product_scope.as_ref().map(|scope| scope.organization_id.clone()),
        "projectId": build.product_scope.as_ref().map(|scope| scope.project_id.clone()),
        "environment": build.product_scope.as_ref().map(|scope| scope.environment.clone()),
        "deployment": build.deployment,
        "buildId": build.build_id,
        "contractDigest": build.contract_digest,
        "capabilities": build.capabilities,
        "workflows": build.workflows.into_iter().map(|workflow| serde_json::json!({
            "workflowId": workflow.workflow_id,
            "version": workflow.version,
            "manifestDigest": workflow.manifest_digest,
        })).collect::<Vec<_>>(),
        "protocolMinMajor": build.protocol_min_major,
        "protocolMaxExclusiveMajor": build.protocol_max_exclusive_major,
        "state": build.state,
        "revision": build.revision,
        "connectedWorkers": build.connected_workers,
        "createdAt": build.created_at,
        "updatedAt": build.updated_at,
    })
}

fn admin_receipt_json(receipt: admin::AdminReceipt) -> Value {
    let principal = serde_json::json!({
        "subject": receipt.actor_subject,
        "kind": receipt.actor_kind,
    });
    serde_json::json!({
        "scope": "host",
        "commandId": receipt.command_id,
        "expectedRevision": receipt.expected_revision,
        "principal": principal,
        "receipt": {
            "fingerprint": receipt.fingerprint,
            "state": admin::AdminCommandState::try_from(receipt.state)
                .map_or("unspecified", |state| state.as_str_name()),
            "appliedRevision": receipt.applied_revision,
            "actor": principal,
            "durable": receipt.durable,
            "rejection": receipt.rejection.map(|rejection| serde_json::json!({
                "code": rejection.code,
                "keys": rejection.keys,
            })),
            "pendingRestartPaths": receipt.pending_restart_paths,
        },
    })
}

fn json_value_to_proto(value: Value) -> Result<ProtoValue, ()> {
    let kind = match value {
        Value::Null => Kind::NullValue(0),
        Value::Bool(value) => Kind::BoolValue(value),
        Value::Number(value) => Kind::NumberValue(value.as_f64().ok_or(())?),
        Value::String(value) => Kind::StringValue(value),
        Value::Array(values) => Kind::ListValue(ListValue {
            values: values
                .into_iter()
                .map(json_value_to_proto)
                .collect::<Result<_, _>>()?,
        }),
        Value::Object(values) => Kind::StructValue(Struct {
            fields: values
                .into_iter()
                .map(|(key, value)| Ok((key, json_value_to_proto(value)?)))
                .collect::<Result<_, ()>>()?,
        }),
    };
    Ok(ProtoValue { kind: Some(kind) })
}

fn invalid_admin_request(message: &'static str) -> Response<Body> {
    error_response(StatusCode::BAD_REQUEST, "invalid_argument", message)
}

fn admin_status_response(status: &Status) -> Response<Body> {
    let (http_status, code) = match status.code() {
        Code::Unauthenticated => (StatusCode::UNAUTHORIZED, "unauthenticated"),
        Code::PermissionDenied => (StatusCode::FORBIDDEN, "permission_denied"),
        Code::InvalidArgument => (StatusCode::BAD_REQUEST, "invalid_argument"),
        Code::NotFound => (StatusCode::NOT_FOUND, "not_found"),
        Code::AlreadyExists => (StatusCode::CONFLICT, "already_exists"),
        Code::Aborted | Code::FailedPrecondition => (StatusCode::CONFLICT, "failed_precondition"),
        Code::DeadlineExceeded => (StatusCode::GATEWAY_TIMEOUT, "deadline_exceeded"),
        Code::ResourceExhausted => (StatusCode::TOO_MANY_REQUESTS, "resource_exhausted"),
        Code::Unavailable => (StatusCode::BAD_GATEWAY, "unavailable"),
        Code::Unimplemented => (StatusCode::NOT_IMPLEMENTED, "unimplemented"),
        _ => (StatusCode::BAD_GATEWAY, "internal"),
    };
    error_response(http_status, code, "Host administrative request failed")
}

fn bearer_header(headers: &HeaderMap) -> Option<HeaderValue> {
    let value = headers.get(AUTHORIZATION)?;
    let value_text = value.to_str().ok()?;
    let token = value_text.strip_prefix("Bearer ")?;
    (!token.is_empty() && token.trim() == token).then(|| value.clone())
}

fn static_response(
    status: StatusCode,
    content_type: &'static str,
    bytes: &'static [u8],
) -> Response<Body> {
    let response = Response::builder()
        .status(status)
        .header(CONTENT_TYPE, content_type)
        .body(Body::from(bytes))
        .unwrap_or_else(|_| Response::new(Body::empty()));
    secure_response(response)
}

fn json_response<T: Serialize>(status: StatusCode, value: &T) -> Response<Body> {
    let response = (status, Json(value)).into_response();
    secure_response(response)
}

fn error_response(status: StatusCode, code: &'static str, message: &'static str) -> Response<Body> {
    json_response(
        status,
        &serde_json::json!({"code": code, "message": message}),
    )
}

fn secure_response(mut response: Response<Body>) -> Response<Body> {
    let headers = response.headers_mut();
    headers.insert(
        HeaderName::from_static("content-security-policy"),
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'; form-action 'self'; object-src 'none'",
        ),
    );
    headers.insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        HeaderName::from_static("referrer-policy"),
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        HeaderName::from_static("permissions-policy"),
        HeaderValue::from_static("camera=(), microphone=(), geolocation=()"),
    );
    headers.insert(
        HeaderName::from_static("cache-control"),
        HeaderValue::from_static("no-store"),
    );
    response
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes as BodyToBytes;
    use std::error::Error;
    use std::future::pending as FuturePending;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::Arc;
    use std::time::Duration;

    use axum::body::{Body, Bytes, to_bytes};
    use axum::extract::Request;
    use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
    use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
    use axum::response::{IntoResponse, Response};
    use axum::routing::{any, get};
    use axum::{Json, Router};
    use flektor_host::transport_impl::flektor_admin_v1 as admin;
    use flektor_host::transport_impl::{CONTRACT_DIGEST, CONTRACT_VERSION};
    use serde_json::Value;
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;
    use tonic::{Code, Status};
    use tower::ServiceExt;

    use super::{
        ConsoleSettings, ConsoleState, SettingsError, admin_command, admin_command_metadata,
        admin_proxy, admin_receipt_json, admin_status_response, bearer_header,
        deployment_build_json, deployment_product_scope, host_admin_scope, json_string, json_u64,
        json_value_to_proto, router, worker_summary_json,
    };

    fn admin_state() -> Result<ConsoleState, Box<dyn Error>> {
        Ok(ConsoleState::with_admin_endpoint(
            "http://127.0.0.1:1/".parse()?,
            Some("http://127.0.0.1:1/".parse()?),
        )?)
    }

    fn admin_bearer() -> HeaderValue {
        HeaderValue::from_static("Bearer operator-token")
    }

    async fn response_value(response: Response<Body>) -> Result<Value, Box<dyn Error>> {
        let body = to_bytes(response.into_body(), 1024 * 1024).await?;
        Ok(serde_json::from_slice(&body)?)
    }

    #[tokio::test]
    async fn admin_proxy_rejects_invalid_credentials_json_and_routes() -> Result<(), Box<dyn Error>>
    {
        // Arrange
        let state = admin_state()?;
        let invalid_bearer = HeaderValue::from_bytes(b"Bearer operator-\xff")?;

        // Act
        let invalid_credential = admin_proxy(
            &state,
            "/flektor.admin.v1.HostAdminService/ListWorkers",
            &invalid_bearer,
            Bytes::from_static(b"{}"),
        )
        .await;
        let malformed_json = admin_proxy(
            &state,
            "/flektor.admin.v1.HostAdminService/ListWorkers",
            &admin_bearer(),
            Bytes::from_static(b"["),
        )
        .await;
        let non_object_json = admin_proxy(
            &state,
            "/flektor.admin.v1.HostAdminService/ListWorkers",
            &admin_bearer(),
            Bytes::from_static(b"[]"),
        )
        .await;
        let unknown_route = admin_proxy(
            &state,
            "/flektor.admin.v1.HostAdminService/Unknown",
            &admin_bearer(),
            Bytes::from_static(b"{}"),
        )
        .await;

        // Assert
        assert_eq!(invalid_credential.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(malformed_json.status(), StatusCode::BAD_REQUEST);
        assert_eq!(non_object_json.status(), StatusCode::BAD_REQUEST);
        assert_eq!(unknown_route.status(), StatusCode::NOT_FOUND);
        Ok(())
    }

    #[tokio::test]
    async fn admin_proxy_validates_scopes_commands_and_payloads() -> Result<(), Box<dyn Error>> {
        // Arrange
        let state = admin_state()?;
        let requests = [
            (
                "/flektor.admin.v1.HostAdminService/ListDeployments",
                r#"{}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/GetDeployment",
                r#"{"productScope":{"organizationId":"org","projectId":"project","environment":"test"}}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/GetDeployment",
                r#"{"productScope":{"organizationId":"org","projectId":"project"},"deployment":"stable"}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/SetBuildState",
                r#"{"productScope":{"organizationId":"org","projectId":"project","environment":"test"}}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/SetBuildState",
                r#"{"productScope":{"organizationId":"org","projectId":"project","environment":"test"},"commandId":"build-1","expectedRevision":4}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/SetRolloutPolicy",
                r#"{"productScope":{"organizationId":"org","projectId":"project","environment":"test"},"commandId":"rollout-1","expectedRevision":4}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/SetRolloutPolicy",
                r#"{"productScope":{"organizationId":"org","projectId":"project","environment":"test"},"commandId":"rollout-1","expectedRevision":4,"workflowId":"workflow"}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/SetRolloutPolicy",
                r#"{"productScope":{"organizationId":"org","projectId":"project","environment":"test"},"commandId":"rollout-1","expectedRevision":4,"workflowId":"workflow","policy":[]}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/GetAdminReceipt",
                r#"{}"#,
            ),
        ];

        // Act
        let mut responses = Vec::with_capacity(requests.len());
        for (path, body) in requests {
            responses.push(
                admin_proxy(&state, path, &admin_bearer(), Bytes::from(body.to_owned()))
                    .await
                    .status(),
            );
        }

        // Assert
        assert!(
            responses
                .iter()
                .all(|status| *status == StatusCode::BAD_REQUEST),
            "unexpected validation statuses: {responses:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn admin_proxy_dispatches_valid_requests_and_classifies_unavailable_host()
    -> Result<(), Box<dyn Error>> {
        // Arrange
        let state = admin_state()?;
        let requests = [
            ("/flektor.admin.v1.HostAdminService/ListWorkers", r#"{}"#),
            (
                "/flektor.admin.v1.HostAdminService/ListDeployments",
                r#"{"productScope":{"organizationId":"org","projectId":"project","environment":"test"}}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/GetDeployment",
                r#"{"productScope":{"organizationId":"org","projectId":"project","environment":"test"},"deployment":"stable"}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/SetBuildState",
                r#"{"productScope":{"organizationId":"org","projectId":"project","environment":"test"},"commandId":"build-1","expectedRevision":4,"deployment":"stable","buildId":"build-1","state":"active"}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/SetRolloutPolicy",
                r#"{"productScope":{"organizationId":"org","projectId":"project","environment":"test"},"commandId":"rollout-1","expectedRevision":4,"workflowId":"workflow","policy":{"percentage":25}}"#,
            ),
            (
                "/flektor.admin.v1.HostAdminService/GetAdminReceipt",
                r#"{"commandId":"build-1"}"#,
            ),
        ];

        // Act
        let mut statuses = Vec::with_capacity(requests.len());
        for (path, body) in requests {
            let response =
                admin_proxy(&state, path, &admin_bearer(), Bytes::from(body.to_owned())).await;
            statuses.push(response.status());
        }
        // Assert
        assert!(
            statuses
                .iter()
                .all(|status| *status == StatusCode::BAD_GATEWAY),
            "unexpected upstream statuses: {statuses:?}"
        );
        Ok(())
    }

    #[test]
    fn admin_json_helpers_preserve_scope_command_and_nested_values() {
        // Arrange
        let value = serde_json::json!({
            "productScope": {
                "organizationId": "org",
                "projectId": "project",
                "environment": "test"
            },
            "commandId": "cmd-1",
            "expectedRevision": 8,
            "reason": "rollout"
        });

        // Act
        let scope = deployment_product_scope(&value).expect("complete product scope");
        let metadata = admin_command_metadata(&value).expect("complete command metadata");
        let command = admin_command(metadata.0, metadata.1, metadata.2);
        let proto = json_value_to_proto(serde_json::json!({"enabled": true, "steps": [1, null]}))
            .expect("JSON values are representable");

        // Assert
        assert_eq!(scope.organization_id, "org");
        assert_eq!(scope.project_id, "project");
        assert_eq!(scope.environment, "test");
        assert_eq!(command.command_id, "cmd-1");
        assert_eq!(command.expected_revision, Some(8));
        assert_eq!(command.reason, "rollout");
        assert!(proto.kind.is_some());
        assert!(host_admin_scope().selector.is_some());
    }

    #[test]
    fn admin_json_helpers_handle_missing_fields_and_default_reason() {
        // Arrange
        let incomplete = serde_json::json!({"productScope":{"organizationId":"org"}});
        let without_reason = serde_json::json!({"commandId":"cmd-1","expectedRevision":2});
        let wrong_types = serde_json::json!({"name":4,"revision":"4"});

        // Act
        let scope = deployment_product_scope(&incomplete);
        let metadata = admin_command_metadata(&without_reason).expect("required command fields");

        // Assert
        assert!(scope.is_none());
        assert_eq!(metadata.2, "Operator action from Flektor Console");
        assert_eq!(json_string(&wrong_types, "name"), None);
        assert_eq!(json_u64(&wrong_types, "revision"), None);
    }

    #[test]
    fn worker_summary_json_preserves_worker_status_fields() {
        // Arrange
        let worker = admin::WorkerSummary {
            worker_id: "worker-1".into(),
            generation: 3,
            build_id: "build-1".into(),
            draining: true,
            available_slots: 2,
            active_leases: 4,
            capabilities: vec!["durable-activation".into()],
            protocol_range: ">=1,<2".into(),
            last_seen: "2026-10-26T12:00:00Z".into(),
        };

        // Act
        let value = worker_summary_json(&worker);

        // Assert
        assert_eq!(value["workerId"], "worker-1");
        assert_eq!(value["generation"], 3);
        assert_eq!(value["buildId"], "build-1");
        assert_eq!(value["draining"], true);
        assert_eq!(value["availableSlots"], 2);
        assert_eq!(value["activeLeases"], 4);
        assert_eq!(value["capabilities"][0], "durable-activation");
        assert_eq!(value["protocolRange"], ">=1,<2");
        assert_eq!(value["lastSeen"], "2026-10-26T12:00:00Z");
    }

    #[test]
    fn deployment_build_json_flattens_scope_and_workflow_metadata() {
        // Arrange
        let build = admin::DeploymentBuild {
            product_scope: Some(admin::DeploymentProductScope {
                organization_id: "org".into(),
                project_id: "project".into(),
                environment: "production".into(),
            }),
            deployment: "stable".into(),
            build_id: "build-1".into(),
            contract_digest: "sha256:abc".into(),
            capabilities: vec!["durable".into()],
            workflows: vec![admin::DeploymentWorkflow {
                workflow_id: "invoice".into(),
                version: "1.2.0".into(),
                manifest_digest: "sha256:def".into(),
            }],
            protocol_min_major: 1,
            protocol_max_exclusive_major: 2,
            state: "active".into(),
            revision: 7,
            connected_workers: 3,
            created_at: "created".into(),
            updated_at: "updated".into(),
        };

        // Act
        let value = deployment_build_json(build);

        // Assert
        assert_eq!(value["organizationId"], "org");
        assert_eq!(value["projectId"], "project");
        assert_eq!(value["environment"], "production");
        assert_eq!(value["deployment"], "stable");
        assert_eq!(value["contractDigest"], "sha256:abc");
        assert_eq!(value["workflows"][0]["workflowId"], "invoice");
        assert_eq!(value["workflows"][0]["manifestDigest"], "sha256:def");
        assert_eq!(value["protocolMinMajor"], 1);
        assert_eq!(value["protocolMaxExclusiveMajor"], 2);
        assert_eq!(value["revision"], 7);
        assert_eq!(value["connectedWorkers"], 3);
        assert_eq!(value["createdAt"], "created");
        assert_eq!(value["updatedAt"], "updated");
    }

    #[test]
    fn admin_receipt_json_preserves_actor_rejection_and_unknown_state() {
        // Arrange
        let receipt = admin::AdminReceipt {
            scope: Some(host_admin_scope()),
            command_id: "cmd-1".into(),
            fingerprint: "sha256:fingerprint".into(),
            state: i32::MAX,
            expected_revision: Some(8),
            applied_revision: None,
            actor_subject: "operator-1".into(),
            actor_kind: "user".into(),
            durable: true,
            rejection: Some(admin::AdminConfigRejection {
                code: "INVALID".into(),
                keys: vec!["limits.documentBytes".into()],
            }),
            pending_restart_paths: vec!["storage.path".into()],
        };

        // Act
        let value = admin_receipt_json(receipt);

        // Assert
        assert_eq!(value["scope"], "host");
        assert_eq!(value["commandId"], "cmd-1");
        assert_eq!(value["expectedRevision"], 8);
        assert_eq!(value["principal"]["subject"], "operator-1");
        assert_eq!(value["receipt"]["state"], "unspecified");
        assert_eq!(value["receipt"]["appliedRevision"], Value::Null);
        assert_eq!(value["receipt"]["durable"], true);
        assert_eq!(value["receipt"]["rejection"]["code"], "INVALID");
        assert_eq!(value["receipt"]["pendingRestartPaths"][0], "storage.path");
    }

    #[tokio::test]
    async fn admin_status_response_maps_public_error_classes() -> Result<(), Box<dyn Error>> {
        // Arrange
        let cases = [
            (
                Code::Unauthenticated,
                StatusCode::UNAUTHORIZED,
                "unauthenticated",
            ),
            (
                Code::PermissionDenied,
                StatusCode::FORBIDDEN,
                "permission_denied",
            ),
            (
                Code::InvalidArgument,
                StatusCode::BAD_REQUEST,
                "invalid_argument",
            ),
            (Code::NotFound, StatusCode::NOT_FOUND, "not_found"),
            (Code::AlreadyExists, StatusCode::CONFLICT, "already_exists"),
            (Code::Aborted, StatusCode::CONFLICT, "failed_precondition"),
            (
                Code::FailedPrecondition,
                StatusCode::CONFLICT,
                "failed_precondition",
            ),
            (
                Code::DeadlineExceeded,
                StatusCode::GATEWAY_TIMEOUT,
                "deadline_exceeded",
            ),
            (
                Code::ResourceExhausted,
                StatusCode::TOO_MANY_REQUESTS,
                "resource_exhausted",
            ),
            (Code::Unavailable, StatusCode::BAD_GATEWAY, "unavailable"),
            (
                Code::Unimplemented,
                StatusCode::NOT_IMPLEMENTED,
                "unimplemented",
            ),
            (Code::Internal, StatusCode::BAD_GATEWAY, "internal"),
        ];

        // Act
        let mut results = Vec::with_capacity(cases.len());
        for (code, expected_status, expected_code) in cases {
            let response = admin_status_response(&Status::new(code, "private details"));
            let actual_status = response.status();
            let disables_caching = response.headers()["cache-control"] == "no-store";
            let body = response_value(response).await?;
            results.push((
                actual_status,
                expected_status,
                expected_code,
                disables_caching,
                body,
            ));
        }

        // Assert
        for (actual_status, expected_status, code, disables_caching, body) in results {
            assert_eq!(actual_status, expected_status);
            assert!(disables_caching);
            assert_eq!(body["code"], code);
            assert_ne!(body["message"], "private details");
        }
        Ok(())
    }

    #[tokio::test]
    async fn proxy_rejects_missing_credentials_without_contacting_the_host()
    -> Result<(), Box<dyn Error>> {
        // Arrange
        let state = ConsoleState::new("http://127.0.0.1:1/".parse()?)?;
        let app = router(state);
        let request = Request::builder()
            .method("POST")
            .uri("/flektor.control.v1.ControlService/QueryExecutions")
            .header("content-type", "application/json")
            .body(Body::from("{}"))?;

        // Act
        let response = app.oneshot(request).await?;

        // Assert
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        Ok(())
    }

    #[tokio::test]
    async fn admin_routes_require_a_bearer_and_configured_endpoint() -> Result<(), Box<dyn Error>> {
        // Arrange
        let app = router(ConsoleState::new("http://127.0.0.1:1/".parse()?)?);
        let path = "/flektor.admin.v1.HostAdminService/ListWorkers";
        let missing_bearer = Request::builder()
            .method("POST")
            .uri(path)
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))?;
        let unconfigured = Request::builder()
            .method("POST")
            .uri(path)
            .header(CONTENT_TYPE, "application/json")
            .header(AUTHORIZATION, "Bearer admin-token")
            .body(Body::from("{}"))?;

        // Act
        let missing_bearer_response = app.clone().oneshot(missing_bearer).await?;
        let unconfigured_response = app.oneshot(unconfigured).await?;

        // Assert
        assert_eq!(missing_bearer_response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unconfigured_response.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        Ok(())
    }

    #[tokio::test]
    async fn proxy_forwards_control_json_and_bearer_to_the_fixed_host() -> Result<(), Box<dyn Error>>
    {
        // Arrange
        let captured = Arc::new(Mutex::new(None::<(String, String, Value)>));
        let captured_by_host = Arc::clone(&captured);
        let host = Router::new().fallback(any(move |request: Request<Body>| {
            let captured = Arc::clone(&captured_by_host);
            async move {
                let path = request.uri().path().to_owned();
                let authorization = request
                    .headers()
                    .get(AUTHORIZATION)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                let body = BodyToBytes(request.into_body(), 1024).await;
                if let Ok(body) = body
                    && let Ok(json) = serde_json::from_slice(&body)
                {
                    *captured.lock().await = Some((path, authorization, json));
                }
                Json(serde_json::json!({"executions": [], "nextCursor": "next", "consistency": {"indexedThrough": "12", "lagMs": "50"}})).into_response()
            }
        }));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let host_address = listener.local_addr()?;
        let host_task = tokio::spawn(async move { axum::serve(listener, host).await });
        let state = ConsoleState::new(format!("http://{host_address}/").parse()?)?;
        let app = router(state);
        let request = Request::builder()
            .method("POST")
            .uri("/flektor.control.v1.ControlService/QueryExecutions?scope=tenant")
            .header("content-type", "application/json")
            .header("connect-protocol-version", "1")
            .header(AUTHORIZATION, "Bearer operator-token")
            .body(Body::from(
                r#"{"scope":{"namespace":"tenant","environment":"test"},"pageSize":25}"#,
            ))?;

        // Act
        let response = app.clone().oneshot(request).await?;
        let response_body = BodyToBytes(response.into_body(), 1024).await?;
        let captured_request = captured.lock().await.clone();

        // Assert
        assert_eq!(
            response_body,
            r#"{"consistency":{"indexedThrough":"12","lagMs":"50"},"executions":[],"nextCursor":"next"}"#
        );
        assert_eq!(
            captured_request,
            Some((
                "/flektor.control.v1.ControlService/QueryExecutions".into(),
                "Bearer operator-token".into(),
                serde_json::json!({"scope":{"namespace":"tenant","environment":"test"},"pageSize":25})
            ))
        );

        // Arrange
        let schedule_request = Request::builder()
            .method("POST")
            .uri("/flektor.control.v1.ControlService/PauseSchedule")
            .header("content-type", "application/json")
            .header(AUTHORIZATION, "Bearer operator-token")
            .body(Body::from(
                r#"{"scope":{"namespace":"tenant","environment":"test"},"scheduleId":"nightly","expectedRevision":"4","commandId":"pause-1"}"#,
            ))?;

        // Act
        let schedule_response = app.oneshot(schedule_request).await?;
        let schedule_body = BodyToBytes(schedule_response.into_body(), 1024).await?;
        let captured_schedule = captured.lock().await.clone();
        host_task.abort();
        let _ = host_task.await;

        // Assert
        assert_eq!(schedule_body, response_body);
        assert_eq!(
            captured_schedule,
            Some((
                "/flektor.control.v1.ControlService/PauseSchedule".into(),
                "Bearer operator-token".into(),
                serde_json::json!({
                    "scope":{"namespace":"tenant","environment":"test"},
                    "scheduleId":"nightly",
                    "expectedRevision":"4",
                    "commandId":"pause-1"
                })
            ))
        );
        Ok(())
    }

    #[tokio::test]
    async fn proxy_rejects_unlisted_host_methods() -> Result<(), Box<dyn Error>> {
        // Arrange
        let state = ConsoleState::new("http://127.0.0.1:1/".parse()?)?;
        let app = router(state);
        let request = Request::builder()
            .method("POST")
            .uri("/flektor.control.v1.ControlService/ApplyMigration")
            .header("content-type", "application/json")
            .header(AUTHORIZATION, "Bearer operator-token")
            .body(Body::from("{}"))?;

        // Act
        let response = app.oneshot(request).await?;

        // Assert
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        Ok(())
    }

    #[tokio::test]
    async fn static_assets_are_served_with_security_headers_and_without_caching()
    -> Result<(), Box<dyn Error>> {
        // Arrange
        let app = router(ConsoleState::new("http://127.0.0.1:1/".parse()?)?);
        let routes = [
            ("/", "text/html; charset=utf-8"),
            ("/assets/console.js", "text/javascript; charset=utf-8"),
            ("/assets/console.css", "text/css; charset=utf-8"),
        ];

        // Act / Assert
        for (uri, expected_content_type) in routes {
            let request = Request::builder().uri(uri).body(Body::empty())?;
            let response = app.clone().oneshot(request).await?;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[CONTENT_TYPE], expected_content_type);
            assert_eq!(response.headers()["cache-control"], "no-store");
            assert_eq!(response.headers()["x-content-type-options"], "nosniff");
            assert!(
                response.headers()["content-security-policy"]
                    .to_str()?
                    .contains("default-src 'self'")
            );
            assert_eq!(response.headers()["referrer-policy"], "no-referrer");
        }
        Ok(())
    }

    #[tokio::test]
    async fn readyz_reflects_the_host_readiness_without_exposing_its_body()
    -> Result<(), Box<dyn Error>> {
        // Arrange
        let host = Router::new().route("/readyz", get(|| async { StatusCode::NO_CONTENT }));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let host_address = listener.local_addr()?;
        let host_task = tokio::spawn(async move { axum::serve(listener, host).await });
        let app = router(ConsoleState::new(
            format!("http://{host_address}/").parse()?,
        )?);
        let request = Request::builder().uri("/readyz").body(Body::empty())?;

        // Act
        let response = app.oneshot(request).await?;
        let body = BodyToBytes(response.into_body(), 1024).await?;
        host_task.abort();
        let _ = host_task.await;

        // Assert
        let value: Value = serde_json::from_slice(&body)?;
        assert_eq!(value["status"], "ready");
        assert_eq!(value["version"], env!("CARGO_PKG_VERSION"));
        Ok(())
    }

    #[tokio::test]
    async fn proxy_rejects_invalid_method_content_type_bearer_and_oversized_request()
    -> Result<(), Box<dyn Error>> {
        // Arrange
        let app = router(ConsoleState::new("http://127.0.0.1:0/".parse()?)?);
        let path = "/flektor.control.v1.ControlService/QueryExecutions";
        let requests = [
            Request::builder()
                .method(Method::GET)
                .uri(path)
                .header(AUTHORIZATION, "Bearer token")
                .body(Body::empty())?,
            Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(AUTHORIZATION, "Bearer token")
                .body(Body::from("{}"))?,
            Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(AUTHORIZATION, "Bearer token")
                .header(CONTENT_TYPE, "text/plain")
                .body(Body::from("{}"))?,
            Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(AUTHORIZATION, "bearer token")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))?,
            Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(AUTHORIZATION, "Bearer token")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(vec![b'x'; 8 * 1024 * 1024 + 1]))?,
        ];
        let expected = [
            StatusCode::METHOD_NOT_ALLOWED,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            StatusCode::UNAUTHORIZED,
            StatusCode::PAYLOAD_TOO_LARGE,
        ];

        // Act / Assert
        for (request, expected_status) in requests.into_iter().zip(expected) {
            let response = app.clone().oneshot(request).await?;
            assert_eq!(response.status(), expected_status);
        }
        Ok(())
    }

    #[tokio::test]
    async fn proxy_reports_uncertain_timeouts_and_unavailable_hosts() -> Result<(), Box<dyn Error>>
    {
        // Arrange
        let host = Router::new().fallback(any(|| async { FuturePending::<StatusCode>().await }));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let host_address = listener.local_addr()?;
        let host_task = tokio::spawn(async move { axum::serve(listener, host).await });
        let timeout_state = ConsoleState::with_timeout(
            format!("http://{host_address}/").parse()?,
            Duration::from_millis(10),
        )?;
        let request = Request::builder()
            .method(Method::POST)
            .uri("/flektor.control.v1.ControlService/QueryExecutions")
            .header(AUTHORIZATION, "Bearer token")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))?;

        // Act
        let timeout_response = router(timeout_state).oneshot(request).await?;
        let unreachable_request = Request::builder()
            .method(Method::POST)
            .uri("/flektor.control.v1.ControlService/QueryExecutions")
            .header(AUTHORIZATION, "Bearer token")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))?;
        let unavailable_response = router(ConsoleState::new("http://127.0.0.1:0/".parse()?)?)
            .oneshot(unreachable_request)
            .await?;
        host_task.abort();
        let _ = host_task.await;

        // Assert
        assert_eq!(timeout_response.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(unavailable_response.status(), StatusCode::BAD_GATEWAY);
        Ok(())
    }

    #[tokio::test]
    async fn proxy_stops_when_the_host_response_exceeds_the_limit() -> Result<(), Box<dyn Error>> {
        // Arrange
        let host = Router::new().fallback(any(|| async {
            Body::from(vec![b'x'; 16 * 1024 * 1024 + 1])
        }));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let host_address = listener.local_addr()?;
        let host_task = tokio::spawn(async move { axum::serve(listener, host).await });
        let app = router(ConsoleState::new(
            format!("http://{host_address}/").parse()?,
        )?);
        let request = Request::builder()
            .method(Method::POST)
            .uri("/flektor.control.v1.ControlService/QueryExecutions")
            .header(AUTHORIZATION, "Bearer token")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))?;

        // Act
        let response = app.oneshot(request).await?;
        let status = response.status();
        let body = BodyToBytes(response.into_body(), 1024).await?;
        host_task.abort();
        let _ = host_task.await;

        // Assert
        let value: Value = serde_json::from_slice(&body)?;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(value["code"], "resource_exhausted");
        Ok(())
    }

    #[test]
    fn non_loopback_listener_requires_external_tls() -> Result<(), Box<dyn Error>> {
        // Arrange
        let settings = ConsoleSettings {
            listen: (IpAddr::V4(Ipv4Addr::UNSPECIFIED), 7070).into(),
            host_endpoint: "https://host.example/".parse()?,
            admin_endpoint: None,
            tls_terminated: false,
            authentication_terminated: true,
        };

        // Act
        let result = settings.validate();

        // Assert
        assert!(matches!(result, Err(SettingsError::ExternalTlsRequired)));
        Ok(())
    }

    #[test]
    fn non_loopback_listener_requires_external_authentication() -> Result<(), Box<dyn Error>> {
        // Arrange
        let settings = ConsoleSettings {
            listen: (IpAddr::V4(Ipv4Addr::UNSPECIFIED), 7070).into(),
            host_endpoint: "https://host.example/".parse()?,
            admin_endpoint: None,
            tls_terminated: true,
            authentication_terminated: false,
        };

        // Act
        let result = settings.validate();

        // Assert
        assert!(matches!(
            result,
            Err(SettingsError::ExternalAuthenticationRequired)
        ));
        Ok(())
    }

    #[test]
    fn settings_parse_defaults_and_reject_invalid_values() -> Result<(), Box<dyn Error>> {
        // Arrange / Act
        let defaulted =
            ConsoleSettings::from_values(None, Some("https://host.example/"), None, None, None)?;
        let missing_host = ConsoleSettings::from_values(None, None, None, None, None);
        let invalid_listen = ConsoleSettings::from_values(
            Some("not-an-address"),
            Some("https://host.example/"),
            None,
            None,
            None,
        );
        let invalid_host =
            ConsoleSettings::from_values(None, Some("https://host.example/path"), None, None, None);
        let insecure_remote_admin = ConsoleSettings::from_values(
            None,
            Some("https://host.example/"),
            Some("http://admin.example/"),
            None,
            None,
        );
        let public_listener = ConsoleSettings::from_values(
            Some("0.0.0.0:7070"),
            Some("https://host.example/"),
            None,
            Some("true"),
            Some("TRUE"),
        )?;

        // Assert
        assert_eq!(defaulted.listen.to_string(), "127.0.0.1:7070");
        assert!(matches!(
            missing_host,
            Err(SettingsError::MissingHostEndpoint)
        ));
        assert!(matches!(
            invalid_listen,
            Err(SettingsError::InvalidListenAddress)
        ));
        assert!(matches!(
            invalid_host,
            Err(SettingsError::InvalidHostEndpoint)
        ));
        assert!(matches!(
            insecure_remote_admin,
            Err(SettingsError::AdminTlsRequired)
        ));
        assert!(public_listener.tls_terminated && public_listener.authentication_terminated);
        Ok(())
    }

    #[tokio::test]
    async fn console_info_reports_contract_bundle_and_admin_configuration()
    -> Result<(), Box<dyn Error>> {
        // Arrange
        let host_endpoint = "https://host.example/".parse()?;
        let admin_endpoint = Some("http://127.0.0.1:50052/".parse()?);
        let state = ConsoleState::with_admin_endpoint(host_endpoint, admin_endpoint)?;
        let app = router(state);
        let request = Request::builder()
            .uri("/console-info")
            .body(Body::empty())?;

        // Act
        let response = app.oneshot(request).await?;
        let body = BodyToBytes(response.into_body(), 1024).await?;
        let value: Value = serde_json::from_slice(&body)?;

        // Assert
        assert_eq!(value["adminEnabled"], true);
        assert_eq!(value["contractVersion"], CONTRACT_VERSION);
        assert_eq!(value["contractDigest"], CONTRACT_DIGEST);
        Ok(())
    }

    #[test]
    fn bearer_header_requires_exact_nonempty_bearer_syntax() -> Result<(), Box<dyn Error>> {
        // Arrange
        let mut valid = HeaderMap::new();
        valid.insert(AUTHORIZATION, "Bearer token".parse()?);
        let mut empty = HeaderMap::new();
        empty.insert(AUTHORIZATION, "Bearer ".parse()?);
        let mut lower_case = HeaderMap::new();
        lower_case.insert(AUTHORIZATION, "bearer token".parse()?);
        let mut padded = HeaderMap::new();
        padded.insert(AUTHORIZATION, "Bearer token ".parse()?);

        // Act / Assert
        assert_eq!(bearer_header(&valid), Some("Bearer token".parse()?));
        assert!(bearer_header(&empty).is_none());
        assert!(bearer_header(&lower_case).is_none());
        assert!(bearer_header(&padded).is_none());
        Ok(())
    }

    #[tokio::test]
    async fn healthz_reports_console_version_without_caching() -> Result<(), Box<dyn Error>> {
        // Arrange
        let state = ConsoleState::new("http://127.0.0.1:1/".parse()?)?;
        let app = router(state);
        let request = Request::builder().uri("/healthz").body(Body::empty())?;

        // Act
        let response = app.oneshot(request).await?;
        let body = BodyToBytes(response.into_body(), 1024).await?;
        let value: Value = serde_json::from_slice(&body)?;

        // Assert
        assert_eq!(value["status"], "ok");
        assert_eq!(value["version"], env!("CARGO_PKG_VERSION"));
        Ok(())
    }
}
