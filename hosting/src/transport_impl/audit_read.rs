//! Authenticated HTTP/JSON query surface for business audit records.
//!
//! This router is mounted separately from ControlService. The consuming Host supplies the
//! authenticator, authorization policy, and tenant-scoped audit store through
//! [`AuditExternalQueryServicePort`].

use crate::contracts::ports::{
    AuditError, AuditExternalQueryError, AuditExternalQueryServicePort, AuditQuery,
};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Serialize;
use std::sync::Arc;

const MAX_AUDIT_QUERY_REQUEST_BYTES: usize = 16 * 1024;

#[derive(Clone)]
struct AuditReadHttpState {
    service: Arc<dyn AuditExternalQueryServicePort>,
}

/// Build a router that exposes `POST /audit/v1/events/query` independently from ControlService.
///
/// The supplied service authenticates bearer tokens and derives tenant scope from its trusted
/// principal resolver. A consumer chooses where to mount the returned routes and what network
/// listener to expose.
pub fn audit_query_router(service: Arc<dyn AuditExternalQueryServicePort>) -> Router {
    Router::new()
        .route("/audit/v1/events/query", post(query_audit_events))
        .with_state(AuditReadHttpState { service })
}

async fn query_audit_events(
    State(state): State<AuditReadHttpState>,
    request: Request<Body>,
) -> Response {
    let (parts, body) = request.into_parts();
    let Some(token) = bearer_token(&parts.headers) else {
        return AuditReadHttpError::unauthenticated().into_response();
    };
    let principal = match state.service.authenticate(token).await {
        Ok(principal) => principal,
        Err(error) => return AuditReadHttpError::from(error).into_response(),
    };

    let body = match to_bytes(body, MAX_AUDIT_QUERY_REQUEST_BYTES).await {
        Ok(body) => body,
        Err(_) => {
            return AuditReadHttpError::query_invalid("audit query body exceeds 16 KiB")
                .into_response();
        }
    };
    let query: AuditQuery = match serde_json::from_slice(&body) {
        Ok(query) => query,
        Err(_) => {
            return AuditReadHttpError::query_invalid(
                "request does not match the audit query schema",
            )
            .into_response();
        }
    };
    match state.service.query_authenticated(&principal, query).await {
        Ok(page) => axum::Json(page).into_response(),
        Err(error) => AuditReadHttpError::from(error).into_response(),
    }
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get("authorization")?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    (scheme.eq_ignore_ascii_case("bearer")
        && !token.is_empty()
        && !token.bytes().any(|byte| byte.is_ascii_whitespace()))
    .then_some(token)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AuditReadHttpErrorBody {
    scope: &'static str,
    code: &'static str,
    category: &'static str,
    message: String,
}

struct AuditReadHttpError {
    status: StatusCode,
    body: AuditReadHttpErrorBody,
}

impl AuditReadHttpError {
    fn unauthenticated() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            body: AuditReadHttpErrorBody {
                scope: "engine",
                code: "AUTHORIZATION_DENIED",
                category: "authorization",
                message: "valid bearer authentication is required".into(),
            },
        }
    }

    fn query_invalid(message: &'static str) -> Self {
        Self::audit(
            StatusCode::BAD_REQUEST,
            "validation",
            "AUDIT_QUERY_INVALID",
            message,
        )
    }

    fn audit(
        status: StatusCode,
        category: &'static str,
        code: &'static str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status,
            body: AuditReadHttpErrorBody {
                scope: "engine",
                code,
                category,
                message: message.into(),
            },
        }
    }
}

impl From<AuditExternalQueryError> for AuditReadHttpError {
    fn from(error: AuditExternalQueryError) -> Self {
        match error {
            AuditExternalQueryError::Unauthenticated => Self::unauthenticated(),
            AuditExternalQueryError::Audit(AuditError::AuthorizationDenied) => Self::audit(
                StatusCode::FORBIDDEN,
                "authorization",
                "AUTHORIZATION_DENIED",
                "audit query is not authorized",
            ),
            AuditExternalQueryError::Audit(AuditError::AuthorizationUnavailable) => Self::audit(
                StatusCode::SERVICE_UNAVAILABLE,
                "transient",
                "AUTHORIZATION_UNAVAILABLE",
                "audit query authorization is unavailable",
            ),
            AuditExternalQueryError::Audit(AuditError::StorageUnavailable) => Self::audit(
                StatusCode::SERVICE_UNAVAILABLE,
                "transient",
                "AUDIT_STORAGE_UNAVAILABLE",
                "audit storage is unavailable",
            ),
            AuditExternalQueryError::Audit(error @ AuditError::EventConflict) => Self::audit(
                StatusCode::CONFLICT,
                "conflict",
                error.code(),
                error.to_string(),
            ),
            AuditExternalQueryError::Audit(error) => Self::audit(
                StatusCode::BAD_REQUEST,
                "validation",
                error.code(),
                error.to_string(),
            ),
        }
    }
}

impl IntoResponse for AuditReadHttpError {
    fn into_response(self) -> Response {
        (self.status, axum::Json(self.body)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::audit_query_router;
    use crate::contracts::ports::{
        AuditActor, AuditError, AuditEventPage, AuditExternalPrincipal, AuditExternalQueryError,
        AuditExternalQueryServicePort, AuditQuery,
    };
    use async_trait::async_trait;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use serde_json::{Value, json};
    use std::sync::Arc;
    use tower::ServiceExt;

    struct FixedQueryService {
        authenticated: bool,
        authorized: bool,
    }

    #[async_trait]
    impl AuditExternalQueryServicePort for FixedQueryService {
        async fn authenticate(
            &self,
            _bearer_token: &str,
        ) -> Result<AuditExternalPrincipal, AuditExternalQueryError> {
            if !self.authenticated {
                return Err(AuditExternalQueryError::Unauthenticated);
            }
            Ok(AuditExternalPrincipal {
                tenant_id: "tenant-a".into(),
                actor: AuditActor {
                    r#type: "user".into(),
                    id: "support-user".into(),
                },
            })
        }

        async fn query_authenticated(
            &self,
            _principal: &AuditExternalPrincipal,
            _query: AuditQuery,
        ) -> Result<AuditEventPage, AuditExternalQueryError> {
            if !self.authorized {
                return Err(AuditError::AuthorizationDenied.into());
            }
            Ok(AuditEventPage {
                events: Vec::new(),
                next_cursor: None,
            })
        }
    }

    fn service(authenticated: bool, authorized: bool) -> Arc<dyn AuditExternalQueryServicePort> {
        Arc::new(FixedQueryService {
            authenticated,
            authorized,
        })
    }

    #[tokio::test]
    async fn audit_query_route_requires_bearer_authentication_and_returns_typed_page() {
        // Arrange
        let router = audit_query_router(service(true, true));
        let request = Request::builder()
            .method("POST")
            .uri("/audit/v1/events/query")
            .header("authorization", "Bearer valid-token")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .expect("query request");

        // Act
        let response = router.oneshot(request).await.expect("HTTP response");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 16 * 1024)
            .await
            .expect("response body");
        let body: Value = serde_json::from_slice(&bytes).expect("JSON response");

        // Assert
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"events": []}));
    }

    #[tokio::test]
    async fn audit_query_route_denies_missing_credentials_and_forbidden_principals() {
        // Arrange
        let missing_auth = Request::builder()
            .method("POST")
            .uri("/audit/v1/events/query")
            .body(Body::from("{}"))
            .expect("unauthenticated request");
        let forbidden = Request::builder()
            .method("POST")
            .uri("/audit/v1/events/query")
            .header("authorization", "Bearer valid-token")
            .body(Body::from("{}"))
            .expect("forbidden request");
        let unauthenticated_router = audit_query_router(service(false, true));
        let forbidden_router = audit_query_router(service(true, false));

        // Act
        let unauthenticated = unauthenticated_router
            .oneshot(missing_auth)
            .await
            .expect("unauthenticated response");
        let unauthenticated_status = unauthenticated.status();
        let unauthenticated_bytes = to_bytes(unauthenticated.into_body(), 16 * 1024)
            .await
            .expect("unauthenticated body");
        let unauthenticated_body: Value =
            serde_json::from_slice(&unauthenticated_bytes).expect("unauthenticated JSON");
        let forbidden = forbidden_router
            .oneshot(forbidden)
            .await
            .expect("forbidden response");
        let forbidden_status = forbidden.status();
        let forbidden_bytes = to_bytes(forbidden.into_body(), 16 * 1024)
            .await
            .expect("forbidden body");
        let forbidden_body: Value =
            serde_json::from_slice(&forbidden_bytes).expect("forbidden JSON");

        // Assert
        assert_eq!(unauthenticated_status, StatusCode::UNAUTHORIZED);
        assert_eq!(unauthenticated_body["code"], "AUTHORIZATION_DENIED");
        assert_eq!(forbidden_status, StatusCode::FORBIDDEN);
        assert_eq!(forbidden_body["code"], "AUTHORIZATION_DENIED");
    }

    #[tokio::test]
    async fn audit_query_route_rejects_invalid_payloads_without_echoing_them() {
        // Arrange
        let router = audit_query_router(service(true, true));
        let secret_like_payload = r#"{"tenantId":"tenant-b","token":"do-not-echo"}"#;
        let request = Request::builder()
            .method("POST")
            .uri("/audit/v1/events/query")
            .header("authorization", "Bearer valid-token")
            .body(Body::from(secret_like_payload))
            .expect("invalid query request");

        // Act
        let response = router.oneshot(request).await.expect("HTTP response");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 16 * 1024)
            .await
            .expect("response body");

        // Assert
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(String::from_utf8_lossy(&bytes).contains("AUDIT_QUERY_INVALID"));
        assert!(
            !bytes
                .windows(b"do-not-echo".len())
                .any(|window| window == b"do-not-echo")
        );
    }
}
