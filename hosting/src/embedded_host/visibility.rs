use chrono::{DateTime, Duration, Utc};
use flektor_contracts::domain::context::{Principal, PrincipalKind, ProductScope};
use flektor_contracts::domain::error::{ErrorCode, ErrorPhase, FlektorError};
use flektor_contracts::ports::{
    AuthorizationDecision, AuthorizationPermission, AuthorizationRequest, AuthorizationResource,
    DEFAULT_VISIBILITY_QUERY_PAGE_SIZE, IndexedExecutionSummary, VerifiedIdentity,
    VisibilityAttributeOperator, VisibilityAttributeTerm, VisibilityAttributeValue,
    VisibilityConfig, VisibilityConsistency, VisibilityCount, VisibilityFilter, VisibilityOrder,
    VisibilityOrderDirection, VisibilityOrderKey, VisibilityQuery, VisibilityQueryError,
    VisibilityQueryPage, VisibilityTimeRange,
};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::EmbeddedControlHost;
use super::batch_recovery::BatchExecutionAuthority;
use crate::engine_core::internal;
use crate::engine_core::internal::{ControlScope, ExecutionRef};
use crate::protocol_impl::control::CONTROL_PROTOCOL;
use crate::protocol_impl::control::{ControlError, ControlErrorCode, ControlRequestContext};
use crate::protocol_impl::embedded_host::conversion::core_error;
use crate::protocol_impl::flektor_control_v1 as pb;

impl EmbeddedControlHost {
    pub(super) async fn authorize_control_scope(
        &self,
        context: &ControlRequestContext,
        scope: &ControlScope,
        permission: AuthorizationPermission,
        operation: &'static str,
    ) -> Result<VerifiedIdentity, ControlError> {
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        self.authorize_scope(context, &product_scope, permission, operation)
            .await
    }

    pub(super) fn visibility_config(&self) -> Result<VisibilityConfig, ControlError> {
        let config = self
            .runtime_config
            .try_config()
            .map_err(|_| query_error(VisibilityQueryError::Unavailable))?;
        if !config.visibility.enabled {
            return Err(query_error(VisibilityQueryError::Unavailable));
        }
        Ok(config.visibility)
    }

    pub(super) async fn authorize_visibility(
        &self,
        context: &ControlRequestContext,
        scope: &ProductScope,
        operation: &'static str,
    ) -> Result<VerifiedIdentity, ControlError> {
        self.authorize_scope(
            context,
            scope,
            AuthorizationPermission::WorkflowRead,
            operation,
        )
        .await
        .map_err(Self::visibility_authorization_error)
    }

    pub(super) async fn authorize_scope(
        &self,
        context: &ControlRequestContext,
        scope: &ProductScope,
        permission: AuthorizationPermission,
        operation: &'static str,
    ) -> Result<VerifiedIdentity, ControlError> {
        let identity = self.verify_control_identity(context).await?;
        self.authorize_verified_scope(&identity, scope, permission, operation)
            .await?;
        Ok(identity)
    }

    pub(super) async fn authorize_verified_control_scope(
        &self,
        identity: &VerifiedIdentity,
        scope: &ControlScope,
        permission: AuthorizationPermission,
        operation: &'static str,
    ) -> Result<(), ControlError> {
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        self.authorize_verified_scope(identity, &product_scope, permission, operation)
            .await
    }

    pub(super) async fn authorize_verified_scope(
        &self,
        identity: &VerifiedIdentity,
        scope: &ProductScope,
        permission: AuthorizationPermission,
        operation: &'static str,
    ) -> Result<(), ControlError> {
        let built_in_allowed = self
            .scope_grants_for_identity(identity)
            .is_some_and(|grants| grants.iter().any(|grant| grant.allows(permission, scope)));
        self.authorize_principal_scope(
            &identity.principal,
            scope,
            permission,
            operation,
            built_in_allowed,
        )
        .await
    }

    async fn authorize_principal_scope(
        &self,
        principal: &Principal,
        scope: &ProductScope,
        permission: AuthorizationPermission,
        operation: &'static str,
        built_in_allowed: bool,
    ) -> Result<(), ControlError> {
        let authorization = {
            let runtime = self.runtime.read().await;
            runtime.host().authorization_port().cloned()
        };
        if let Some(authorization) = authorization {
            let request = AuthorizationRequest {
                principal: principal.clone(),
                scope: scope.clone(),
                permission,
                resource: AuthorizationResource::new("control_operation", operation)
                    .map_err(|_| Self::scope_authorization_unavailable())?,
                correlation_id: format!("control-{operation}"),
            };
            return match authorization.authorize(request).await {
                Ok(decision @ AuthorizationDecision::Allow { .. }) => {
                    decision
                        .validate_for(permission)
                        .map_err(|_| Self::scope_authorization_unavailable())?;
                    Ok(())
                }
                Ok(AuthorizationDecision::Deny { .. }) => {
                    Err(Self::scope_permission_denied(permission, scope))
                }
                Err(error) if error.code == ErrorCode::AuthorizationDenied => {
                    Err(Self::scope_permission_denied(permission, scope))
                }
                Err(_) => Err(Self::scope_authorization_unavailable()),
            };
        }

        if built_in_allowed {
            Ok(())
        } else {
            Err(Self::scope_permission_denied(permission, scope))
        }
    }

    fn scope_permission_denied(
        permission: AuthorizationPermission,
        scope: &ProductScope,
    ) -> ControlError {
        let message = "scope authorization is denied";
        let mut error = ControlError::new(ControlErrorCode::PermissionDenied, message);
        error.envelope = Box::new(
            FlektorError::new(
                ErrorCode::AuthorizationDenied,
                ErrorPhase::Planning,
                message,
            )
            .with_details_object(json!({
                "permission": permission.as_str(),
                "organization": scope.organization_id,
            })),
        );
        error
    }

    fn scope_authorization_unavailable() -> ControlError {
        let message = "scope authorization is unavailable";
        ControlError::new(ControlErrorCode::Unavailable, message)
    }

    pub(super) async fn authorize_batch_recovery(
        &self,
        context: &ControlRequestContext,
        scope: &ProductScope,
        operation: &'static str,
    ) -> Result<VerifiedIdentity, ControlError> {
        let identity = self
            .authorize_scope(
                context,
                scope,
                AuthorizationPermission::ExecutionBulk,
                operation,
            )
            .await
            .map_err(Self::visibility_authorization_error)?;
        Ok(identity)
    }

    fn visibility_authorization_error(error: ControlError) -> ControlError {
        if error.code == ControlErrorCode::Unauthenticated {
            return error;
        }
        match error.envelope.code {
            ErrorCode::AuthorizationDenied => Self::visibility_permission_denied(),
            _ if error.code == ControlErrorCode::Unavailable => {
                Self::visibility_authorization_unavailable()
            }
            _ => error,
        }
    }

    pub(super) async fn authorize_batch_recovery_principal(
        &self,
        principal: &Principal,
        scope: &ProductScope,
        operation: &'static str,
    ) -> Result<BatchExecutionAuthority, ControlError> {
        self.authorize_principal_scope(
            principal,
            scope,
            AuthorizationPermission::ExecutionBulk,
            operation,
            self.scope_principal_allows(principal, AuthorizationPermission::ExecutionBulk, scope),
        )
        .await
        .map_err(Self::visibility_authorization_error)?;
        Ok(BatchExecutionAuthority::from_reauthorized_principal(
            principal.clone(),
        ))
    }

    pub(super) async fn authorize_batch_termination_principal(
        &self,
        principal: &Principal,
        scope: &ProductScope,
    ) -> Result<(), ControlError> {
        self.authorize_principal_scope(
            principal,
            scope,
            AuthorizationPermission::ExecutionTerminate,
            "terminate_batch",
            self.scope_principal_allows(
                principal,
                AuthorizationPermission::ExecutionTerminate,
                scope,
            ),
        )
        .await
        .map_err(Self::visibility_authorization_error)
    }

    pub(super) async fn verify_control_identity(
        &self,
        context: &ControlRequestContext,
    ) -> Result<VerifiedIdentity, ControlError> {
        let token = context
            .authorization
            .as_deref()
            .and_then(|authorization| authorization.strip_prefix("Bearer "))
            .filter(|token| !token.trim().is_empty())
            .ok_or_else(Self::control_identity_unauthenticated)?;
        if let Some(identity) = self.scope_identity_for_token(token) {
            return Ok(identity);
        }
        let static_token_valid = self.authenticate(context).is_ok();
        let configured_verifier = self
            .control_identity_verifier
            .read()
            .ok()
            .and_then(|verifier| verifier.clone());
        let verifier = configured_verifier
            .as_ref()
            .or(self.visibility_identity_verifier.as_ref())
            .or(self.schedule_identity_verifier.as_ref())
            .or(self.admin_identity_verifier.as_ref());
        let identity = match verifier {
            Some(verifier) => {
                let now = Utc::now();
                if verifier
                    .accepted_token_window()
                    .is_some_and(|window| !window.accepts(token, now))
                {
                    return Err(Self::control_identity_unauthenticated());
                }
                match verifier.verify(token, CONTROL_PROTOCOL, now).await {
                    Ok(identity) => identity,
                    Err(_) if static_token_valid => Self::static_visibility_identity(token),
                    Err(_) => return Err(Self::control_identity_unauthenticated()),
                }
            }
            None if static_token_valid => Self::static_visibility_identity(token),
            None => return Err(Self::control_identity_unauthenticated()),
        };
        Ok(identity)
    }

    fn static_visibility_identity(token: &str) -> VerifiedIdentity {
        let digest = Sha256::digest(token.as_bytes());
        VerifiedIdentity {
            principal: Principal {
                subject: format!("embedded-control-{}", hex::encode(digest)),
                kind: PrincipalKind::Service,
                on_behalf_of: None,
            },
            issuer: "flektor-embedded-control".into(),
            key_id: "static-control-token".into(),
            expires_at: Utc::now() + Duration::minutes(5),
        }
    }

    fn control_identity_unauthenticated() -> ControlError {
        ControlError::new(
            ControlErrorCode::Unauthenticated,
            "control request identity is invalid",
        )
    }

    fn visibility_permission_denied() -> ControlError {
        let message = "execution visibility permission is denied";
        let mut error = ControlError::new(ControlErrorCode::PermissionDenied, message);
        error.envelope = Box::new(FlektorError::scoped(
            "visibility",
            "VISIBILITY_PERMISSION_DENIED",
            ErrorPhase::Planning,
            message,
        ));
        error
    }

    fn visibility_authorization_unavailable() -> ControlError {
        let message = "execution visibility authorization is unavailable";
        let mut error = ControlError::new(ControlErrorCode::Unavailable, message);
        error.envelope = Box::new(FlektorError::scoped(
            "visibility",
            "VISIBILITY_AUTHORIZATION_UNAVAILABLE",
            ErrorPhase::Dispatch,
            message,
        ));
        error
    }
}

pub(super) fn query_parts(
    request: &pb::QueryExecutionsRequest,
) -> Result<(ControlScope, VisibilityQuery), ControlError> {
    let scope = scope(request.scope.clone())?;
    let filter = filter(request.filter.clone().unwrap_or_default())?;
    let order = order(request.order)?;
    let query = VisibilityQuery {
        filter,
        order,
        page_size: if request.page_size == 0 {
            usize::try_from(DEFAULT_VISIBILITY_QUERY_PAGE_SIZE)
                .map_err(|_| ControlError::invalid("execution visibility page size is invalid"))?
        } else {
            usize::try_from(request.page_size)
                .map_err(|_| ControlError::invalid("execution visibility page size is invalid"))?
        },
        cursor: (!request.cursor.is_empty()).then(|| request.cursor.clone()),
    };
    query.validate().map_err(query_error)?;
    Ok((scope, query))
}

pub(super) fn count_parts(
    request: &pb::CountExecutionsRequest,
) -> Result<(ControlScope, VisibilityFilter), ControlError> {
    let scope = scope(request.scope.clone())?;
    let filter = filter(request.filter.clone().unwrap_or_default())?;
    filter.validate().map_err(query_error)?;
    Ok((scope, filter))
}

fn scope(scope: Option<pb::Scope>) -> Result<ControlScope, ControlError> {
    let Some(scope) = scope else {
        return Err(ControlError::invalid("scope is required"));
    };
    let scope = ControlScope {
        organization: scope.organization,
        namespace: scope.project,
        environment: scope.environment,
    };
    scope
        .validate()
        .map_err(|_| ControlError::invalid("scope is invalid"))?;
    Ok(scope)
}

fn filter(filter: pb::ExecutionFilter) -> Result<VisibilityFilter, ControlError> {
    let parent = filter
        .parent
        .map(|execution| ExecutionRef::new(execution.execution_id, execution.run_id))
        .transpose()
        .map_err(|_| query_error(VisibilityQueryError::InvalidFilter))?;
    let attributes = filter
        .attributes
        .into_iter()
        .map(attribute)
        .collect::<Result<Vec<_>, _>>()?;
    let filter = VisibilityFilter {
        workflow_ids: filter.workflow_ids,
        workflow_versions: filter.workflow_versions,
        pinned_workflow_versions: filter.pinned_workflow_versions,
        pinned_build_ids: filter.pinned_build_ids,
        workflow_digests: filter.workflow_digests,
        statuses: filter.statuses,
        started_at: filter
            .started_at
            .map(|range| time_range(&range))
            .transpose()?,
        updated_at: filter
            .updated_at
            .map(|range| time_range(&range))
            .transpose()?,
        finished_at: filter
            .finished_at
            .map(|range| time_range(&range))
            .transpose()?,
        parent,
        error_classes: filter.error_classes,
        error_codes: filter.error_codes,
        failed_node: None,
        attributes,
    };
    filter.validate().map_err(query_error)?;
    Ok(filter)
}

fn time_range(range: &pb::TimeRange) -> Result<VisibilityTimeRange, ControlError> {
    let from = (!range.from.is_empty())
        .then(|| DateTime::parse_from_rfc3339(&range.from).map(|time| time.to_utc()))
        .transpose()
        .map_err(|_| query_error(VisibilityQueryError::InvalidFilter))?;
    let to = (!range.to.is_empty())
        .then(|| DateTime::parse_from_rfc3339(&range.to).map(|time| time.to_utc()))
        .transpose()
        .map_err(|_| query_error(VisibilityQueryError::InvalidFilter))?;
    Ok(VisibilityTimeRange { from, to })
}

fn attribute(term: pb::AttributeTerm) -> Result<VisibilityAttributeTerm, ControlError> {
    let operator = match pb::AttributeOperator::try_from(term.operator) {
        Ok(pb::AttributeOperator::Equal) => VisibilityAttributeOperator::Equal,
        Ok(pb::AttributeOperator::LessThan) => VisibilityAttributeOperator::LessThan,
        Ok(pb::AttributeOperator::LessThanOrEqual) => VisibilityAttributeOperator::LessThanOrEqual,
        Ok(pb::AttributeOperator::GreaterThan) => VisibilityAttributeOperator::GreaterThan,
        Ok(pb::AttributeOperator::GreaterThanOrEqual) => {
            VisibilityAttributeOperator::GreaterThanOrEqual
        }
        _ => {
            return Err(query_error(VisibilityQueryError::InvalidFilter));
        }
    };
    let value = match term.value {
        Some(pb::attribute_term::Value::Keyword(value)) => VisibilityAttributeValue::Keyword(value),
        Some(pb::attribute_term::Value::Integer(value)) => VisibilityAttributeValue::Integer(value),
        Some(pb::attribute_term::Value::Boolean(value)) => VisibilityAttributeValue::Boolean(value),
        Some(pb::attribute_term::Value::Datetime(value)) => {
            let value = DateTime::parse_from_rfc3339(&value)
                .map_err(|_| query_error(VisibilityQueryError::InvalidFilter))?
                .to_utc();
            VisibilityAttributeValue::DateTime(value)
        }
        None => {
            return Err(query_error(VisibilityQueryError::InvalidFilter));
        }
    };
    Ok(VisibilityAttributeTerm {
        name: term.name,
        operator,
        value,
    })
}

fn order(order: Option<pb::ExecutionOrder>) -> Result<VisibilityOrder, ControlError> {
    let Some(order) = order else {
        return Ok(VisibilityOrder::default());
    };
    let key = match pb::ExecutionOrderKey::try_from(order.key) {
        Ok(pb::ExecutionOrderKey::StartedAt) => VisibilityOrderKey::StartedAt,
        Ok(pb::ExecutionOrderKey::Unspecified | pb::ExecutionOrderKey::UpdatedAt) => {
            VisibilityOrderKey::UpdatedAt
        }
        Err(_) => {
            return Err(query_error(VisibilityQueryError::InvalidFilter));
        }
    };
    let direction = match pb::OrderDirection::try_from(order.direction) {
        Ok(pb::OrderDirection::Ascending) => VisibilityOrderDirection::Ascending,
        Ok(pb::OrderDirection::Unspecified | pb::OrderDirection::Descending) => {
            VisibilityOrderDirection::Descending
        }
        Err(_) => {
            return Err(query_error(VisibilityQueryError::InvalidFilter));
        }
    };
    Ok(VisibilityOrder { key, direction })
}

pub(super) fn query_response(page: VisibilityQueryPage) -> pb::QueryExecutionsResponse {
    pb::QueryExecutionsResponse {
        executions: page.executions.into_iter().map(summary).collect(),
        next_cursor: page.next_cursor.unwrap_or_default(),
        consistency: Some(consistency(&page.consistency)),
    }
}

pub(super) fn count_response(count: &VisibilityCount) -> pb::CountExecutionsResponse {
    pb::CountExecutionsResponse {
        count: count.count,
        at_least: count.at_least,
        consistency: Some(consistency(&count.consistency)),
    }
}

fn summary(summary: IndexedExecutionSummary) -> pb::IndexedExecutionSummary {
    pb::IndexedExecutionSummary {
        execution: Some(pb::ExecutionRef {
            execution_id: summary.execution.execution_id.to_string(),
            run_id: summary.execution.run_id.to_string(),
        }),
        workflow_id: summary.workflow_id,
        workflow_version: summary.workflow_version,
        pinned_workflow_version: summary.pinned_workflow_version,
        pinned_build_id: summary.pinned_build_id.unwrap_or_default(),
        workflow_digest: summary.workflow_digest,
        status: summary.status,
        revision: summary.revision,
        started_at: summary
            .started_at
            .map(|value| value.to_rfc3339())
            .unwrap_or_default(),
        finished_at: summary
            .finished_at
            .map(|value| value.to_rfc3339())
            .unwrap_or_default(),
        updated_at: summary.updated_at.to_rfc3339(),
        parent: summary.parent.map(|parent| pb::ExecutionRef {
            execution_id: parent.execution_id.to_string(),
            run_id: parent.run_id.to_string(),
        }),
        error_class: summary.error_class.unwrap_or_default(),
        error_code: summary.error_code.unwrap_or_default(),
        redacted_attributes_json: serde_json::to_string(&summary.attributes)
            .unwrap_or_else(|_| "{}".into()),
    }
}

fn consistency(consistency: &VisibilityConsistency) -> pb::VisibilityConsistency {
    pb::VisibilityConsistency {
        indexed_through: consistency.indexed_through,
        read_at: consistency.read_at.to_rfc3339(),
        lag_ms: consistency.lag_ms,
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Error adapters are passed directly to map_err"
)]
pub(super) fn query_error(error: VisibilityQueryError) -> ControlError {
    let (code, error_scope, wire_code, message) = match error {
        VisibilityQueryError::Unavailable => (
            ControlErrorCode::Unavailable,
            "visibility",
            "VISIBILITY_UNAVAILABLE",
            "live execution visibility is unavailable",
        ),
        VisibilityQueryError::InvalidFilter => (
            ControlErrorCode::InvalidArgument,
            "visibility",
            "VISIBILITY_FILTER_INVALID",
            "execution visibility filter is invalid",
        ),
        VisibilityQueryError::InvalidCursor => (
            ControlErrorCode::InvalidArgument,
            "visibility",
            "VISIBILITY_CURSOR_INVALID",
            "execution visibility cursor is invalid or expired",
        ),
        VisibilityQueryError::RateLimited => (
            ControlErrorCode::ResourceExhausted,
            "sdk",
            "QUERY_RATE_LIMITED",
            "execution visibility query rate limit exceeded",
        ),
        VisibilityQueryError::Storage => (
            ControlErrorCode::Unavailable,
            "visibility",
            "VISIBILITY_UNAVAILABLE",
            "live execution visibility is unavailable",
        ),
    };
    let mut error = ControlError::new(code, message);
    error.envelope = Box::new(internal::FlektorError::scoped(
        error_scope,
        wire_code,
        internal::ErrorPhase::Dispatch,
        message,
    ));
    error
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use async_trait::async_trait;
    use chrono::Utc;
    use flektor_contracts::domain::{
        context::{Principal, PrincipalKind, ProductScope},
        error::{ErrorCode, ErrorPhase, FlektorError},
    };
    use flektor_contracts::ports::{
        AcceptedTokens, AdminRole, AuthorizationDecision, AuthorizationDenyReason,
        AuthorizationPermission, AuthorizationPort, AuthorizationRequest,
        DEFAULT_VISIBILITY_QUERY_PAGE_SIZE, ExecutionVisibilityQueryConnectorKey,
        ExecutionVisibilityQueryPort, IdentityError, RequestIdentityVerifier, ScopeGrant,
        VerifiedIdentity, VisibilityConsistency, VisibilityCount, VisibilityFilter,
        VisibilityQuery, VisibilityQueryError, VisibilityQueryPage,
    };

    use super::super::ScopedControlCredential;
    use super::{EmbeddedControlHost, pb, query_parts};
    use crate::engine_core::host::HostBuilder;
    use crate::engine_core::internal::{EngineRuntimeConfig, FlektorRuntime};
    use crate::protocol_impl::control::{
        CONTROL_PROTOCOL, ControlError, ControlErrorCode, ControlHost, ControlRequestContext,
    };

    #[derive(Default)]
    struct TestAuthorization {
        allow: AtomicBool,
        unavailable: AtomicBool,
        requests: Mutex<Vec<AuthorizationRequest>>,
    }

    #[async_trait]
    impl AuthorizationPort for TestAuthorization {
        async fn authorize(
            &self,
            request: AuthorizationRequest,
        ) -> Result<AuthorizationDecision, FlektorError> {
            self.requests
                .lock()
                .expect("request capture lock")
                .push(request.clone());
            if self.unavailable.load(Ordering::Acquire) {
                return Err(FlektorError::new(
                    ErrorCode::NodeFailed,
                    ErrorPhase::Dispatch,
                    "authorization service is unreachable",
                ));
            }
            if self.allow.load(Ordering::Acquire) {
                Ok(AuthorizationDecision::Allow {
                    decision_id: "visibility-decision".into(),
                    policy_revision: "1".into(),
                    granting_permission: request.permission,
                })
            } else {
                Ok(AuthorizationDecision::Deny {
                    decision_id: "visibility-denial".into(),
                    reason: AuthorizationDenyReason::PermissionDenied,
                })
            }
        }
    }

    #[derive(Default)]
    struct TestVisibilityQuery {
        calls: AtomicUsize,
        scopes: Mutex<Vec<ProductScope>>,
    }

    struct TestIdentityVerifier {
        accepted_tokens: Arc<AcceptedTokens>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl RequestIdentityVerifier for TestIdentityVerifier {
        async fn verify(
            &self,
            token: &str,
            expected_audience: &str,
            now: chrono::DateTime<Utc>,
        ) -> Result<VerifiedIdentity, IdentityError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if expected_audience != CONTROL_PROTOCOL || !self.accepted_tokens.accepts(token, now) {
                return Err(IdentityError::BadSignature);
            }
            Ok(VerifiedIdentity {
                principal: Principal {
                    subject: "visibility-user-a".into(),
                    kind: PrincipalKind::User,
                    on_behalf_of: None,
                },
                issuer: "test-issuer".into(),
                key_id: "test-key".into(),
                expires_at: now + chrono::Duration::minutes(5),
            })
        }

        fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
            Some(Arc::clone(&self.accepted_tokens))
        }
    }

    #[async_trait]
    impl ExecutionVisibilityQueryPort for TestVisibilityQuery {
        async fn query(
            &self,
            scope: &ProductScope,
            _query: VisibilityQuery,
        ) -> Result<VisibilityQueryPage, VisibilityQueryError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.scopes
                .lock()
                .expect("scope capture lock")
                .push(scope.clone());
            Ok(VisibilityQueryPage {
                executions: Vec::new(),
                next_cursor: None,
                consistency: VisibilityConsistency {
                    indexed_through: 0,
                    read_at: Utc::now(),
                    lag_ms: 0,
                },
            })
        }

        async fn count(
            &self,
            _scope: &ProductScope,
            _filter: VisibilityFilter,
        ) -> Result<VisibilityCount, VisibilityQueryError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(VisibilityCount {
                count: 0,
                at_least: false,
                consistency: VisibilityConsistency {
                    indexed_through: 0,
                    read_at: Utc::now(),
                    lag_ms: 0,
                },
            })
        }
    }

    fn test_host(
        authorization: Option<Arc<TestAuthorization>>,
        provider: Option<Arc<TestVisibilityQuery>>,
        query_rate_per_minute: usize,
    ) -> Arc<EmbeddedControlHost> {
        let mut builder = HostBuilder::in_memory();
        if let Some(authorization) = authorization {
            builder = builder.authorization(authorization);
        }
        if let Some(provider) = provider {
            builder = builder.connector_port::<ExecutionVisibilityQueryConnectorKey>(provider);
        }
        let host = builder.build().expect("build in-memory host");
        let mut runtime_config = EngineRuntimeConfig::default();
        runtime_config.visibility.enabled = true;
        runtime_config.visibility.query_rate_per_minute = query_rate_per_minute;
        let runtime = FlektorRuntime::from_host_with_runtime_config(host, runtime_config)
            .expect("build test runtime");
        EmbeddedControlHost::from_runtime("x".repeat(64), runtime)
            .expect("build embedded control host")
    }

    fn test_host_with_identity_verifier(
        authorization: Arc<TestAuthorization>,
        provider: Arc<TestVisibilityQuery>,
        verifier: Arc<TestIdentityVerifier>,
    ) -> Arc<EmbeddedControlHost> {
        let host = HostBuilder::in_memory()
            .authorization(authorization)
            .connector_port::<ExecutionVisibilityQueryConnectorKey>(provider)
            .build()
            .expect("build in-memory host");
        let mut runtime_config = EngineRuntimeConfig::default();
        runtime_config.visibility.enabled = true;
        let runtime = FlektorRuntime::from_host_with_runtime_config(host, runtime_config)
            .expect("build test runtime");
        EmbeddedControlHost::from_runtime_with_visibility_identity_verifier(
            "x".repeat(64),
            runtime,
            verifier,
        )
        .expect("build embedded control host")
    }

    fn query_request() -> pb::QueryExecutionsRequest {
        pb::QueryExecutionsRequest {
            scope: Some(pb::Scope {
                organization: "test-org".into(),
                project: "project-a".into(),
                environment: "production".into(),
            }),
            ..pb::QueryExecutionsRequest::default()
        }
    }

    #[test]
    fn omitted_visibility_page_size_uses_the_protocol_default() {
        // Arrange
        let request = pb::QueryExecutionsRequest {
            scope: Some(pb::Scope {
                organization: "test-org".into(),
                project: "acme".into(),
                environment: "production".into(),
            }),
            ..pb::QueryExecutionsRequest::default()
        };

        // Act
        let (_, query) = query_parts(&request).expect("default query is valid");

        // Assert
        assert_eq!(
            query.page_size,
            usize::try_from(DEFAULT_VISIBILITY_QUERY_PAGE_SIZE).expect("default fits usize")
        );
    }

    #[tokio::test]
    async fn query_is_authorized_for_scope_before_the_typed_provider_runs() {
        // Arrange
        let authorization = Arc::new(TestAuthorization {
            allow: AtomicBool::new(true),
            ..TestAuthorization::default()
        });
        let provider = Arc::new(TestVisibilityQuery::default());
        let host = test_host(
            Some(Arc::clone(&authorization)),
            Some(Arc::clone(&provider)),
            10,
        );
        let context = ControlRequestContext {
            authorization: Some(format!("Bearer {}", "x".repeat(64))),
        };

        // Act
        let response = host.query_executions(context, query_request()).await;
        let request = authorization
            .requests
            .lock()
            .expect("request capture lock")
            .first()
            .cloned()
            .expect("authorization request");

        // Assert
        assert!(response.is_ok());
        assert_eq!(request.permission, AuthorizationPermission::WorkflowRead);
        assert_eq!(
            request.scope,
            ProductScope::new("test-org", "project-a", "production").unwrap()
        );
        assert_eq!(request.resource.kind, "control_operation");
        assert_eq!(request.resource.id, "query");
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            provider
                .scopes
                .lock()
                .expect("scope capture lock")
                .as_slice(),
            &[request.scope]
        );
    }

    #[tokio::test]
    async fn denied_scope_does_not_reach_visibility_provider() {
        // Arrange
        let authorization = Arc::new(TestAuthorization::default());
        let provider = Arc::new(TestVisibilityQuery::default());
        let host = test_host(
            Some(Arc::clone(&authorization)),
            Some(Arc::clone(&provider)),
            10,
        );
        let context = ControlRequestContext {
            authorization: Some(format!("Bearer {}", "x".repeat(64))),
        };

        // Act
        let result = host.query_executions(context, query_request()).await;

        // Assert
        assert!(matches!(
            result,
            Err(ControlError {
                code: ControlErrorCode::PermissionDenied,
                ..
            })
        ));
        assert_eq!(provider.calls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn unreachable_authorization_service_fails_closed_until_it_returns() {
        // Arrange
        let token = "x".repeat(64);
        let authorization = Arc::new(TestAuthorization::default());
        authorization.unavailable.store(true, Ordering::Release);
        let provider = Arc::new(TestVisibilityQuery::default());
        let host = test_host(
            Some(Arc::clone(&authorization)),
            Some(Arc::clone(&provider)),
            10,
        );
        host.grant_test_organization(&token, "test-org");
        let context = ControlRequestContext {
            authorization: Some(format!("Bearer {token}")),
        };

        // Act
        let during_outage = host
            .query_executions(context.clone(), query_request())
            .await;
        let calls_during_outage = provider.calls.load(Ordering::Relaxed);
        authorization.unavailable.store(false, Ordering::Release);
        authorization.allow.store(true, Ordering::Release);
        let after_recovery = host.query_executions(context, query_request()).await;

        // Assert
        assert_eq!(
            during_outage
                .expect_err("a configured grant cannot replace the authorization service")
                .code,
            ControlErrorCode::Unavailable
        );
        assert_eq!(calls_during_outage, 0);
        assert!(after_recovery.is_ok());
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn denied_batch_recovery_apply_is_rejected_before_receipt_lookup() {
        // Arrange
        let authorization = Arc::new(TestAuthorization::default());
        let host = test_host(Some(Arc::clone(&authorization)), None, 10);
        let context = ControlRequestContext {
            authorization: Some(format!("Bearer {}", "x".repeat(64))),
        };
        let request = pb::ApplyBatchRequest {
            scope: Some(pb::Scope {
                organization: "test-org".into(),
                project: "project-a".into(),
                environment: "production".into(),
            }),
            preview_id: "preview-one".into(),
            preview_digest: "sha256:preview-digest".into(),
            command_id: "apply-one".into(),
        };

        // Act
        let result = host.apply_batch(context, request).await;
        let authorization_request = authorization
            .requests
            .lock()
            .expect("request capture lock")
            .first()
            .cloned()
            .expect("batch authorization request");

        // Assert
        assert!(matches!(
            result,
            Err(ControlError {
                code: ControlErrorCode::PermissionDenied,
                ..
            })
        ));
        assert_eq!(
            authorization_request.permission,
            AuthorizationPermission::ExecutionBulk
        );
        assert_eq!(
            authorization_request.scope,
            ProductScope::new("test-org", "project-a", "production").unwrap()
        );
        assert_eq!(authorization_request.resource.kind, "control_operation");
        assert_eq!(authorization_request.resource.id, "apply");
    }

    #[tokio::test]
    async fn query_rate_limit_is_shared_by_query_and_count_for_the_same_principal() {
        // Arrange
        let authorization = Arc::new(TestAuthorization {
            allow: AtomicBool::new(true),
            ..TestAuthorization::default()
        });
        let provider = Arc::new(TestVisibilityQuery::default());
        let host = test_host(
            Some(Arc::clone(&authorization)),
            Some(Arc::clone(&provider)),
            1,
        );
        let context = ControlRequestContext {
            authorization: Some(format!("Bearer {}", "x".repeat(64))),
        };

        // Act
        let first = host
            .query_executions(context.clone(), query_request())
            .await;
        let second = host
            .count_executions(
                context,
                pb::CountExecutionsRequest {
                    scope: query_request().scope,
                    ..pb::CountExecutionsRequest::default()
                },
            )
            .await;

        // Assert
        assert!(first.is_ok());
        let rate_error = second.expect_err("second query exceeds the principal quota");
        assert_eq!(rate_error.code, ControlErrorCode::ResourceExhausted);
        let envelope = serde_json::to_value(rate_error.envelope).expect("wire error envelope");
        assert_eq!(envelope["scope"], "sdk");
        assert_eq!(envelope["code"], "QUERY_RATE_LIMITED");
        assert_eq!(envelope["category"], "retry");
        assert_eq!(envelope["retryable"], true);
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn verified_identity_is_applied_to_the_visibility_acl() {
        // Arrange
        let authorization = Arc::new(TestAuthorization {
            allow: AtomicBool::new(true),
            ..TestAuthorization::default()
        });
        let provider = Arc::new(TestVisibilityQuery::default());
        let verifier = Arc::new(TestIdentityVerifier {
            accepted_tokens: Arc::new(AcceptedTokens::new("user-token").expect("token window")),
            calls: AtomicUsize::new(0),
        });
        let host = test_host_with_identity_verifier(
            Arc::clone(&authorization),
            provider,
            Arc::clone(&verifier),
        );
        let context = ControlRequestContext {
            authorization: Some("Bearer user-token".into()),
        };

        // Act
        let result = host.query_executions(context, query_request()).await;
        let request = authorization
            .requests
            .lock()
            .expect("request capture lock")
            .first()
            .cloned()
            .expect("authorization request");

        // Assert
        assert!(result.is_ok());
        assert_eq!(request.principal.subject, "visibility-user-a");
        assert_eq!(request.principal.kind, PrincipalKind::User);
        assert_eq!(verifier.calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn issuer_subject_scope_grant_uses_the_common_authorization_path() {
        // Arrange
        let provider = Arc::new(TestVisibilityQuery::default());
        let provider_port: Arc<dyn ExecutionVisibilityQueryPort> = provider.clone();
        let verifier = Arc::new(TestIdentityVerifier {
            accepted_tokens: Arc::new(AcceptedTokens::new("user-token").expect("token window")),
            calls: AtomicUsize::new(0),
        });
        let identity_verifier: Arc<dyn RequestIdentityVerifier> = verifier.clone();
        let runtime_host = HostBuilder::in_memory()
            .connector_port::<ExecutionVisibilityQueryConnectorKey>(provider_port)
            .build()
            .expect("build in-memory host");
        let mut runtime_config = EngineRuntimeConfig::default();
        runtime_config.visibility.enabled = true;
        runtime_config.visibility.query_rate_per_minute = 10;
        let runtime = FlektorRuntime::from_host_with_runtime_config(runtime_host, runtime_config)
            .expect("build test runtime");
        let host = EmbeddedControlHost::from_runtime_with_visibility_identity_verifier(
            "x".repeat(64),
            runtime,
            identity_verifier,
        )
        .expect("build embedded control host");
        host.configure_scope_credentials(vec![
            ScopedControlCredential::verified_identity(
                "test-issuer",
                "visibility-user-a",
                vec![ScopeGrant {
                    organization: "test-org".into(),
                    project: Some("project-a".into()),
                    environment: Some("production".into()),
                    role: AdminRole::WorkflowUser,
                }],
            )
            .expect("configured identity grant"),
        ])
        .expect("configure grants");
        let context = ControlRequestContext {
            authorization: Some("Bearer user-token".into()),
        };

        // Act
        let allowed = host
            .query_executions(context.clone(), query_request())
            .await;
        let mut cross_tenant = query_request();
        cross_tenant.scope.as_mut().expect("scope").organization = "other-org".into();
        let denied = host.query_executions(context, cross_tenant).await;

        // Assert
        assert!(allowed.is_ok());
        assert_eq!(
            denied.expect_err("grant cannot cross organizations").code,
            ControlErrorCode::PermissionDenied
        );
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
        assert_eq!(verifier.calls.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn startup_recovery_rechecks_recovery_bulk_and_rejects_a_revoked_principal() {
        // Arrange
        let authorization = Arc::new(TestAuthorization {
            allow: AtomicBool::new(true),
            ..TestAuthorization::default()
        });
        let host = test_host(Some(Arc::clone(&authorization)), None, 10);
        let principal = Principal {
            subject: "durable-batch-owner".into(),
            kind: PrincipalKind::User,
            on_behalf_of: Some("operator@example.test".into()),
        };
        let scope = ProductScope::new("test-org", "tenant", "prod").expect("scope");

        // Act
        let initial_authority = host
            .authorize_batch_recovery_principal(&principal, &scope, "apply")
            .await
            .expect("initial authorized Apply");
        authorization.allow.store(false, Ordering::Release);
        let revoked = host
            .authorize_batch_recovery_principal(&principal, &scope, "resume")
            .await;
        let requests = authorization
            .requests
            .lock()
            .expect("request capture lock")
            .clone();

        // Assert
        assert_eq!(initial_authority.subject(), "durable-batch-owner");
        assert_eq!(
            revoked.expect_err("revoked ExecutionBulk is denied").code,
            ControlErrorCode::PermissionDenied
        );
        assert_eq!(requests.len(), 2);
        assert!(requests.iter().all(|request| {
            request.principal == principal
                && request.scope == scope
                && request.permission == AuthorizationPermission::ExecutionBulk
                && request.resource.kind == "control_operation"
        }));
        assert_eq!(requests[0].resource.id, "apply");
        assert_eq!(requests[1].resource.id, "resume");
    }
}
