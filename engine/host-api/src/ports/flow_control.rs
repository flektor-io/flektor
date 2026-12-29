use super::ReleaseFlowControl;
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::runtime::{TenantQuotaLimits, TenantUsageSnapshot, TenantUsageWindow};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlowControlSingletonMode {
    Skip,
    Cancel,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FlowControlDirective {
    Concurrency {
        limit: u32,
        scope: String,
    },
    Throttle {
        limit: u32,
        period_ms: u64,
        burst: u32,
    },
    RateLimit {
        limit: u32,
        period_ms: u64,
    },
    Debounce {
        period_ms: u64,
        timeout_ms: u64,
    },
    Singleton {
        mode: FlowControlSingletonMode,
    },
}

impl FlowControlDirective {
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::Concurrency { limit, scope } => {
                if *limit == 0 || scope.trim().is_empty() {
                    return Err(CoreError::InvalidCommand {
                        reason: "flow-control concurrency requires a positive limit and scope"
                            .into(),
                    });
                }
            }
            Self::Throttle {
                limit, period_ms, ..
            }
            | Self::RateLimit { limit, period_ms } => {
                if *limit == 0 || *period_ms == 0 {
                    return Err(CoreError::InvalidCommand {
                        reason: "flow-control window requires positive limit and period".into(),
                    });
                }
            }
            Self::Debounce {
                period_ms,
                timeout_ms,
            } => {
                if *period_ms == 0 || *timeout_ms == 0 {
                    return Err(CoreError::InvalidCommand {
                        reason: "flow-control debounce requires positive period and timeout".into(),
                    });
                }
            }
            Self::Singleton { .. } => {}
        }
        Ok(())
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::Concurrency { .. } => "concurrency",
            Self::Throttle { .. } => "throttle",
            Self::RateLimit { .. } => "rate_limit",
            Self::Debounce { .. } => "debounce",
            Self::Singleton { .. } => "singleton",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FlowControlAdmissionRequest {
    pub namespace: String,
    pub environment: String,
    pub workflow_id: String,
    pub directive: FlowControlDirective,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub execution: ExecutionRef,
    pub now: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

impl FlowControlAdmissionRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.namespace.trim().is_empty()
            || self.environment.trim().is_empty()
            || self.workflow_id.trim().is_empty()
        {
            return Err(CoreError::InvalidCommand {
                reason: "flow-control admission scope is incomplete".into(),
            });
        }
        self.execution.validate()?;
        self.directive.validate()?;
        if !matches!(self.directive, FlowControlDirective::Debounce { .. })
            && self.key.as_deref().is_none_or(str::is_empty)
        {
            return Err(CoreError::InvalidCommand {
                reason: "flow-control admission requires a key".into(),
            });
        }
        if matches!(self.directive, FlowControlDirective::Debounce { .. }) && self.payload.is_none()
        {
            return Err(CoreError::InvalidCommand {
                reason: "flow-control debounce admission requires a payload".into(),
            });
        }
        if self
            .idempotency_key
            .as_deref()
            .is_some_and(|key| key.trim().is_empty())
        {
            return Err(CoreError::InvalidCommand {
                reason: "flow-control idempotency key must not be blank".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FlowControlLease {
    pub lease_id: String,
    pub execution: ExecutionRef,
    pub scope_key: String,
    pub release_on_terminal: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<ExecutionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TenantQuotaKind {
    MaxConcurrentExecutions,
    MaxStartsPerMinute,
    MaxConcurrentActivations,
}

impl TenantQuotaKind {
    pub const fn name(self) -> &'static str {
        match self {
            Self::MaxConcurrentExecutions => "maxConcurrentExecutions",
            Self::MaxStartsPerMinute => "maxStartsPerMinute",
            Self::MaxConcurrentActivations => "maxConcurrentActivations",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantQuotaExceeded {
    pub quota: TenantQuotaKind,
    pub limit: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantQuotaSnapshot {
    pub revision: u64,
    pub limits: TenantQuotaLimits,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FlowControlAdmission {
    Granted {
        lease: FlowControlLease,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replaced: Option<ExecutionRef>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        payload: Option<Value>,
    },
    Rejected {
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_at: Option<DateTime<Utc>>,
    },
    Skipped,
    Deferred {
        token: String,
        due_at: DateTime<Utc>,
        payload: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        execution: Option<ExecutionRef>,
    },
}

impl FlowControlAdmission {
    pub fn granted_lease(&self) -> Option<&FlowControlLease> {
        match self {
            Self::Granted { lease, .. } => Some(lease),
            Self::Rejected { .. } | Self::Skipped | Self::Deferred { .. } => None,
        }
    }
}

#[async_trait]
pub trait FlowControlStorePort: Send + Sync {
    async fn admit(
        &self,
        context: &NodeContext,
        request: FlowControlAdmissionRequest,
    ) -> Result<FlowControlAdmission, CoreError>;

    async fn release(
        &self,
        context: &NodeContext,
        lease: FlowControlLease,
    ) -> Result<(), CoreError>;

    async fn confirm(
        &self,
        context: &NodeContext,
        lease: FlowControlLease,
    ) -> Result<(), CoreError>;

    async fn release_execution(
        &self,
        context: &NodeContext,
        execution: ExecutionRef,
    ) -> Result<(), CoreError>;

    async fn release_execution_once(
        &self,
        context: &NodeContext,
        release: &ReleaseFlowControl,
    ) -> Result<(), CoreError> {
        self.release_execution(context, release.execution.clone())
            .await
    }

    async fn flush_debounce(
        &self,
        context: &NodeContext,
        token: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<FlowControlAdmission>, CoreError>;

    /// Atomically checks and records a tenant execution start against its configured limits.
    async fn admit_tenant_execution(
        &self,
        _context: &NodeContext,
        _organization: &str,
        _execution: &ExecutionRef,
        defaults: &TenantQuotaLimits,
        _now: DateTime<Utc>,
    ) -> Result<Option<TenantQuotaExceeded>, CoreError> {
        if defaults == &TenantQuotaLimits::default() {
            Ok(None)
        } else {
            Err(CoreError::AdapterNotConfigured {
                adapter: "FlowControlStorePort.tenant_quotas".into(),
            })
        }
    }

    async fn release_tenant_execution(
        &self,
        _context: &NodeContext,
        _organization: &str,
        _execution: &ExecutionRef,
        _succeeded: bool,
        _now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn abort_tenant_execution(
        &self,
        _context: &NodeContext,
        _organization: &str,
        _execution: &ExecutionRef,
        _now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn admit_tenant_activation(
        &self,
        _context: &NodeContext,
        _organization: &str,
        _execution: &ExecutionRef,
        _activation_id: &str,
        defaults: &TenantQuotaLimits,
        _now: DateTime<Utc>,
    ) -> Result<Option<TenantQuotaExceeded>, CoreError> {
        if defaults == &TenantQuotaLimits::default() {
            Ok(None)
        } else {
            Err(CoreError::AdapterNotConfigured {
                adapter: "FlowControlStorePort.tenant_quotas".into(),
            })
        }
    }

    async fn release_tenant_activation(
        &self,
        _context: &NodeContext,
        _organization: &str,
        _execution: &ExecutionRef,
        _activation_id: &str,
        _now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn get_tenant_usage(
        &self,
        _context: &NodeContext,
        _organization: &str,
        _window: TenantUsageWindow,
        _defaults: &TenantQuotaLimits,
        _now: DateTime<Utc>,
    ) -> Result<TenantUsageSnapshot, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "FlowControlStorePort.tenant_usage".into(),
        })
    }

    async fn configure_tenant_quota(
        &self,
        _context: &NodeContext,
        _organization: &str,
        _expected_revision: u64,
        _limits: &TenantQuotaLimits,
    ) -> Result<u64, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "FlowControlStorePort.tenant_quotas".into(),
        })
    }

    async fn load_tenant_quota(
        &self,
        _context: &NodeContext,
        _organization: &str,
        _defaults: &TenantQuotaLimits,
    ) -> Result<TenantQuotaSnapshot, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "FlowControlStorePort.tenant_quotas".into(),
        })
    }

    /// Removes persisted quota and usage state after the organization's executions have drained.
    async fn remove_tenant_quota_and_usage(
        &self,
        _context: &NodeContext,
        _organization: &str,
    ) -> Result<(), CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "FlowControlStorePort.tenant_quotas".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use crate::ports::flow_control::{
        FlowControlAdmission, FlowControlAdmissionRequest, FlowControlDirective,
        FlowControlSingletonMode,
    };
    use chrono::{DateTime, Utc};
    use serde_json::json;

    fn execution() -> ExecutionRef {
        ExecutionRef::new("execution", "run").expect("execution")
    }

    fn request(directive: FlowControlDirective) -> FlowControlAdmissionRequest {
        FlowControlAdmissionRequest {
            namespace: "tenant".into(),
            environment: "production".into(),
            workflow_id: "orders".into(),
            directive,
            key: Some("customer-1".into()),
            execution: execution(),
            now: DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
            payload: None,
            idempotency_key: None,
        }
    }

    #[test]
    fn directives_validate_their_durable_admission_shape() {
        let requests = [
            request(FlowControlDirective::Concurrency {
                limit: 2,
                scope: "trigger".into(),
            }),
            request(FlowControlDirective::Throttle {
                limit: 2,
                period_ms: 1000,
                burst: 1,
            }),
            request(FlowControlDirective::RateLimit {
                limit: 2,
                period_ms: 1000,
            }),
            FlowControlAdmissionRequest {
                payload: Some(json!({"value": 1})),
                ..request(FlowControlDirective::Debounce {
                    period_ms: 1000,
                    timeout_ms: 2000,
                })
            },
            request(FlowControlDirective::Singleton {
                mode: FlowControlSingletonMode::Skip,
            }),
        ];

        let results = requests
            .iter()
            .map(FlowControlAdmissionRequest::validate)
            .collect::<Vec<_>>();

        assert!(results.iter().all(Result::is_ok));
    }

    #[test]
    fn admissions_serialize_rejections_and_deferred_payloads_neutrally() {
        let admissions = [
            FlowControlAdmission::Rejected {
                reason: "limit".into(),
                retry_at: None,
            },
            FlowControlAdmission::Skipped,
            FlowControlAdmission::Deferred {
                token: "token".into(),
                due_at: DateTime::<Utc>::from_timestamp(1, 0).expect("timestamp"),
                payload: json!({"latest": true}),
                execution: Some(execution()),
            },
        ];

        for admission in admissions {
            let encoded = serde_json::to_value(&admission).expect("admission");
            let decoded: FlowControlAdmission =
                serde_json::from_value(encoded).expect("decoded admission");
            assert_eq!(decoded, admission);
        }
    }
}
