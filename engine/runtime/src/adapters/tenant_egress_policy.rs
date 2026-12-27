//! Durable organization egress policy snapshots backed by the Host state store.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::contracts::ports::{
    EgressPolicy, StateStorePort, TenantEgressPolicyPort, TenantEgressPolicySnapshot,
};
use async_trait::async_trait;
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;

use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::state::{
    NamespaceStateScope, StateEntry, StateKey, StateMutation, StateOperation, StateScope,
};
use crate::domain::utils::Component;

const STATE_NAMESPACE: &str = "flektor.tenant.egress";
const STATE_ENVIRONMENT: &str = "__tenant_egress_policy";
const MAX_CAS_ATTEMPTS: usize = 16;

pub struct StateBackedTenantEgressPolicy {
    state: Arc<dyn StateStorePort>,
    default_organization: Option<String>,
    cache: RwLock<BTreeMap<String, Arc<TenantEgressPolicySnapshot>>>,
}

impl StateBackedTenantEgressPolicy {
    pub fn new(
        state: Arc<dyn StateStorePort>,
        default_organization: Option<String>,
    ) -> Result<Self, CoreError> {
        if let Some(organization) = &default_organization {
            Component::validate(organization, "default organization")?;
        }
        Ok(Self {
            state,
            default_organization,
            cache: RwLock::new(BTreeMap::new()),
        })
    }

    fn state_scope(organization: &str) -> StateScope {
        StateScope::Namespace(NamespaceStateScope {
            namespace: organization.into(),
            environment: STATE_ENVIRONMENT.into(),
            name: STATE_NAMESPACE.into(),
        })
    }

    fn state_key(organization: &str, suffix: &str) -> Result<StateKey, CoreError> {
        let mut digest = Sha256::new();
        digest.update(organization.as_bytes());
        digest.update([0]);
        digest.update(suffix.as_bytes());
        let digest = digest
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        StateKey::extension(STATE_NAMESPACE, digest)
    }

    async fn revision(
        &self,
        context: &NodeContext,
        organization: &str,
    ) -> Result<(u64, Option<StateEntry>), CoreError> {
        let scope = Self::state_scope(organization);
        let key = Self::state_key(organization, "revision")?;
        let entry = self.state.get(context, &scope, &key).await?;
        let revision = match entry.as_ref() {
            Some(entry) => entry.value.as_u64().ok_or_else(|| CoreError::Store {
                reason: "invalid tenant egress revision record".into(),
            })?,
            None => 0,
        };
        Ok((revision, entry))
    }

    async fn load_snapshot(
        &self,
        organization: &str,
    ) -> Result<Arc<TenantEgressPolicySnapshot>, CoreError> {
        Component::validate(organization, "organization_id")?;
        let context = NodeContext::new();
        let (revision, _) = self.revision(&context, organization).await?;
        if let Some(snapshot) = self.cache.read().await.get(organization)
            && snapshot.revision == revision
        {
            return Ok(Arc::clone(snapshot));
        }

        let scope = Self::state_scope(organization);
        let key = Self::state_key(organization, "policy")?;
        let entry = self.state.get(&context, &scope, &key).await?;
        let policy = entry
            .map(|entry| serde_json::from_value::<EgressPolicy>(entry.value))
            .transpose()
            .map_err(|_error| CoreError::Store {
                reason: "invalid tenant egress policy record".into(),
            })?;
        let snapshot = Arc::new(TenantEgressPolicySnapshot {
            revision,
            inherits_host_default: policy.is_none()
                && self.default_organization.as_deref() == Some(organization),
            policy,
        });
        let mut cache = self.cache.write().await;
        let cached = cache
            .entry(organization.into())
            .or_insert_with(|| Arc::clone(&snapshot));
        if cached.revision == snapshot.revision {
            Ok(Arc::clone(cached))
        } else {
            *cached = Arc::clone(&snapshot);
            Ok(snapshot)
        }
    }
}

#[async_trait]
impl TenantEgressPolicyPort for StateBackedTenantEgressPolicy {
    async fn load_policy(
        &self,
        organization: &str,
    ) -> Result<Arc<TenantEgressPolicySnapshot>, CoreError> {
        self.load_snapshot(organization).await
    }

    async fn compare_and_set_policy(
        &self,
        organization: &str,
        expected_revision: u64,
        policy: EgressPolicy,
    ) -> Result<TenantEgressPolicySnapshot, CoreError> {
        Component::validate(organization, "organization_id")?;
        let next_revision = expected_revision
            .checked_add(1)
            .ok_or(CoreError::AdminUnavailable)?;
        let context = NodeContext::new();
        let scope = Self::state_scope(organization);
        let revision_key = Self::state_key(organization, "revision")?;
        let policy_key = Self::state_key(organization, "policy")?;

        for _ in 0..MAX_CAS_ATTEMPTS {
            let (actual_revision, revision_entry) = self.revision(&context, organization).await?;
            if actual_revision != expected_revision {
                return Err(CoreError::AdminRevisionConflict {
                    expected: expected_revision,
                    actual: actual_revision,
                });
            }
            let current_policy = self.state.get(&context, &scope, &policy_key).await?;
            let mutation = StateMutation {
                scope: scope.clone(),
                operations: vec![
                    StateOperation::Set {
                        key: revision_key.clone(),
                        value: serde_json::json!(next_revision),
                        expected_revision: Some(
                            revision_entry.as_ref().map_or(0, |entry| entry.revision),
                        ),
                    },
                    StateOperation::Set {
                        key: policy_key.clone(),
                        value: serde_json::to_value(&policy).map_err(|_error| {
                            CoreError::Store {
                                reason: "tenant egress policy encode failed".into(),
                            }
                        })?,
                        expected_revision: Some(
                            current_policy.as_ref().map_or(0, |entry| entry.revision),
                        ),
                    },
                ],
                fencing_token: None,
            };
            match self.state.apply_touched(&context, mutation).await {
                Ok(_) => {
                    let snapshot = Arc::new(TenantEgressPolicySnapshot {
                        revision: next_revision,
                        policy: Some(policy),
                        inherits_host_default: false,
                    });
                    self.cache
                        .write()
                        .await
                        .insert(organization.into(), Arc::clone(&snapshot));
                    return Ok(snapshot.as_ref().clone());
                }
                Err(CoreError::ExecutionConflict | CoreError::StateConflict { .. }) => continue,
                Err(error) => return Err(error),
            }
        }
        let (actual, _) = self.revision(&context, organization).await?;
        if actual != expected_revision {
            return Err(CoreError::AdminRevisionConflict {
                expected: expected_revision,
                actual,
            });
        }
        Err(CoreError::ExecutionConflict)
    }
}

pub struct VolatileTenantEgressPolicy {
    default_organization: Option<String>,
    policies: RwLock<BTreeMap<String, Arc<TenantEgressPolicySnapshot>>>,
}

impl VolatileTenantEgressPolicy {
    pub fn new(default_organization: Option<String>) -> Result<Self, CoreError> {
        if let Some(organization) = &default_organization {
            Component::validate(organization, "default organization")?;
        }
        Ok(Self {
            default_organization,
            policies: RwLock::new(BTreeMap::new()),
        })
    }

    fn absent_snapshot(&self, organization: &str) -> Arc<TenantEgressPolicySnapshot> {
        Arc::new(TenantEgressPolicySnapshot {
            revision: 0,
            policy: None,
            inherits_host_default: self.default_organization.as_deref() == Some(organization),
        })
    }
}

#[async_trait]
impl TenantEgressPolicyPort for VolatileTenantEgressPolicy {
    async fn load_policy(
        &self,
        organization: &str,
    ) -> Result<Arc<TenantEgressPolicySnapshot>, CoreError> {
        Component::validate(organization, "organization_id")?;
        Ok(self
            .policies
            .read()
            .await
            .get(organization)
            .map(Arc::clone)
            .unwrap_or_else(|| self.absent_snapshot(organization)))
    }

    async fn compare_and_set_policy(
        &self,
        organization: &str,
        expected_revision: u64,
        policy: EgressPolicy,
    ) -> Result<TenantEgressPolicySnapshot, CoreError> {
        Component::validate(organization, "organization_id")?;
        let mut policies = self.policies.write().await;
        let current = policies
            .get(organization)
            .cloned()
            .unwrap_or_else(|| self.absent_snapshot(organization));
        if current.revision != expected_revision {
            return Err(CoreError::AdminRevisionConflict {
                expected: expected_revision,
                actual: current.revision,
            });
        }
        let next = TenantEgressPolicySnapshot {
            revision: current
                .revision
                .checked_add(1)
                .ok_or(CoreError::AdminUnavailable)?,
            policy: Some(policy),
            inherits_host_default: false,
        };
        policies.insert(organization.into(), Arc::new(next.clone()));
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::StateBackedTenantEgressPolicy;
    use crate::adapters::test_support::MemoryStateStore;
    use crate::contracts::ports::{EgressPolicy, TenantEgressPolicyPort};
    use crate::domain::error::CoreError;

    #[tokio::test]
    async fn revision_reads_invalidate_cached_policy_across_hosts() {
        let state = Arc::new(MemoryStateStore::default());
        let host_a = StateBackedTenantEgressPolicy::new(state.clone(), Some("local".into()))
            .expect("host A policy port");
        let host_b = StateBackedTenantEgressPolicy::new(state, Some("local".into()))
            .expect("host B policy port");
        let inherited = host_a.load_policy("local").await.expect("default policy");
        let denied = host_a.load_policy("acme").await.expect("tenant policy");
        let first = host_a
            .compare_and_set_policy(
                "acme",
                0,
                EgressPolicy {
                    deny_by_default: true,
                    ..EgressPolicy::default()
                },
            )
            .await
            .expect("first update");
        let observed = host_b.load_policy("acme").await.expect("host B refresh");
        let second = host_b
            .compare_and_set_policy("acme", 1, EgressPolicy::default())
            .await
            .expect("second update");
        let refreshed = host_a.load_policy("acme").await.expect("host A refresh");
        let stale = host_a
            .compare_and_set_policy("acme", 1, EgressPolicy::default())
            .await;

        assert!(inherited.inherits_host_default);
        assert!(!denied.inherits_host_default);
        assert!(denied.policy.is_none());
        assert_eq!(first.revision, 1);
        assert_eq!(observed.revision, 1);
        assert_eq!(second.revision, 2);
        assert_eq!(refreshed.revision, 2);
        assert!(matches!(
            stale,
            Err(CoreError::AdminRevisionConflict {
                expected: 1,
                actual: 2
            })
        ));
    }
}
