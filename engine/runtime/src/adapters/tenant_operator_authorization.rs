//! Durable organization operator allow-sets backed by the Host state store.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;

use crate::contracts::ports::OperatorRegistry;
use crate::contracts::ports::{
    StateStorePort, TenantOperatorAllowSet, TenantOperatorAuthorizationPort, TenantOperatorGrant,
};
use crate::domain::context::{NodeContext, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::state::{
    ExecutionPins, NamespaceStateScope, StateEntry, StateKey, StateMutation, StateOperation,
    StateScope,
};
use crate::domain::utils::Component;
use crate::domain::workflow::{WorkflowProgram, WorkflowRegistration};

const STATE_NAMESPACE: &str = "flektor.tenant.operators";
const STATE_ENVIRONMENT: &str = "__tenant_operator_allow_sets";
const MAX_CAS_ATTEMPTS: usize = 16;

/// State-backed, revisioned operator policy. A compact revision read on each authorization check
/// invalidates the in-process snapshot when another Host changes the policy.
pub struct StateBackedTenantOperatorAuthorization {
    state: Arc<dyn StateStorePort>,
    default_organization: Option<String>,
    cache: RwLock<BTreeMap<String, Arc<TenantOperatorAllowSet>>>,
}

impl StateBackedTenantOperatorAuthorization {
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

    fn validate_organization(organization: &str) -> Result<(), CoreError> {
        Component::validate(organization, "organization_id")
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
                reason: "invalid tenant operator revision record".into(),
            })?,
            None => 0,
        };
        Ok((revision, entry))
    }

    async fn load_snapshot(
        &self,
        organization: &str,
    ) -> Result<Arc<TenantOperatorAllowSet>, CoreError> {
        Self::validate_organization(organization)?;
        let context = NodeContext::new();
        let (revision, _) = self.revision(&context, organization).await?;
        if let Some(snapshot) = self.cache.read().await.get(organization)
            && snapshot.revision == revision
        {
            return Ok(Arc::clone(snapshot));
        }

        let scope = Self::state_scope(organization);
        let key = Self::state_key(organization, "operators")?;
        let stored = self.state.get(&context, &scope, &key).await?;
        let operators = match stored {
            Some(entry) => Some(
                serde_json::from_value::<BTreeSet<TenantOperatorGrant>>(entry.value).map_err(
                    |_error| CoreError::Store {
                        reason: "invalid tenant operator allow-set record".into(),
                    },
                )?,
            ),
            None if self.default_organization.as_deref() == Some(organization) => None,
            None => Some(BTreeSet::new()),
        };
        let snapshot = Arc::new(TenantOperatorAllowSet {
            revision,
            operators,
        });
        snapshot.validate()?;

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

    async fn load_allow_set_contents(
        &self,
        context: &NodeContext,
        organization: &str,
    ) -> Result<(BTreeSet<TenantOperatorGrant>, Option<StateEntry>), CoreError> {
        let scope = Self::state_scope(organization);
        let key = Self::state_key(organization, "operators")?;
        let entry = self.state.get(context, &scope, &key).await?;
        let operators = entry
            .as_ref()
            .map(|entry| BTreeSet::<TenantOperatorGrant>::deserialize(&entry.value))
            .transpose()
            .map_err(|_error| CoreError::Store {
                reason: "invalid tenant operator allow-set record".into(),
            })?
            .unwrap_or_default();
        Ok((operators, entry))
    }
}

#[async_trait]
impl TenantOperatorAuthorizationPort for StateBackedTenantOperatorAuthorization {
    async fn load_allow_set(
        &self,
        organization: &str,
    ) -> Result<Arc<TenantOperatorAllowSet>, CoreError> {
        self.load_snapshot(organization).await
    }

    async fn compare_and_set_allow_set(
        &self,
        organization: &str,
        expected_revision: u64,
        operators: BTreeSet<TenantOperatorGrant>,
    ) -> Result<TenantOperatorAllowSet, CoreError> {
        Self::validate_organization(organization)?;
        let candidate = TenantOperatorAllowSet {
            revision: expected_revision
                .checked_add(1)
                .ok_or(CoreError::AdminUnavailable)?,
            operators: Some(operators.clone()),
        };
        candidate.validate()?;
        let context = NodeContext::new();
        let scope = Self::state_scope(organization);
        let revision_key = Self::state_key(organization, "revision")?;
        let operators_key = Self::state_key(organization, "operators")?;

        for _ in 0..MAX_CAS_ATTEMPTS {
            let (actual_revision, revision_entry) = self.revision(&context, organization).await?;
            if actual_revision != expected_revision {
                return Err(CoreError::AdminRevisionConflict {
                    expected: expected_revision,
                    actual: actual_revision,
                });
            }
            let (_, operators_entry) = self.load_allow_set_contents(&context, organization).await?;
            let revision_value =
                serde_json::to_value(candidate.revision).map_err(|_error| CoreError::Store {
                    reason: "tenant operator revision encode failed".into(),
                })?;
            let operators_value =
                serde_json::to_value(&operators).map_err(|_error| CoreError::Store {
                    reason: "tenant operator allow-set encode failed".into(),
                })?;
            let mutation = StateMutation {
                scope: scope.clone(),
                operations: vec![
                    StateOperation::Set {
                        key: revision_key.clone(),
                        value: revision_value,
                        expected_revision: Some(
                            revision_entry.as_ref().map_or(0, |entry| entry.revision),
                        ),
                    },
                    StateOperation::Set {
                        key: operators_key.clone(),
                        value: operators_value,
                        expected_revision: Some(
                            operators_entry.as_ref().map_or(0, |entry| entry.revision),
                        ),
                    },
                ],
                fencing_token: None,
            };
            match self.state.apply_touched(&context, mutation).await {
                Ok(_) => {
                    let snapshot = Arc::new(candidate);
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

    async fn authorize_execution(
        &self,
        scope: &ProductScope,
        pins: &ExecutionPins,
    ) -> Result<(), CoreError> {
        let snapshot = self.load_snapshot(&scope.organization_id).await?;
        for pin in pins.operators.values() {
            if !snapshot.allows(&pin.kind, pin.package_id.as_deref()) {
                return Err(CoreError::PinnedDependencyUnavailable {
                    dependency: pin.kind.clone(),
                });
            }
        }
        Ok(())
    }

    async fn authorize_registration(
        &self,
        registration: &WorkflowRegistration,
        registry: &dyn OperatorRegistry,
    ) -> Result<(), CoreError> {
        let snapshot = self
            .load_snapshot(&registration.scope.organization_id)
            .await?;
        let WorkflowProgram::Graph { document } = &registration.program else {
            return Ok(());
        };
        for node in &document.nodes {
            self.authorize_node(
                &registration.scope.organization_id,
                &snapshot,
                node,
                registry,
            )?;
        }
        Ok(())
    }
}

/// Volatile policies for hosts without a state store. Only the configured default organization
/// inherits the shared registry; an unconfigured organization starts with a deny-all set.
pub struct VolatileTenantOperatorAuthorization {
    default_organization: Option<String>,
    policies: RwLock<BTreeMap<String, Arc<TenantOperatorAllowSet>>>,
}

impl VolatileTenantOperatorAuthorization {
    pub fn new(default_organization: Option<String>) -> Result<Self, CoreError> {
        if let Some(organization) = &default_organization {
            Component::validate(organization, "default organization")?;
        }
        Ok(Self {
            default_organization,
            policies: RwLock::new(BTreeMap::new()),
        })
    }

    fn absent_policy(&self, organization: &str) -> Arc<TenantOperatorAllowSet> {
        Arc::new(TenantOperatorAllowSet {
            revision: 0,
            operators: if self.default_organization.as_deref() == Some(organization) {
                None
            } else {
                Some(BTreeSet::new())
            },
        })
    }
}

#[async_trait]
impl TenantOperatorAuthorizationPort for VolatileTenantOperatorAuthorization {
    async fn load_allow_set(
        &self,
        organization: &str,
    ) -> Result<Arc<TenantOperatorAllowSet>, CoreError> {
        Component::validate(organization, "organization_id")?;
        Ok(self
            .policies
            .read()
            .await
            .get(organization)
            .map(Arc::clone)
            .unwrap_or_else(|| self.absent_policy(organization)))
    }

    async fn compare_and_set_allow_set(
        &self,
        organization: &str,
        expected_revision: u64,
        operators: BTreeSet<TenantOperatorGrant>,
    ) -> Result<TenantOperatorAllowSet, CoreError> {
        Component::validate(organization, "organization_id")?;
        let mut policies = self.policies.write().await;
        let current = policies
            .get(organization)
            .map(Arc::clone)
            .unwrap_or_else(|| self.absent_policy(organization));
        if current.revision != expected_revision {
            return Err(CoreError::AdminRevisionConflict {
                expected: expected_revision,
                actual: current.revision,
            });
        }
        let next = TenantOperatorAllowSet {
            revision: current
                .revision
                .checked_add(1)
                .ok_or(CoreError::AdminUnavailable)?,
            operators: Some(operators),
        };
        next.validate()?;
        policies.insert(organization.into(), Arc::new(next.clone()));
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use super::{StateBackedTenantOperatorAuthorization, VolatileTenantOperatorAuthorization};
    use crate::adapters::test_support::MemoryStateStore;
    use crate::contracts::ports::{TenantOperatorAuthorizationPort, TenantOperatorGrant};
    use crate::domain::error::CoreError;

    #[tokio::test]
    async fn absent_allow_set_inherits_only_for_the_configured_default_organization() {
        let authorization =
            VolatileTenantOperatorAuthorization::new(Some("local".into())).expect("adapter");

        let default_policy = authorization
            .load_allow_set("local")
            .await
            .expect("default policy");
        let other_policy = authorization
            .load_allow_set("acme")
            .await
            .expect("other policy");

        assert_eq!(default_policy.operators, None);
        assert_eq!(other_policy.operators, Some(BTreeSet::new()));
    }

    #[tokio::test]
    async fn allow_set_updates_use_compare_and_set_revisions() {
        let authorization =
            VolatileTenantOperatorAuthorization::new(Some("local".into())).expect("adapter");
        let operators = BTreeSet::from([TenantOperatorGrant {
            kind: "FLEKTOR.HTTP:REQUEST".into(),
            package_id: Some("flektor.http".into()),
        }]);

        let updated = authorization
            .compare_and_set_allow_set("local", 0, operators.clone())
            .await
            .expect("policy update");
        let loaded = authorization
            .load_allow_set("local")
            .await
            .expect("policy read");
        let stale = authorization
            .compare_and_set_allow_set("local", 0, operators)
            .await;

        assert_eq!(updated.revision, 1);
        assert_eq!(*loaded, updated);
        assert!(matches!(
            stale,
            Err(CoreError::AdminRevisionConflict {
                expected: 0,
                actual: 1
            })
        ));
    }

    #[tokio::test]
    async fn persisted_allow_set_revision_invalidates_other_host_cache() {
        let state = Arc::new(MemoryStateStore::default());
        let host_a =
            StateBackedTenantOperatorAuthorization::new(state.clone(), Some("local".into()))
                .expect("host A adapter");
        let host_b = StateBackedTenantOperatorAuthorization::new(state, Some("local".into()))
            .expect("host B adapter");
        let grant = TenantOperatorGrant {
            kind: "FLEKTOR.HTTP:REQUEST".into(),
            package_id: Some("flektor.http".into()),
        };
        let first = host_a
            .compare_and_set_allow_set("acme", 0, BTreeSet::from([grant.clone()]))
            .await
            .expect("first update");
        let observed = host_b.load_allow_set("acme").await.expect("host B read");
        let second = host_b
            .compare_and_set_allow_set("acme", 1, BTreeSet::new())
            .await
            .expect("second update");
        let refreshed = host_a.load_allow_set("acme").await.expect("host A refresh");

        assert_eq!(first.revision, 1);
        assert_eq!(observed.operators, Some(BTreeSet::from([grant])));
        assert_eq!(second.revision, 2);
        assert_eq!(refreshed.revision, 2);
        assert_eq!(refreshed.operators, Some(BTreeSet::new()));
    }
}
