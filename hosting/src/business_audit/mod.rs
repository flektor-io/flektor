//! Business audit: capabilities, operators, read authorization, and Host composition.

mod authorization;
mod capability;
mod operators;

pub use authorization::AuditGrantAuthorization;
pub use capability::{
    AuditAppendCapability, AuditExternalPrincipal, AuditExternalQueryAuthenticatorPort,
    AuditExternalQueryError, AuditExternalQueryService, AuditQueryCapability,
};
pub use operators::{
    AUDIT_APPEND_OPERATOR, AUDIT_QUERY_OPERATOR, AuditProducerRouter, audit_package,
};

use std::sync::Arc;

use flektor_contracts::ports::{
    AuditAttributesSchema, AuditDurability, AuditError, AuditStorePort,
};
use serde_json::Value;

use crate::host::AdapterBundle;

/// The audit store of a Host and the grants that authorize its reads.
#[derive(Clone)]
pub struct BusinessAudit {
    store: Arc<dyn AuditStorePort>,
    authorization: Arc<AuditGrantAuthorization>,
    query_enabled: bool,
}

impl BusinessAudit {
    /// Returns the audit store.
    pub fn store(&self) -> Arc<dyn AuditStorePort> {
        Arc::clone(&self.store)
    }

    /// Returns the read authorization, to which a Host adds the grants of its callers.
    pub fn authorization(&self) -> Arc<AuditGrantAuthorization> {
        Arc::clone(&self.authorization)
    }

    /// Reports whether the Host serves the external query route.
    pub fn query_enabled(&self) -> bool {
        self.query_enabled
    }

    /// Adds the capabilities and the operators of `store` to the adapters of a Host.
    ///
    /// The store has to be durable.
    pub fn compose(
        adapters: AdapterBundle,
        store: Arc<dyn AuditStorePort>,
        producers: impl IntoIterator<Item = (String, Value)>,
        query_enabled: bool,
    ) -> Result<AdapterBundle, AuditError> {
        if store.durability() != AuditDurability::Durable {
            return Err(AuditError::Invalid(
                "business audit needs synchronous_commit at on or remote_apply",
            ));
        }
        let producers = producers
            .into_iter()
            .map(|(producer_id, schema)| {
                AuditAppendCapability::new(
                    Arc::clone(&store),
                    producer_id.clone(),
                    AuditAttributesSchema::new(schema)?,
                )
                .map(|capability| (producer_id, capability))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let (append, requirements) = AuditProducerRouter::bind(producers)?;
        let authorization = Arc::new(AuditGrantAuthorization::default());
        let query = AuditQueryCapability::new(Arc::clone(&store), authorization.clone());
        let package = audit_package(requirements, query.requirement())
            .map_err(|_| AuditError::Invalid("the audit operator package is invalid"))?;
        let query = query
            .binding()
            .map_err(|_| AuditError::Invalid("the query capability binding is invalid"))?;
        Ok(adapters
            .capability(append)
            .capability(query)
            .connector_package(Box::new(package))
            .business_audit(Self {
                store,
                authorization,
                query_enabled,
            }))
    }
}
