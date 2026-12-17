//! In-memory implementation of the operator registry contract.

use crate::domain::error::CoreError;
use crate::domain::state::PackagePin;
use crate::ports::registry::{
    CatalogEntry, ConnectorPackageRegistration, ImplementationState, OperatorDescriptor,
    OperatorRegistration, OperatorRegistry, Registry,
};
use crate::ports::{NodeFactory, RuntimePortSet};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

pub(super) struct StoredOperator {
    descriptor: Arc<OperatorDescriptor>,
    factory: Option<NodeFactory>,
    implementation: ImplementationState,
    owner: Option<String>,
    package_pin: Option<PackagePin>,
}

/// Thread-safe in-memory operator and catalog registry.
pub struct BuiltinRegistry {
    pub(crate) by_kind: RwLock<HashMap<String, NodeFactory>>,
    pub(super) tasks: RwLock<HashMap<String, StoredOperator>>,
    catalog_fingerprint: RwLock<Option<String>>,
}

pub type InMemoryOperatorRegistry = BuiltinRegistry;

impl BuiltinRegistry {
    /// Creates an empty registry with no catalog fingerprint.
    pub fn new() -> Self {
        Self {
            by_kind: RwLock::new(HashMap::new()),
            tasks: RwLock::new(HashMap::new()),
            catalog_fingerprint: RwLock::new(None),
        }
    }

    fn resolve_kind_owned(&self, kind: &str) -> String {
        OperatorDescriptor::normalize_kind(kind).into_owned()
    }

    fn invalidate_catalog_fingerprint(&self) {
        if let Ok(mut fingerprint) = self.catalog_fingerprint.write() {
            *fingerprint = None;
        }
    }

    /// Registers one executable operator implementation.
    pub fn register_task(&self, registration: OperatorRegistration) -> Result<(), CoreError> {
        let implementation =
            OperatorDescriptor::implementation_for_kind(&registration.descriptor.kind)?;
        self.register_registration(registration, implementation, None)
    }

    /// Validates and atomically registers a batch of executable operators.
    pub fn register_batch(
        &self,
        registrations: Vec<OperatorRegistration>,
    ) -> Result<(), CoreError> {
        let mut prepared = Vec::with_capacity(registrations.len());
        let mut kinds = HashSet::with_capacity(registrations.len());
        for mut registration in registrations {
            let implementation =
                OperatorDescriptor::implementation_for_kind(&registration.descriptor.kind)?;
            if registration.descriptor.kind.trim().is_empty() {
                return Err(CoreError::Message {
                    message: "task kind is required".into(),
                });
            }
            let kind =
                OperatorDescriptor::normalize_kind(&registration.descriptor.kind).into_owned();
            registration.descriptor.kind = kind.clone();
            if !OperatorDescriptor::is_control_primitive(&kind)
                && !OperatorDescriptor::is_namespaced_kind(&kind)
            {
                return Err(CoreError::Message {
                    message: format!("custom task kind \"{kind}\" must use a vendor namespace"),
                });
            }
            OperatorDescriptor::validate_descriptor_contract(&registration.descriptor)?;
            if registration.descriptor.schema_version <= 0 {
                return Err(CoreError::Message {
                    message: format!(
                        "operator \"{kind}\" declares schema_version {}; it must be >= 1",
                        registration.descriptor.schema_version
                    ),
                });
            }
            if !kinds.insert(kind.clone()) {
                return Err(CoreError::Message {
                    message: format!("task kind \"{kind}\" appears more than once in the batch"),
                });
            }
            prepared.push((kind, registration, implementation));
        }

        let mut by_kind = self.by_kind.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        let mut tasks = self.tasks.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        for (kind, _, _) in &prepared {
            if by_kind.contains_key(kind) || tasks.contains_key(kind) {
                return Err(CoreError::Message {
                    message: format!("task kind \"{kind}\" is already registered"),
                });
            }
        }
        for (kind, registration, implementation) in prepared {
            by_kind.insert(kind.clone(), registration.factory.clone());
            tasks.insert(
                kind,
                StoredOperator {
                    descriptor: Arc::new(registration.descriptor),
                    factory: Some(registration.factory),
                    implementation,
                    owner: None,
                    package_pin: None,
                },
            );
        }
        self.invalidate_catalog_fingerprint();
        Ok(())
    }

    /// Registers a batch of operators under the supplied package owner.
    pub fn register_batch_owned(
        &self,
        owner: impl Into<String>,
        registrations: Vec<OperatorRegistration>,
    ) -> Result<(), CoreError> {
        let owner = owner.into();
        if owner.trim().is_empty() {
            return Err(CoreError::Message {
                message: "operator package owner is required".into(),
            });
        }
        let mut prepared = Vec::with_capacity(registrations.len());
        let mut kinds = HashSet::with_capacity(registrations.len());
        for mut registration in registrations {
            let kind =
                OperatorDescriptor::normalize_kind(&registration.descriptor.kind).into_owned();
            registration.descriptor.kind = kind.clone();
            if !OperatorDescriptor::is_namespaced_kind(&kind) {
                return Err(CoreError::Message {
                    message: format!("installed package operator \"{kind}\" must use a namespace"),
                });
            }
            OperatorDescriptor::validate_descriptor_contract(&registration.descriptor)?;
            if registration.descriptor.schema_version <= 0 {
                return Err(CoreError::Message {
                    message: format!(
                        "operator \"{kind}\" declares schema_version {}; it must be >= 1",
                        registration.descriptor.schema_version
                    ),
                });
            }
            if !kinds.insert(kind.clone()) {
                return Err(CoreError::Message {
                    message: format!("task kind \"{kind}\" appears more than once in the package"),
                });
            }
            prepared.push((kind, registration));
        }

        let mut by_kind = self.by_kind.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        let mut tasks = self.tasks.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        if let Some((kind, _)) = prepared.iter().find(|(kind, _)| {
            by_kind.contains_key(kind)
                || tasks.get(kind).is_some_and(|stored| {
                    stored.owner.as_deref() != Some(owner.as_str())
                        || stored.implementation != ImplementationState::Available
                })
        }) {
            return Err(CoreError::Message {
                message: format!("task kind \"{kind}\" is already registered"),
            });
        }
        for (kind, registration) in prepared {
            if let Some(existing) = tasks.get_mut(&kind) {
                existing.factory = Some(registration.factory.clone());
                existing.implementation = ImplementationState::Installed;
                by_kind.insert(kind, registration.factory);
            } else {
                by_kind.insert(kind.clone(), registration.factory.clone());
                tasks.insert(
                    kind,
                    StoredOperator {
                        descriptor: Arc::new(registration.descriptor),
                        factory: Some(registration.factory),
                        implementation: ImplementationState::Installed,
                        owner: Some(owner.clone()),
                        package_pin: None,
                    },
                );
            }
        }
        self.invalidate_catalog_fingerprint();
        Ok(())
    }

    /// Registers a connector package without additional catalog entries.
    pub fn register_package(
        &self,
        registration: ConnectorPackageRegistration,
    ) -> Result<(), CoreError> {
        self.register_package_with_catalog(registration, Vec::new())
    }

    /// Registers a connector package together with its operator catalog entries.
    pub fn register_package_with_catalog(
        &self,
        registration: ConnectorPackageRegistration,
        mut catalog: Vec<CatalogEntry>,
    ) -> Result<(), CoreError> {
        let owner = registration.owner.trim().to_owned();
        if owner.is_empty() {
            return Err(CoreError::Message {
                message: "operator package owner is required".into(),
            });
        }
        let package_pin = registration.package_pin;
        if let Some(pin) = &package_pin {
            pin.validate()?;
            if pin.package_id != owner {
                return Err(CoreError::InvalidCommand {
                    reason: "verified package pin identity does not match its registry owner"
                        .into(),
                });
            }
        }
        let mut operators = Vec::with_capacity(registration.operators.len());
        let mut kinds = HashSet::new();
        for mut registration in registration.operators {
            let kind =
                OperatorDescriptor::normalize_kind(&registration.descriptor.kind).into_owned();
            registration.descriptor.kind = kind.clone();
            if !OperatorDescriptor::is_namespaced_kind(&kind) {
                return Err(CoreError::Message {
                    message: format!("installed package operator \"{kind}\" must use a namespace"),
                });
            }
            OperatorDescriptor::validate_descriptor_contract(&registration.descriptor)?;
            if registration.descriptor.schema_version <= 0 {
                return Err(CoreError::Message {
                    message: format!(
                        "operator \"{kind}\" declares schema_version {}; it must be >= 1",
                        registration.descriptor.schema_version
                    ),
                });
            }
            if !kinds.insert(kind.clone()) {
                return Err(CoreError::Message {
                    message: format!("task kind \"{kind}\" appears more than once in the package"),
                });
            }
            operators.push((kind, registration));
        }

        let mut metadata = Vec::with_capacity(catalog.len());
        for mut entry in catalog.drain(..) {
            let kind = OperatorDescriptor::normalize_kind(&entry.descriptor.kind).into_owned();
            entry.descriptor.kind = kind.clone();
            if !OperatorDescriptor::is_namespaced_kind(&kind) {
                return Err(CoreError::Message {
                    message: format!("installed package operator \"{kind}\" must use a namespace"),
                });
            }
            OperatorDescriptor::validate_descriptor_contract(&entry.descriptor)?;
            if entry.descriptor.schema_version <= 0 {
                return Err(CoreError::Message {
                    message: format!(
                        "operator \"{kind}\" declares schema_version {}; it must be >= 1",
                        entry.descriptor.schema_version
                    ),
                });
            }
            if !kinds.insert(kind.clone()) {
                return Err(CoreError::Message {
                    message: format!("task kind \"{kind}\" appears more than once in the package"),
                });
            }
            metadata.push((kind, entry.descriptor));
        }

        // Hold every mutable registry lock before changing entries. This makes a
        // package install a single transaction: a poisoned lock or a concurrent
        // collision cannot leave executable entries without their metadata.
        let mut by_kind = self.by_kind.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        let mut tasks = self.tasks.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        for (kind, _) in &operators {
            if by_kind.contains_key(kind)
                || tasks.get(kind).is_some_and(|stored| {
                    stored.owner.as_deref() != Some(owner.as_str())
                        || stored.implementation != ImplementationState::Available
                        || package_pin
                            .as_ref()
                            .zip(stored.package_pin.as_ref())
                            .is_some_and(|(incoming, existing)| incoming != existing)
                })
            {
                return Err(CoreError::Message {
                    message: format!("task kind \"{kind}\" is already registered"),
                });
            }
        }
        for (kind, _) in &metadata {
            if by_kind.contains_key(kind)
                || tasks.get(kind).is_some_and(|stored| {
                    stored.owner.as_deref() != Some(owner.as_str())
                        || stored.implementation != ImplementationState::Available
                        || package_pin
                            .as_ref()
                            .zip(stored.package_pin.as_ref())
                            .is_some_and(|(incoming, existing)| incoming != existing)
                })
            {
                return Err(CoreError::Message {
                    message: format!("task kind \"{kind}\" is already registered"),
                });
            }
        }
        for (kind, registration) in operators {
            let existing_pin = tasks
                .get(&kind)
                .and_then(|stored| stored.package_pin.clone());
            by_kind.insert(kind.clone(), registration.factory.clone());
            tasks.insert(
                kind,
                StoredOperator {
                    descriptor: Arc::new(registration.descriptor),
                    factory: Some(registration.factory),
                    implementation: ImplementationState::Installed,
                    owner: Some(owner.clone()),
                    package_pin: package_pin.clone().or(existing_pin),
                },
            );
        }
        for (kind, descriptor) in metadata {
            let existing_pin = tasks
                .get(&kind)
                .and_then(|stored| stored.package_pin.clone());
            tasks.insert(
                kind,
                StoredOperator {
                    descriptor: Arc::new(descriptor),
                    factory: None,
                    implementation: ImplementationState::Available,
                    owner: Some(owner.clone()),
                    package_pin: package_pin.clone().or(existing_pin),
                },
            );
        }
        self.invalidate_catalog_fingerprint();
        Ok(())
    }

    /// Removes every operator owned by a package and returns the removal count.
    pub fn unregister_owner(&self, owner: &str) -> Result<usize, CoreError> {
        let mut by_kind = self.by_kind.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        let mut tasks = self.tasks.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        let kinds = tasks
            .iter()
            .filter(|(_, stored)| stored.owner.as_deref() == Some(owner))
            .map(|(kind, _)| kind.clone())
            .collect::<Vec<_>>();
        for kind in &kinds {
            tasks.remove(kind);
            by_kind.remove(kind);
        }
        if !kinds.is_empty() {
            self.invalidate_catalog_fingerprint();
        }
        Ok(kinds.len())
    }

    fn register_registration(
        &self,
        mut registration: OperatorRegistration,
        implementation: ImplementationState,
        owner: Option<String>,
    ) -> Result<(), CoreError> {
        if registration.descriptor.kind.is_empty() {
            return Err(CoreError::Message {
                message: "task kind is required".into(),
            });
        }
        let kind = OperatorDescriptor::normalize_kind(&registration.descriptor.kind).into_owned();
        registration.descriptor.kind = kind.clone();
        if !OperatorDescriptor::is_control_primitive(&kind)
            && !OperatorDescriptor::is_namespaced_kind(&kind)
        {
            return Err(CoreError::Message {
                message: format!("custom task kind \"{kind}\" must use a vendor namespace"),
            });
        }
        OperatorDescriptor::validate_descriptor_contract(&registration.descriptor)?;
        if registration.descriptor.schema_version <= 0 {
            return Err(CoreError::Message {
                message: format!(
                    "operator \"{kind}\" declares schema_version {}; it must be >= 1",
                    registration.descriptor.schema_version
                ),
            });
        }

        let mut by_kind = self.by_kind.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        if by_kind.contains_key(&kind) {
            return Err(CoreError::Message {
                message: format!("task kind \"{kind}\" is already registered"),
            });
        }

        let mut tasks = self.tasks.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        if tasks.contains_key(&kind) {
            return Err(CoreError::Message {
                message: format!("task kind \"{kind}\" is already registered"),
            });
        }

        by_kind.insert(kind.clone(), registration.factory.clone());
        tasks.insert(
            kind,
            StoredOperator {
                descriptor: Arc::new(registration.descriptor),
                factory: Some(registration.factory),
                implementation,
                owner,
                package_pin: None,
            },
        );
        self.invalidate_catalog_fingerprint();
        Ok(())
    }

    /// Registers one catalog descriptor without an executable implementation.
    pub fn register_catalog(&self, entry: CatalogEntry) -> Result<(), CoreError> {
        self.register_catalog_with_factory(entry, None)
    }

    /// Atomically registers catalog descriptors under a package owner.
    pub fn register_catalog_batch_owned(
        &self,
        owner: impl Into<String>,
        entries: Vec<CatalogEntry>,
    ) -> Result<(), CoreError> {
        let owner = owner.into();
        if owner.trim().is_empty() {
            return Err(CoreError::Message {
                message: "operator package owner is required".into(),
            });
        }
        let mut prepared = Vec::with_capacity(entries.len());
        let mut kinds = HashSet::with_capacity(entries.len());
        for mut entry in entries {
            let kind = OperatorDescriptor::normalize_kind(&entry.descriptor.kind).into_owned();
            entry.descriptor.kind = kind.clone();
            if !OperatorDescriptor::is_namespaced_kind(&kind) {
                return Err(CoreError::Message {
                    message: format!("installed package operator \"{kind}\" must use a namespace"),
                });
            }
            OperatorDescriptor::validate_descriptor_contract(&entry.descriptor)?;
            if entry.descriptor.schema_version <= 0 {
                return Err(CoreError::Message {
                    message: format!(
                        "operator \"{kind}\" declares schema_version {}; it must be >= 1",
                        entry.descriptor.schema_version
                    ),
                });
            }
            if !kinds.insert(kind.clone()) {
                return Err(CoreError::Message {
                    message: format!("task kind \"{kind}\" appears more than once in the package"),
                });
            }
            entry.implementation = ImplementationState::Available;
            prepared.push((kind, entry));
        }
        let by_kind = self.by_kind.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        let mut tasks = self.tasks.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        if let Some((kind, _)) = prepared.iter().find(|(kind, _)| {
            tasks
                .get(kind)
                .is_some_and(|stored| stored.owner.as_deref() != Some(owner.as_str()))
                || by_kind.contains_key(kind)
        }) {
            return Err(CoreError::Message {
                message: format!("task kind \"{kind}\" is already registered"),
            });
        }
        for (kind, entry) in prepared {
            tasks.insert(
                kind,
                StoredOperator {
                    descriptor: Arc::new(entry.descriptor),
                    factory: None,
                    implementation: ImplementationState::Available,
                    owner: Some(owner.clone()),
                    package_pin: None,
                },
            );
        }
        self.invalidate_catalog_fingerprint();
        Ok(())
    }

    /// Registers a catalog descriptor and optionally its executable factory.
    pub fn register_catalog_with_factory(
        &self,
        mut entry: CatalogEntry,
        factory: Option<NodeFactory>,
    ) -> Result<(), CoreError> {
        if entry.descriptor.kind.trim().is_empty() {
            return Err(CoreError::Message {
                message: "task kind is required".into(),
            });
        }
        let kind = OperatorDescriptor::normalize_kind(&entry.descriptor.kind).into_owned();
        entry.descriptor.kind = kind.clone();
        if !OperatorDescriptor::is_control_primitive(&kind)
            && !OperatorDescriptor::is_namespaced_kind(&kind)
        {
            return Err(CoreError::Message {
                message: format!("custom task kind \"{kind}\" must use a vendor namespace"),
            });
        }
        OperatorDescriptor::validate_descriptor_contract(&entry.descriptor)?;
        if entry.descriptor.schema_version <= 0 {
            return Err(CoreError::Message {
                message: format!(
                    "operator \"{kind}\" declares schema_version {}; it must be >= 1",
                    entry.descriptor.schema_version
                ),
            });
        }

        let mut by_kind = self.by_kind.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        if by_kind.contains_key(&kind) {
            return Err(CoreError::Message {
                message: format!("task kind \"{kind}\" is already registered"),
            });
        }
        let mut tasks = self.tasks.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        if tasks.contains_key(&kind) {
            return Err(CoreError::Message {
                message: format!("task kind \"{kind}\" is already registered"),
            });
        }
        if let Some(factory) = &factory {
            by_kind.insert(kind.clone(), factory.clone());
        }
        tasks.insert(
            kind,
            StoredOperator {
                descriptor: Arc::new(entry.descriptor),
                factory,
                implementation: entry.implementation,
                owner: None,
                package_pin: None,
            },
        );
        self.invalidate_catalog_fingerprint();
        Ok(())
    }

    /// Replaces an installed operator while preserving its schema version.
    pub fn replace_task(&self, mut registration: OperatorRegistration) -> Result<(), CoreError> {
        if registration.descriptor.kind.trim().is_empty() {
            return Err(CoreError::Message {
                message: "task kind is required".into(),
            });
        }
        let kind = OperatorDescriptor::normalize_kind(&registration.descriptor.kind).into_owned();
        registration.descriptor.kind = kind.clone();
        if !OperatorDescriptor::is_control_primitive(&kind)
            && !OperatorDescriptor::is_namespaced_kind(&kind)
        {
            return Err(CoreError::Message {
                message: format!("custom task kind \"{kind}\" must use a vendor namespace"),
            });
        }
        OperatorDescriptor::validate_descriptor_contract(&registration.descriptor)?;
        if registration.descriptor.schema_version <= 0 {
            return Err(CoreError::Message {
                message: format!(
                    "operator \"{kind}\" declares schema_version {}; it must be >= 1",
                    registration.descriptor.schema_version
                ),
            });
        }
        let mut by_kind = self.by_kind.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        let mut tasks = self.tasks.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        let existing = tasks.get_mut(&kind).ok_or_else(|| CoreError::Message {
            message: format!("cannot replace unregistered operator \"{kind}\""),
        })?;
        if existing.implementation == ImplementationState::ControlPrimitive {
            return Err(CoreError::Message {
                message: format!(
                    "cannot replace core operator \"{kind}\"; register a namespaced operator instead"
                ),
            });
        }
        if existing.descriptor.schema_version != registration.descriptor.schema_version {
            return Err(CoreError::Message {
                message: format!("operator \"{kind}\" replacement changes schema_version"),
            });
        }
        let factory = registration.factory;
        by_kind.insert(kind, factory.clone());
        existing.factory = Some(factory);
        Ok(())
    }

    /// Reports whether an operator kind is registered in the registry.
    pub fn contains_kind(&self, kind: &str) -> bool {
        let kind = self.resolve_kind_owned(kind);
        if self
            .tasks
            .read()
            .is_ok_and(|tasks| tasks.contains_key(&kind))
        {
            return true;
        }
        self.by_kind
            .read()
            .is_ok_and(|by_kind| by_kind.contains_key(&kind))
    }

    /// Returns the catalog descriptor for an operator kind, if registered.
    pub fn descriptor_for(&self, kind: &str) -> Option<Arc<OperatorDescriptor>> {
        let tasks = self.tasks.read().ok()?;
        tasks
            .get(&self.resolve_kind_owned(kind))
            .map(|stored| stored.descriptor.clone())
    }

    /// Returns the package pin associated with an operator kind, if present.
    pub fn package_pin_for(&self, kind: &str) -> Option<PackagePin> {
        let tasks = self.tasks.read().ok()?;
        tasks
            .get(&self.resolve_kind_owned(kind))
            .and_then(|stored| stored.package_pin.clone())
    }

    /// Returns an executable operator descriptor and factory when both are installed.
    pub fn operator_for(&self, kind: &str) -> Option<(Arc<OperatorDescriptor>, NodeFactory)> {
        let tasks = self.tasks.read().ok()?;
        tasks
            .get(&self.resolve_kind_owned(kind))
            .and_then(|stored| {
                stored
                    .factory
                    .clone()
                    .map(|factory| (stored.descriptor.clone(), factory))
            })
    }

    /// Lists descriptors for all registered operators.
    pub fn list_task_descriptors(&self) -> Vec<OperatorDescriptor> {
        let Ok(tasks) = self.tasks.read() else {
            return Vec::new();
        };
        tasks
            .values()
            .map(|stored| (*stored.descriptor).clone())
            .collect()
    }
}

impl Default for BuiltinRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl Registry for BuiltinRegistry {
    fn register(&self, kind: &str, factory: NodeFactory) -> Result<(), CoreError> {
        let kind = OperatorDescriptor::normalize_kind(kind).into_owned();
        if kind.is_empty() {
            return Err(CoreError::Message {
                message: "registry kind and factory are required".into(),
            });
        }
        let mut by_kind = self.by_kind.write().map_err(|_| CoreError::Message {
            message: "registry lock poisoned".into(),
        })?;
        if by_kind.contains_key(&kind) {
            return Err(CoreError::Message {
                message: format!("node kind \"{kind}\" is already registered"),
            });
        }
        by_kind.insert(kind, factory);
        Ok(())
    }

    fn lookup(&self, kind: &str) -> Option<NodeFactory> {
        let by_kind = self.by_kind.read().ok()?;
        by_kind.get(&self.resolve_kind_owned(kind)).cloned()
    }

    fn contains_kind(&self, kind: &str) -> bool {
        BuiltinRegistry::contains_kind(self, kind)
    }

    fn as_operator_registry(&self) -> &dyn OperatorRegistry {
        self
    }

    fn required_ports(&self, kind: &str) -> Vec<String> {
        BuiltinRegistry::descriptor_for(self, kind)
            .map(|descriptor| descriptor.required_ports.clone())
            .unwrap_or_default()
    }

    fn required_port_set(&self, kind: &str) -> Result<RuntimePortSet, CoreError> {
        BuiltinRegistry::descriptor_for(self, kind).map_or_else(
            || Ok(RuntimePortSet::default()),
            |descriptor| descriptor.typed_required_ports(),
        )
    }

    fn register_catalog_batch_owned(
        &self,
        owner: String,
        entries: Vec<CatalogEntry>,
    ) -> Result<(), CoreError> {
        BuiltinRegistry::register_catalog_batch_owned(self, owner, entries)
    }
}

impl OperatorRegistry for BuiltinRegistry {
    fn catalog_fingerprint(&self) -> String {
        if let Ok(cached) = self.catalog_fingerprint.read()
            && let Some(fingerprint) = cached.as_ref()
        {
            return fingerprint.clone();
        }
        let Ok(tasks) = self.tasks.read() else {
            return "poisoned-registry".into();
        };
        let mut entries = tasks
            .values()
            .map(|stored| CatalogEntry::new((*stored.descriptor).clone(), stored.implementation))
            .collect::<Vec<_>>();
        entries.sort_by(|left, right| left.descriptor.kind.cmp(&right.descriptor.kind));
        let encoded = serde_json::to_vec(&entries).unwrap_or_default();
        let mut hasher = Sha256::new();
        hasher.update(encoded);
        let fingerprint = format!("sha256:{}", hex::encode(hasher.finalize()));
        if let Ok(mut cached) = self.catalog_fingerprint.write() {
            *cached = Some(fingerprint.clone());
        }
        fingerprint
    }

    fn register_package(
        &self,
        registration: ConnectorPackageRegistration,
    ) -> Result<(), CoreError> {
        BuiltinRegistry::register_package(self, registration)
    }

    fn register_package_with_catalog(
        &self,
        registration: ConnectorPackageRegistration,
        catalog: Vec<CatalogEntry>,
    ) -> Result<(), CoreError> {
        BuiltinRegistry::register_package_with_catalog(self, registration, catalog)
    }

    fn register_batch_owned(
        &self,
        owner: String,
        registrations: Vec<OperatorRegistration>,
    ) -> Result<(), CoreError> {
        BuiltinRegistry::register_batch_owned(self, owner, registrations)
    }

    fn register_task(&self, registration: OperatorRegistration) -> Result<(), CoreError> {
        BuiltinRegistry::register_task(self, registration)
    }

    fn register_batch(&self, registrations: Vec<OperatorRegistration>) -> Result<(), CoreError> {
        BuiltinRegistry::register_batch(self, registrations)
    }

    fn register_catalog(&self, entry: CatalogEntry) -> Result<(), CoreError> {
        BuiltinRegistry::register_catalog(self, entry)
    }

    fn register_catalog_batch_owned(
        &self,
        owner: String,
        entries: Vec<CatalogEntry>,
    ) -> Result<(), CoreError> {
        BuiltinRegistry::register_catalog_batch_owned(self, owner, entries)
    }

    fn register_catalog_with_factory(
        &self,
        entry: CatalogEntry,
        factory: NodeFactory,
    ) -> Result<(), CoreError> {
        BuiltinRegistry::register_catalog_with_factory(self, entry, Some(factory))
    }

    fn replace_task(&self, registration: OperatorRegistration) -> Result<(), CoreError> {
        BuiltinRegistry::replace_task(self, registration)
    }

    fn contains_kind(&self, kind: &str) -> bool {
        BuiltinRegistry::contains_kind(self, kind)
    }

    fn descriptor_for(&self, kind: &str) -> Option<Arc<OperatorDescriptor>> {
        BuiltinRegistry::descriptor_for(self, kind)
    }

    fn list_task_descriptors(&self) -> Vec<OperatorDescriptor> {
        BuiltinRegistry::list_task_descriptors(self)
    }

    fn package_pin_for(&self, kind: &str) -> Option<PackagePin> {
        BuiltinRegistry::package_pin_for(self, kind)
    }

    fn catalog_entry(&self, kind: &str) -> Option<CatalogEntry> {
        let tasks = self.tasks.read().ok()?;
        tasks
            .get(&self.resolve_kind_owned(kind))
            .map(|stored| CatalogEntry::new((*stored.descriptor).clone(), stored.implementation))
    }

    fn list_catalog_entries(&self) -> Vec<CatalogEntry> {
        let Ok(tasks) = self.tasks.read() else {
            return Vec::new();
        };
        tasks
            .values()
            .map(|stored| CatalogEntry::new((*stored.descriptor).clone(), stored.implementation))
            .collect()
    }
}
