use super::node::VolatileNode;
use super::*;

pub struct VolatileRegistry {
    base: Option<Arc<dyn Registry>>,
    mocks: HashMap<String, JsonMap>,
}

impl VolatileRegistry {
    pub fn new(base: Option<Arc<dyn Registry>>, mocks: HashMap<String, JsonMap>) -> Arc<Self> {
        Arc::new(Self { base, mocks })
    }

    fn base_catalog(&self) -> Option<&dyn OperatorRegistry> {
        self.base.as_ref().map(|base| base.as_operator_registry())
    }
}

impl OperatorRegistry for VolatileRegistry {
    fn register_task(&self, registration: OperatorRegistration) -> Result<(), CoreError> {
        self.base_catalog()
            .ok_or_else(|| CoreError::Message {
                message: "mock registry base is required".into(),
            })?
            .register_task(registration)
    }

    fn contains_kind(&self, kind: &str) -> bool {
        self.base_catalog()
            .is_some_and(|catalog| catalog.contains_kind(kind))
    }

    fn descriptor_for(&self, kind: &str) -> Option<Arc<OperatorDescriptor>> {
        self.base_catalog()?.descriptor_for(kind)
    }

    fn list_task_descriptors(&self) -> Vec<OperatorDescriptor> {
        self.base_catalog()
            .map(OperatorRegistry::list_task_descriptors)
            .unwrap_or_default()
    }

    fn catalog_entry(&self, kind: &str) -> Option<CatalogEntry> {
        self.base_catalog()?.catalog_entry(kind)
    }

    fn catalog_fingerprint(&self) -> String {
        self.base_catalog().map_or_else(
            || "mock-registry-without-base".to_string(),
            OperatorRegistry::catalog_fingerprint,
        )
    }
}

impl Registry for VolatileRegistry {
    fn register(&self, kind: &str, factory: NodeFactory) -> Result<(), CoreError> {
        self.base
            .as_ref()
            .ok_or_else(|| CoreError::Message {
                message: "mock registry base is required".into(),
            })?
            .register(kind, factory)
    }

    fn as_operator_registry(&self) -> &dyn OperatorRegistry {
        self
    }

    fn lookup(&self, kind: &str) -> Option<NodeFactory> {
        let base_factory = self.base.as_ref().and_then(|base| base.lookup(kind));
        if base_factory.is_none() && self.base.is_some() && self.mocks.is_empty() {
            return None;
        }
        let mocks = self.mocks.clone();
        Some(Arc::new(move || {
            let base = base_factory.as_ref().map(|factory| factory());
            Box::new(VolatileNode {
                base,
                mocks: mocks.clone(),
            }) as Box<dyn NodeOperator>
        }))
    }
}
