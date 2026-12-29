use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub trait ExtensionResourceOwner: Send + Sync {
    fn name(&self) -> &str;
    fn quiesce(&self) -> Pin<Box<dyn Future<Output = ()> + Send>>;
    fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

#[derive(Clone, Default)]
pub struct ExtensionResources {
    owners: Vec<Arc<dyn ExtensionResourceOwner>>,
}

impl Debug for ExtensionResources {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_list()
            .entries(self.owners.iter().map(|owner| owner.name()))
            .finish()
    }
}

impl ExtensionResources {
    pub fn register(&mut self, owner: Arc<dyn ExtensionResourceOwner>) {
        self.owners.push(owner);
    }

    pub fn is_empty(&self) -> bool {
        self.owners.is_empty()
    }

    pub fn len(&self) -> usize {
        self.owners.len()
    }

    pub async fn quiesce(&self) {
        for owner in &self.owners {
            owner.quiesce().await;
        }
    }

    pub async fn shutdown(&self) {
        for owner in &self.owners {
            owner.shutdown().await;
        }
    }

    pub async fn graceful_shutdown(&self) {
        self.quiesce().await;
        self.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use crate::adapters::plugin::resources::{ExtensionResourceOwner, ExtensionResources};
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};

    struct TestOwner {
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl ExtensionResourceOwner for TestOwner {
        fn name(&self) -> &str {
            "test-owner"
        }

        fn quiesce(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            let events = Arc::clone(&self.events);
            Box::pin(async move { events.lock().unwrap().push("quiesce") })
        }

        fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            let events = Arc::clone(&self.events);
            Box::pin(async move { events.lock().unwrap().push("shutdown") })
        }
    }

    #[test]
    fn resources_start_empty_and_debug_lists_registered_owner_names() {
        // Arrange
        let mut resources = ExtensionResources::default();
        let events = Arc::new(Mutex::new(Vec::new()));

        // Act
        let initially_empty = resources.is_empty();
        resources.register(Arc::new(TestOwner { events }));
        let debug = format!("{resources:?}");

        // Assert
        assert!(initially_empty);
        assert!(!resources.is_empty());
        assert_eq!(resources.len(), 1);
        assert_eq!(debug, "[\"test-owner\"]");
    }

    #[tokio::test]
    async fn resources_quiesce_and_shutdown_all_registered_owners_in_order() {
        // Arrange
        let events = Arc::new(Mutex::new(Vec::new()));
        let mut resources = ExtensionResources::default();
        resources.register(Arc::new(TestOwner {
            events: Arc::clone(&events),
        }));

        // Act
        resources.quiesce().await;
        resources.shutdown().await;

        // Assert
        assert_eq!(*events.lock().unwrap(), vec!["quiesce", "shutdown"]);
    }
}
