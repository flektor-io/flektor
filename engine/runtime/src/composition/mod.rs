use std::collections::BTreeSet;
use std::sync::Arc;

use crate::adapters::plugin::{connector_operator_definition, descriptor_to_connector};
use crate::application::operators::BuiltinOperators;
use flektor_plugin_sdk::{
    BackendDescriptor, ConnectorOperatorDefinition, ConnectorPackageManifest,
    StaticConnectorPackage,
};

#[doc(hidden)]
#[allow(unused_imports)]
pub use crate::adapters;
#[doc(hidden)]
#[doc(hidden)]
#[allow(unused_imports)]
pub use flektor_core::expressions;

#[doc(hidden)]
mod composition_internal;
#[doc(hidden)]
pub use composition_internal::internal;

/// Builds the built-in Core connector package.
#[derive(Default)]
pub struct CorePackage;

impl CorePackage {
    /// Creates the package from the application operator catalog.
    #[must_use]
    pub fn build(self) -> StaticConnectorPackage {
        let definitions = BuiltinOperators::definitions();
        let mut installed = definitions
            .iter()
            .map(|definition| definition.descriptor.kind.clone())
            .collect::<BTreeSet<_>>();
        let mut operators = definitions
            .into_iter()
            .map(connector_operator_definition)
            .collect::<Vec<_>>();
        for descriptor in BuiltinOperators::descriptors() {
            if installed.insert(descriptor.kind.clone()) {
                operators.push(ConnectorOperatorDefinition::new(
                    descriptor_to_connector(&descriptor),
                    Arc::new(|_| Ok(())),
                    None,
                    vec![BackendDescriptor::External {
                        backend_id: "flektor.core.native".into(),
                    }],
                ));
            }
        }
        StaticConnectorPackage::new(
            ConnectorPackageManifest::new(
                "flektor.core",
                "flektor.core",
                env!("CARGO_PKG_VERSION"),
            ),
            operators,
        )
    }
}

#[must_use]
pub fn core_package() -> StaticConnectorPackage {
    CorePackage.build()
}

#[cfg(test)]
mod tests {
    use flektor_plugin_sdk::ConnectorPackage;

    use super::{CorePackage, core_package};

    #[test]
    fn core_package_publishes_all_primitives_with_a_stable_digest() {
        // Arrange
        let builder = CorePackage;

        // Act
        let package = builder.build();
        let compatibility_package = core_package();

        // Assert
        assert!(package.validate().is_ok());
        assert_eq!(package.operators().len(), 22);
        assert!(package.catalog_fingerprint().starts_with("sha256:"));
        assert_eq!(
            package.catalog_fingerprint(),
            compatibility_package.catalog_fingerprint()
        );
        assert!(
            package
                .operators()
                .iter()
                .any(|operator| operator.descriptor.kind == "HUMAN_TASK")
        );
    }
}
