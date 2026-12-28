use crate::contracts::ports::{
    ConnectorPackageRegistration, Error, NodeFactory, NodeOperator, NodeRuntime,
    OperatorDescriptor, OperatorRegistration, OperatorRegistry,
};
use crate::contracts::ports::{EffectClass, EffectDeclaration};
use crate::domain::context::NodeContext;
use crate::domain::node::{NodeDefinition, Operation, ResolvedInput, RunOutcome};
use crate::domain::utils::JsonMap;
use async_trait::async_trait;
use serde_json::json;
use std::sync::Arc;

struct FailingNode {
    spec: NodeDefinition,
}

#[async_trait]
impl NodeOperator for FailingNode {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        _input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        Err(Error::Message("fixture failure".into()))
    }
}

struct ValidationNode {
    spec: NodeDefinition,
}

#[async_trait]
impl NodeOperator for ValidationNode {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        _input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        Ok(RunOutcome::complete(JsonMap::from_iter([(
            "valid".into(),
            json!(true),
        )])))
    }
}

pub struct OperatorFixtures;

impl OperatorFixtures {
    fn install(
        registry: &dyn OperatorRegistry,
        kind: &str,
        required_assets: Vec<String>,
        factory: NodeFactory,
    ) {
        registry
            .register_package(ConnectorPackageRegistration {
                owner: format!("runtime-test.{kind}"),
                operators: vec![OperatorRegistration {
                    descriptor: OperatorDescriptor {
                        kind: kind.into(),
                        schema_version: 1,
                        label: kind.into(),
                        description: "runtime fixture".into(),
                        category: "test".into(),
                        config_schema: json!({"type":"object"})
                            .as_object()
                            .cloned()
                            .unwrap_or_default(),
                        output_schema: json!({"type":"object"})
                            .as_object()
                            .cloned()
                            .unwrap_or_default(),
                        graph_rules: json!({"type":"object"})
                            .as_object()
                            .cloned()
                            .unwrap_or_default(),
                        required_assets,
                        effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                        required_ports: if kind == "FLEKTOR.CACHE:OPERATION" {
                            vec!["cache".into()]
                        } else {
                            Default::default()
                        },
                        ..Default::default()
                    },
                    factory,
                }],
                package_pin: None,
            })
            .expect("runtime test connector");
    }

    pub fn install_cache(registry: &dyn OperatorRegistry) {
        Self::install(
            registry,
            "FLEKTOR.CACHE:OPERATION",
            Vec::new(),
            Arc::new(|| {
                Box::new(FailingNode {
                    spec: NodeDefinition {
                        id: "cache".into(),
                        operation: Operation::Custom("FLEKTOR.CACHE:OPERATION".into()),
                        ..NodeDefinition::default()
                    },
                }) as Box<dyn NodeOperator>
            }),
        );
    }

    pub fn install_validation(registry: &dyn OperatorRegistry) {
        Self::install(
            registry,
            "FLEKTOR.DATA:VALIDATE",
            Vec::new(),
            Arc::new(|| {
                Box::new(ValidationNode {
                    spec: NodeDefinition {
                        id: "validate".into(),
                        operation: Operation::Custom("FLEKTOR.DATA:VALIDATE".into()),
                        ..NodeDefinition::default()
                    },
                }) as Box<dyn NodeOperator>
            }),
        );
    }

    pub fn install_decision_table(registry: &dyn OperatorRegistry) {
        Self::install(
            registry,
            "FLEKTOR.ASSET:DECISION_TABLE",
            vec!["asset".into()],
            Arc::new(|| {
                Box::new(ValidationNode {
                    spec: NodeDefinition {
                        id: "decision-table".into(),
                        operation: Operation::Custom("FLEKTOR.ASSET:DECISION_TABLE".into()),
                        ..NodeDefinition::default()
                    },
                }) as Box<dyn NodeOperator>
            }),
        );
    }
}
