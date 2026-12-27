pub mod basics {
    use flektor_sdk::{RetryPolicy, Workflow};

    #[expect(
        clippy::expect_used,
        reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
    )]
    pub fn retry_and_delay() -> Workflow {
        let mut workflow = Workflow::create("durable-retry-delay");
        let delay = workflow.delay("wait", 250);
        let work = workflow
            .node_named("work", "demo.unreliable")
            .retries(RetryPolicy {
                max_attempts: 3,
                backoff_ms: 100,
                max_backoff_ms: Some(1_000),
                backoff_multiplier: Some(2.0),
                retry_on: None,
                on_max_attempts: Default::default(),
                max_next_delay_ms: None,
                expiration_ms: None,
                non_retryable: None,
                retry_if: None,
            })
            .handle();
        workflow.edge(delay.succeeded(), work);
        workflow.entry([delay]);
        workflow.build().expect("example is valid")
    }
}

pub mod entities {
    use flektor_sdk::{EntityDefinition, EntityDefinitionBuilder, Version};
    use serde_json::json;

    #[expect(
        clippy::expect_used,
        reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
    )]
    pub fn inventory() -> EntityDefinition {
        EntityDefinitionBuilder::new("inventory", Version::init())
            .state_schema(json!({
                "type": "object",
                "properties": {"available": {"type": "integer"}}
            }))
            .command("reserve")
            .command("release")
            .query("available")
            .build()
            .expect("entity definition is valid")
    }
}

pub mod patterns {
    use flektor_sdk::{EntityTargetBuilder, ValueExpr, Workflow};
    use serde_json::json;

    #[expect(
        clippy::expect_used,
        reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
    )]
    pub fn payment_saga() -> Workflow {
        let mut workflow = Workflow::create("payment-saga");
        let input = workflow.input();
        let charge = workflow
            .node_named("charge", "billing.charge")
            .input([("order", input)]);
        let input = workflow.input();
        let compensate = workflow
            .node_named("refund", "billing.refund")
            .input([("order", input)]);
        workflow.edge(charge.failed(), compensate);
        workflow.entry([charge]);
        let _ = compensate;
        workflow.build().expect("saga is valid")
    }

    #[expect(
        clippy::expect_used,
        reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
    )]
    pub fn inventory_call() -> Workflow {
        let mut workflow = Workflow::create("inventory-call");
        let target = EntityTargetBuilder::command(
            "org",
            "commerce",
            "production",
            "inventory",
            "sku-1",
            "reserve",
        )
        .build()
        .expect("target is valid");
        let call = workflow.entity_call(
            "reserve",
            target,
            ValueExpr::Literal(json!({"quantity": 1})),
        );
        workflow.entry([call]);
        workflow.build().expect("entity call is valid")
    }
}

pub mod integrations {
    use flektor_sdk::{
        EntityCommandBindingBuilder, ProductScope, SourceBinding, SourceBindingBuilder,
        ValueExpression, Workflow,
    };
    use serde_json::json;

    #[expect(
        clippy::expect_used,
        reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
    )]
    pub fn wait_for_external_event() -> (Workflow, SourceBinding) {
        let mut workflow = Workflow::create("external-event");
        let wait = workflow.wait_for("payment", "payment.approved", "order-1", 60_000);
        workflow.entry([wait]);
        let binding = SourceBindingBuilder::new(
            ProductScope::default(),
            "payments-reference",
            "reference",
            "payments",
        )
        .event_wait(
            "payment.approved",
            "order-1",
            format!("sha256:{}", "a".repeat(64)),
        )
        .build()
        .expect("binding is valid");
        (workflow.build().expect("workflow is valid"), binding)
    }

    #[expect(
        clippy::expect_used,
        reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
    )]
    pub fn event_to_inventory_command() -> SourceBinding {
        SourceBindingBuilder::new(
            ProductScope::default(),
            "inventory-events",
            "reference",
            "inventory",
        )
        .entity_command(
            EntityCommandBindingBuilder::new(
                "org",
                "commerce",
                "default",
                "production",
                "inventory",
                "reserve",
            )
            .key(ValueExpression::Path("$.payload.sku".into())),
        )
        .build()
        .expect("entity command binding is valid")
    }

    fn _payload_shape() -> serde_json::Value {
        json!({"sku": "sku-1", "quantity": 1})
    }
}

pub mod applications {
    use flektor_sdk::{EntityTargetBuilder, ValueExpr, Workflow};
    use serde_json::json;

    #[expect(
        clippy::expect_used,
        reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
    )]
    pub fn batching_and_rate_limiting() -> Workflow {
        let mut workflow = Workflow::create("batching-rate-limit");
        let input = workflow.input();
        let target = EntityTargetBuilder::command(
            "org",
            "commerce",
            "production",
            "rate-limiter",
            "global",
            "admit",
        )
        .build()
        .expect("target is valid");
        let admit = workflow.entity_call("admit", target, ValueExpr::Literal(json!({"cost": 1})));
        let process = workflow
            .node_named("process", "orders.process")
            .input([("batch", input)]);
        workflow.edge(admit.succeeded(), process);
        workflow.entry([admit]);
        let _ = process;
        workflow.build().expect("batching workflow is valid")
    }
}

pub mod end_to_end {
    use async_trait::async_trait;
    use flektor_contracts::domain::context::NodeContext;
    use flektor_contracts::domain::error::CoreError;
    use flektor_sdk::runtime::{
        EntityHandlerPort, EntityHandlerResult, EntityInvocationRequest, FlektorRuntime,
    };
    use flektor_sdk::{CommandStatus, EntityKey, EntityRef, EntityTargetBuilder, ExecutionRef};
    use serde_json::{Value, json};
    use std::sync::Arc;

    pub struct InventoryHandler;

    #[async_trait]
    impl EntityHandlerPort for InventoryHandler {
        async fn invoke(
            &self,
            _ctx: &NodeContext,
            request: EntityInvocationRequest,
        ) -> Result<EntityHandlerResult, CoreError> {
            let quantity = request
                .input
                .get("quantity")
                .and_then(Value::as_i64)
                .unwrap_or(1);
            let available = request
                .state
                .get("available")
                .and_then(Value::as_i64)
                .unwrap_or(10);
            match request.handler.as_str() {
                "reserve" if quantity > available => Err(CoreError::InvalidCommand {
                    reason: "inventory is exhausted".into(),
                }),
                "reserve" => {
                    let mut state = request.state;
                    state.insert("available".into(), json!(available - quantity));
                    Ok(EntityHandlerResult {
                        state,
                        output: Some(json!({"reserved": quantity})),
                    })
                }
                "release" => {
                    let mut state = request.state;
                    state.insert("available".into(), json!(available + quantity));
                    Ok(EntityHandlerResult {
                        state,
                        output: Some(json!({"released": quantity})),
                    })
                }
                "available" => Ok(EntityHandlerResult {
                    state: request.state,
                    output: Some(json!({"available": available})),
                }),
                handler => Err(CoreError::InvalidCommand {
                    reason: format!("unknown inventory handler: {handler}"),
                }),
            }
        }
    }

    pub async fn inventory_idempotency() -> Result<(i64, i64), CoreError> {
        let mut runtime = FlektorRuntime::in_memory()?;
        runtime.set_entity_handler(Arc::new(InventoryHandler))?;
        let target = EntityTargetBuilder::command(
            "org",
            "commerce",
            "production",
            "inventory",
            "sku-1",
            "reserve",
        )
        .build()?;
        let execution = ExecutionRef::new("inventory-example", "run-0")?;
        let context = NodeContext::new();
        let first = runtime
            .invoke_entity(
                &context,
                &target,
                json!({"quantity": 2}),
                execution.clone(),
                "reserve-1".into(),
            )
            .await?;
        let duplicate = runtime
            .invoke_entity(
                &context,
                &target,
                json!({"quantity": 2}),
                execution,
                "reserve-1".into(),
            )
            .await?;
        Ok((first.revision, duplicate.revision))
    }

    pub async fn inventory_failure_status() -> Result<CommandStatus, CoreError> {
        let mut runtime = FlektorRuntime::in_memory()?;
        runtime.set_entity_handler(Arc::new(InventoryHandler))?;
        let target = EntityTargetBuilder::command(
            "org",
            "commerce",
            "production",
            "inventory",
            "sku-1",
            "reserve",
        )
        .build()?;
        let entity = EntityRef::new(
            "org",
            "commerce",
            "default",
            "production",
            "inventory",
            EntityKey::new("sku-1")?,
        )?;
        let context = NodeContext::new();
        let execution = ExecutionRef::new("inventory-failure", "run-0")?;
        let _ = runtime
            .invoke_entity(
                &context,
                &target,
                json!({"quantity": 100}),
                execution,
                "reserve-fail".into(),
            )
            .await;
        for _ in 0..2 {
            let _ = runtime
                .drain_entity_commands(&context, &entity, "failure-worker", 1)
                .await;
        }
        runtime
            .entity_command_status(&context, &entity, "reserve-fail")
            .await?
            .map(|receipt| receipt.status)
            .ok_or_else(|| CoreError::CommandNotFound {
                identifier: "reserve-fail".into(),
            })
    }
}
