//! A shop order: reserve stock, wait for approval, charge and ship.
//!
//! Try: `--reject` or `--no-courier`.

mod domain;
mod operations;

use std::error::Error;
use std::time::Duration;

use flektor_sdk::client::StartOptions;
use flektor_sdk::plugins::api::{EffectClass, OperatorRegistration};
use flektor_sdk::{Flektor, Scope, Workflow};

use crate::domain::{Item, Order, OrderSummary, Review, ReviewEvent};
use crate::operations::{
    charge_customer, create_shipment, has_flag, log, refund_customer, release_stock, reserve_stock,
    score_risk,
};

fn shop() -> Vec<OperatorRegistration> {
    [
        OperatorRegistration::from_fn("APP.INVENTORY:RESERVE", reserve_stock),
        OperatorRegistration::from_fn("APP.INVENTORY:RELEASE", release_stock),
        OperatorRegistration::from_fn("APP.RISK:SCORE", score_risk),
        OperatorRegistration::from_fn("APP.PAYMENT:CHARGE", charge_customer),
        OperatorRegistration::from_fn("APP.PAYMENT:REFUND", refund_customer),
        OperatorRegistration::from_fn("APP.SHIPPING:CREATE", create_shipment),
    ]
    .into_iter()
    .map(|operation| operation.with_effect(EffectClass::IdempotentByKey))
    .collect()
}

fn order() -> Order {
    Order {
        order_id: "order-42".into(),
        customer: "ada".into(),
        items: vec![
            Item {
                sku: "monitor".into(),
                quantity: 1,
                price: 890,
            },
            Item {
                sku: "keyboard".into(),
                quantity: 2,
                price: 120,
            },
        ],
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let workflow = Workflow::from_yaml(include_str!("../../workflow.yaml"))?;

    let scope = Scope::new("local", "shop", "development");
    let app = Flektor::builder(scope).operators(shop()).build().await?;

    let registration = app.register(workflow).await?;
    let mut options = StartOptions::default();
    options.request_id = Some("order-42".into());
    options.idempotency_key = Some("order-42".into());
    let execution = app
        .start_with_options(&registration, serde_json::to_value(order())?, options)
        .await?;

    // The total is 1,130, so the order waits for a person. This pause stands for the minutes
    // or days that the person needs.
    tokio::time::sleep(Duration::from_secs(1)).await;

    let approved = !has_flag("--reject");
    let review = ReviewEvent {
        event_id: "review-order-42".into(),
        event_name: "order.reviewed".into(),
        correlation_key: "order-42".into(),
        payload_json: Review { approved },
    };
    app.events().publish(serde_json::to_value(review)?).await?;
    log("review", if approved { "approved" } else { "rejected" });

    let result = execution.result().await?;
    log(result.status.as_str(), "");

    if let Some(output) = result.output.filter(|_| approved) {
        let summary: OrderSummary = serde_json::from_value(output)?;
        log(
            "order",
            &format!(
                "{} paid {} ({}), tracking {}",
                summary.order_id, summary.total, summary.receipt, summary.tracking
            ),
        );
    }

    app.close().await?;

    Ok(())
}
