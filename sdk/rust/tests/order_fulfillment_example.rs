#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_sdk::Workflow;
use flektor_sdk::testing::{Handler, TestExecution, TestExecutionResult, TestSession};
use serde_json::{Value, json};

struct Shop {
    session: TestSession,
    release: Handler,
    refund: Handler,
}

impl Shop {
    async fn open(risk: u32, payment: Handler, shipping: Handler) -> Self {
        let release = Handler::output(json!({}));
        let refund = Handler::output(json!({}));
        let session = TestSession::builder()
            .handler(
                "APP.INVENTORY:RESERVE",
                Handler::output(json!({"reservation": "res-7"})),
            )
            .handler("APP.INVENTORY:RELEASE", release.clone())
            .handler("APP.RISK:SCORE", Handler::output(json!({"score": risk})))
            .handler("APP.PAYMENT:CHARGE", payment)
            .handler("APP.PAYMENT:REFUND", refund.clone())
            .handler("APP.SHIPPING:CREATE", shipping)
            .build()
            .await
            .expect("test session");
        Self {
            session,
            release,
            refund,
        }
    }

    fn paid() -> Handler {
        Handler::output(json!({"receipt": "pay-31"}))
    }

    fn shipped() -> Handler {
        Handler::output(json!({"tracking": "trk-90"}))
    }

    /// Starts an order of two keyboards and one more product.
    async fn order(&self, other_price: u32) -> TestExecution {
        let workflow = Workflow::from_yaml(include_str!(
            "../../../examples/order-fulfillment/workflow.yaml"
        ))
        .expect("the example parses");
        let registration = self
            .session
            .register(workflow)
            .await
            .expect("the example registers");
        let input = json!({
            "orderId": "order-42",
            "customer": "ada",
            "items": [
                {"sku": "keyboard", "quantity": 2, "price": 120},
                {"sku": "other", "quantity": 1, "price": other_price}
            ]
        });
        let Value::Object(input) = input else {
            unreachable!("the input is an object")
        };
        let execution = self
            .session
            .start(&registration, input)
            .await
            .expect("start");
        self.session.run_until_idle().await.expect("first steps");
        execution
    }

    async fn review(&self, execution: &TestExecution, approved: bool) {
        let payload = json!({"approved": approved});
        self.session
            .publish_event(
                execution,
                "order.reviewed",
                "order-42",
                payload.as_object().expect("payload").clone(),
            )
            .await
            .expect("review");
    }

    async fn let_retries_pass(&self, count: usize) {
        for _ in 0..count {
            self.session
                .clock()
                .advance_to_next_timer()
                .await
                .expect("retry delay");
        }
    }

    fn statuses(result: &TestExecutionResult) -> [&str; 2] {
        ["review", "charge"].map(|node| result.node(node).expect("trace").status.as_str())
    }
}

#[tokio::test]
async fn an_expensive_order_charges_only_after_the_approval() {
    let payment = Shop::paid();
    let shop = Shop::open(12, payment.clone(), Shop::shipped()).await;

    let execution = shop.order(890).await;
    let charges_before_review = payment.deliveries().len();
    shop.review(&execution, true).await;
    let result = execution.result().await.expect("terminal result");

    assert_eq!(charges_before_review, 0);
    assert_eq!(
        result.output,
        Some(json!({
            "orderId": "order-42", "total": 1130, "receipt": "pay-31", "tracking": "trk-90"
        }))
    );
    shop.session.close();
}

#[tokio::test]
async fn a_cheap_order_with_a_high_risk_waits_for_a_person_too() {
    let payment = Shop::paid();
    let shop = Shop::open(85, payment.clone(), Shop::shipped()).await;

    let execution = shop.order(10).await;
    let charges_before_review = payment.deliveries().len();
    shop.review(&execution, true).await;
    let result = execution.result().await.expect("terminal result");

    assert_eq!(charges_before_review, 0);
    assert_eq!(result.status.as_str(), "succeeded");
    shop.session.close();
}

#[tokio::test]
async fn a_cheap_and_safe_order_skips_the_review_and_survives_a_failing_payment() {
    let payment = Handler::sequence([
        Handler::fail("HTTP_503"),
        Handler::fail("HTTP_503"),
        Shop::paid(),
    ]);
    let shop = Shop::open(12, payment, Shop::shipped()).await;

    let execution = shop.order(10).await;
    shop.let_retries_pass(2).await;
    let result = execution.result().await.expect("terminal result");

    assert_eq!(Shop::statuses(&result), ["skipped", "succeeded"]);
    assert_eq!(result.node("charge").expect("charge").attempts.len(), 3);
    shop.session.close();
}

#[tokio::test]
async fn a_rejected_order_releases_the_stock_and_never_charges() {
    let payment = Shop::paid();
    let shop = Shop::open(12, payment.clone(), Shop::shipped()).await;

    let execution = shop.order(890).await;
    shop.review(&execution, false).await;
    let result = execution.result().await.expect("terminal result");

    assert_eq!(result.status.as_str(), "compensated");
    assert_eq!(payment.deliveries().len(), 0);
    assert_eq!(shop.release.deliveries().len(), 1);
    assert_eq!(shop.refund.deliveries().len(), 0);
    shop.session.close();
}

#[tokio::test]
async fn an_order_that_cannot_ship_refunds_the_customer_and_releases_the_stock() {
    let shop = Shop::open(12, Shop::paid(), Handler::fail("UNSERVED")).await;

    let execution = shop.order(10).await;
    let result = execution.result().await.expect("terminal result");

    assert_eq!(result.status.as_str(), "compensated");
    assert_eq!(
        shop.refund.deliveries()[0].input.get("receipt"),
        Some(&json!("pay-31"))
    );
    assert_eq!(
        shop.release.deliveries()[0].input.get("reservation"),
        Some(&json!("res-7"))
    );
    shop.session.close();
}

#[tokio::test]
async fn a_payment_that_never_succeeds_releases_the_stock_without_a_refund() {
    let payment = Handler::sequence((0..4).map(|_| Handler::fail("HTTP_503")));
    let shop = Shop::open(12, payment, Shop::shipped()).await;

    let execution = shop.order(10).await;
    shop.let_retries_pass(3).await;
    let result = execution.result().await.expect("terminal result");

    assert_eq!(result.status.as_str(), "compensated");
    assert_eq!(shop.release.deliveries().len(), 1);
    assert_eq!(shop.refund.deliveries().len(), 0);
    shop.session.close();
}
