use flektor_sdk::Workflow;
use flektor_sdk::testing::{Handler, TestSession};
use serde_json::json;

#[tokio::test]
async fn engine_test_retries_mocked_payment_and_records_attempts() {
    let session = TestSession::builder()
        .handler(
            "acme.payment:charge",
            Handler::sequence([
                Handler::fail("HTTP_503"),
                Handler::output(json!({"charged": true})),
            ]),
        )
        .build()
        .await
        .expect("test session");
    let workflow = Workflow::from_yaml(include_str!("../testing-workflow.yaml"))
        .expect("retry workflow parses");
    let registration = session.register(workflow).await.expect("registration");
    let execution = session
        .start(
            &registration,
            json!({"orderId": 42}).as_object().unwrap().clone(),
        )
        .await
        .expect("execution");

    session.run_until_idle().await.expect("first attempt");
    session
        .clock()
        .advance_to_next_timer()
        .await
        .expect("retry advances without sleeping");
    let result = execution.result().await.expect("terminal result");

    assert_eq!(result.status.as_str(), "succeeded");
    assert_eq!(
        result.node("charge").expect("charge trace").attempts.len(),
        2
    );
    assert_eq!(
        result.node("charge").expect("charge trace").attempts[0]
            .error_code
            .as_ref()
            .map(|code| code.as_str()),
        Some("NODE_FAILED")
    );
    session.close();
}

#[tokio::test]
async fn engine_test_skips_a_delay_with_the_manual_clock() {
    let session = TestSession::builder().build().await.expect("test session");
    let workflow = Workflow::from_yaml(include_str!("../testing-delay-workflow.yaml"))
        .expect("delay workflow parses");
    let registration = session.register(workflow).await.expect("registration");
    let execution = session
        .start(&registration, json!({}).as_object().unwrap().clone())
        .await
        .expect("execution");

    session.run_until_idle().await.expect("delay suspends");
    assert_eq!(session.clock().pending_timers(), 1);
    session
        .clock()
        .advance_to_next_timer()
        .await
        .expect("manual clock advances five seconds");
    let result = execution.result().await.expect("terminal result");

    assert_eq!(result.status.as_str(), "succeeded");
    session.close();
}

#[tokio::test]
async fn engine_test_compensates_and_records_the_trace() {
    let session = TestSession::builder().build().await.expect("test session");
    let workflow = Workflow::from_yaml(include_str!("../testing-compensation-workflow.yaml"))
        .expect("compensation workflow parses");
    let registration = session.register(workflow).await.expect("registration");
    let execution = session
        .start(&registration, json!({}).as_object().unwrap().clone())
        .await
        .expect("execution");

    session.run_until_idle().await.expect("compensation drive");
    let result = execution.result().await.expect("terminal result");

    assert_eq!(result.status.as_str(), "compensated");
    assert_eq!(
        result
            .node("reserve")
            .expect("reservation trace")
            .compensated_by
            .as_deref(),
        Some("release")
    );
    assert_eq!(
        result.node("release").expect("release trace").status,
        "succeeded"
    );
    session.close();
}
