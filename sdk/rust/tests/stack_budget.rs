#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::thread;

use flektor_sdk::{Flektor, Scope, Workflow};
use serde_json::json;
use tokio::runtime::Builder as RuntimeBuilder;

/// Tokio gives 2 MiB to a worker thread. An application in a debug build must fit in it.
#[test]
fn an_embedded_workflow_runs_in_the_default_stack_of_a_tokio_worker() {
    let output = thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let runtime = RuntimeBuilder::new_current_thread()
                .enable_all()
                .build()
                .expect("current-thread runtime");
            runtime.block_on(async {
                let workflow = Workflow::from_json(
                    r#"{"apiVersion":"1.0.0","workflow":{"id":"stack-budget","entry":["finish"]},"nodes":[{"id":"finish","operation":"core.end","input":{"answer":42}}]}"#,
                )
                .expect("workflow document");
                let app = Flektor::create(Scope::new("acme", "stack", "test"))
                    .await
                    .expect("create the application");
                let registration = app.register(workflow).await.expect("register");
                let result = app
                    .run(&registration, json!({"orderId": 42}))
                    .await
                    .expect("run");
                app.close().await.expect("close");
                result.output
            })
        })
        .expect("spawn the thread")
        .join()
        .expect("the workflow fits in the stack");

    assert_eq!(output, Some(json!({"answer": 42})));
}
