//! A new user receives a link. The account is activated if the click arrives in time, and
//! expires if it does not.
//!
//! Try: `--ignore-email`.

mod domain;
mod operations;

use std::error::Error;
use std::time::Duration;

use flektor_sdk::plugins::api::{EffectClass, OperatorRegistration};
use flektor_sdk::{Flektor, Scope, Workflow};

use crate::domain::{Signup, VerifiedEvent};
use crate::operations::{activate_account, expire_account, send_verification};

fn signup_operations() -> Vec<OperatorRegistration> {
    [
        OperatorRegistration::from_fn("APP.EMAIL:SEND_VERIFICATION", send_verification),
        OperatorRegistration::from_fn("APP.ACCOUNT:ACTIVATE", activate_account),
        OperatorRegistration::from_fn("APP.ACCOUNT:EXPIRE", expire_account),
    ]
    .into_iter()
    .map(|operation| operation.with_effect(EffectClass::IdempotentByKey))
    .collect()
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let workflow = Workflow::from_yaml(include_str!("../../workflow.yaml"))?;
    let app = Flektor::builder(Scope::new("local", "signup", "development"))
        .operators(signup_operations())
        .build()
        .await?;
    let registration = app.register(workflow).await?;

    let signup = Signup {
        user_id: "user-9".into(),
        email: "ada@example.com".into(),
    };
    let execution = app
        .start(&registration, serde_json::to_value(signup)?)
        .await?;

    // The time that the user takes to open the email and click the link.
    tokio::time::sleep(Duration::from_secs(1)).await;

    if !std::env::args().any(|argument| argument == "--ignore-email") {
        let click = VerifiedEvent {
            event_id: "verified-user-9".into(),
            event_name: "email.verified".into(),
            correlation_key: "user-9".into(),
        };
        app.events().publish(serde_json::to_value(click)?).await?;
    }

    let result = execution.result().await?;
    println!("signup {}", result.status.as_str());

    app.close().await?;

    Ok(())
}
