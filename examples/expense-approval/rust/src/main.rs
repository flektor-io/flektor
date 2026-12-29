//! An expense waits for a manager. Meanwhile, the application asks for its status, marks it
//! as "in review" and finally approves it.
//!
//! Messages that change an execution need PostgreSQL: set `FLEKTOR_DATABASE_URL`.

mod database;

use std::error::Error;
use std::time::{Duration, Instant};

use flektor_sdk::client::ExecutionHandle;
use flektor_sdk::{Flektor, MessageOptions, QueryOptions, Scope, Workflow};
use serde::{Deserialize, Serialize};

use crate::database::postgres_options;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Expense {
    expense_id: String,
    employee: String,
    amount: u32,
}

#[derive(Serialize)]
struct Review {
    status: String,
    reviewer: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Approval {
    approved_by: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApprovedExpense {
    expense_id: String,
    amount: u32,
    approved_by: String,
}

#[derive(Serialize)]
struct NoArguments {}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let workflow = Workflow::from_yaml(include_str!("../../workflow.yaml"))?;
    let app = Flektor::builder(Scope::new("acme", "expenses", "development"))
        .options(postgres_options().await?)
        .build()
        .await?;
    let registration = app.register(workflow).await?;

    let expense = Expense {
        expense_id: "expense-7".into(),
        employee: "ada".into(),
        amount: 320,
    };
    let execution = app
        .start(&registration, serde_json::to_value(expense)?)
        .await?;

    print_first_status(&execution).await?;

    let review = Review {
        status: "in review".into(),
        reviewer: "grace".into(),
    };
    execution
        .update("startReview", &review, MessageOptions::default())
        .await?;
    print_status(&execution).await?;

    let approval = Approval {
        approved_by: review.reviewer,
    };
    execution
        .signal("approve", &approval, MessageOptions::default())
        .await?;

    if let Some(output) = execution.result().await?.output {
        let approved: ApprovedExpense = serde_json::from_value(output)?;
        println!(
            "{}: {} approved by {}",
            approved.expense_id, approved.amount, approved.approved_by
        );
    }

    app.close().await?;

    Ok(())
}

/// The expense is processed in the background, so ask until it has a status to report.
async fn print_first_status(expense: &ExecutionHandle) -> Result<(), Box<dyn Error>> {
    let deadline = Instant::now() + Duration::from_secs(10);

    while let Err(error) = print_status(expense).await {
        if Instant::now() > deadline {
            return Err(error);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    Ok(())
}

async fn print_status(expense: &ExecutionHandle) -> Result<(), Box<dyn Error>> {
    let status = expense
        .query::<_, String>("status", &NoArguments {}, QueryOptions::default())
        .await?;
    println!("status: {}", status.payload);

    Ok(())
}
