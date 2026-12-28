//! Sends the sales report every day at 08:00 UTC. It also triggers one report right away, so
//! you can see it work.
//!
//! Schedules need PostgreSQL: set `FLEKTOR_DATABASE_URL`.

mod database;
mod domain;
mod operations;

use std::error::Error;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flektor_sdk::client::{ScheduleDefinition, ScheduleSpec};
use flektor_sdk::plugins::api::{EffectClass, OperatorRegistration};
use flektor_sdk::{Flektor, Scope, Workflow};

use crate::database::postgres_options;
use crate::operations::{send_report, summarize_sales};

fn report_operations() -> Vec<OperatorRegistration> {
    [
        OperatorRegistration::from_fn("APP.SALES:SUMMARIZE", summarize_sales),
        OperatorRegistration::from_fn("APP.REPORT:SEND", send_report),
    ]
    .into_iter()
    .map(|operation| operation.with_effect(EffectClass::IdempotentByKey))
    .collect()
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let workflow = Workflow::from_yaml(include_str!("../../workflow.yaml"))?;
    let app = Flektor::builder(Scope::new("local", "reports", "development"))
        .options(postgres_options().await?)
        .operators(report_operations())
        .build()
        .await?;
    let registration = app.register(workflow).await?;

    let schedules = app.workflows().schedules();
    let every_morning = ScheduleDefinition::for_registration(
        "daily-sales-report",
        &registration,
        ScheduleSpec::cron("0 8 * * *"),
    );
    // The command id makes this safe to repeat every time the program starts.
    let schedule = schedules
        .create(&every_morning, "create-daily-sales-report")
        .await?;

    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let trigger_id = format!("run-now-{now}");
    schedules
        .trigger(
            &schedule.schedule_id,
            &trigger_id,
            &trigger_id,
            Some(schedule.revision),
        )
        .await?;

    // Time for the report that was just triggered to finish.
    tokio::time::sleep(Duration::from_secs(3)).await;

    app.close().await?;

    Ok(())
}
