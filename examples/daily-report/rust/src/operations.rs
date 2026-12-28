//! The business of the report. Each function is one step of the workflow.

use flektor_sdk::plugins::api::{Invocation, OperatorError};

use crate::domain::{Delivery, NoInput, SalesSummary};

pub async fn summarize_sales(_: NoInput, _: Invocation) -> Result<SalesSummary, OperatorError> {
    println!("summarizing the sales of yesterday");

    Ok(SalesSummary {
        orders: 18,
        revenue: 4_250,
    })
}

pub async fn send_report(summary: SalesSummary, _: Invocation) -> Result<Delivery, OperatorError> {
    let SalesSummary { orders, revenue } = summary;
    println!("sent to sales@example.com: {orders} orders, {revenue} in revenue");

    Ok(Delivery {
        sent_to: "sales@example.com".into(),
    })
}
