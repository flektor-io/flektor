use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
pub struct NoInput {}

#[derive(Deserialize, Serialize)]
pub struct SalesSummary {
    pub orders: u32,
    pub revenue: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Delivery {
    pub sent_to: String,
}
