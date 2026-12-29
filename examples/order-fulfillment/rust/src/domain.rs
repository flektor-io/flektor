use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
pub struct Item {
    pub sku: String,
    pub quantity: u32,
    pub price: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Order {
    pub order_id: String,
    pub customer: String,
    pub items: Vec<Item>,
}

#[derive(Deserialize)]
pub struct StockRequest {
    pub items: Vec<Item>,
}

#[derive(Deserialize, Serialize)]
pub struct Reservation {
    pub reservation: String,
}

#[derive(Deserialize)]
pub struct RiskRequest {
    pub customer: String,
}

#[derive(Serialize)]
pub struct Risk {
    pub score: u32,
}

#[derive(Deserialize)]
pub struct Charge {
    pub total: u32,
}

#[derive(Deserialize, Serialize)]
pub struct Payment {
    pub receipt: String,
}

#[derive(Serialize)]
pub struct Shipment {
    pub tracking: String,
}

#[derive(Serialize)]
pub struct Done {}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderSummary {
    pub order_id: String,
    pub total: u32,
    pub receipt: String,
    pub tracking: String,
}

#[derive(Serialize)]
pub struct Review {
    pub approved: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewEvent {
    pub event_id: String,
    pub event_name: String,
    pub correlation_key: String,
    pub payload_json: Review,
}
