use serde::{Deserialize, Serialize};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Signup {
    pub user_id: String,
    pub email: String,
}

#[derive(Deserialize)]
pub struct VerificationRequest {
    pub email: String,
}

#[derive(Serialize)]
pub struct Email {
    pub sent_to: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    pub user_id: String,
}

#[derive(Serialize)]
pub struct AccountStatus {
    pub status: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedEvent {
    pub event_id: String,
    pub event_name: String,
    pub correlation_key: String,
}
