use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoordinationMessage {
    pub message_id: String,
    pub scope: String,
    pub name: String,
    pub correlation_key: String,
    pub payload: Value,
    pub expires_at: DateTime<Utc>,
}

impl CoordinationMessage {
    pub fn validate(&self, now: DateTime<Utc>) -> Result<(), &'static str> {
        if self.message_id.is_empty() || self.scope.is_empty() || self.name.is_empty() {
            return Err("coordination message identity is required");
        }
        if self.correlation_key.is_empty() {
            return Err("coordination correlation key is required");
        }
        if self.expires_at <= now {
            return Err("coordination message is expired");
        }
        if !self.payload.is_object() {
            return Err("coordination payload must be an object");
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum ExternalResolution {
    Resolve { value: Value },
    Reject { error: String },
}

#[cfg(test)]
mod tests {
    use crate::ports::coordination::{CoordinationMessage, Utc};

    #[test]
    fn a_message_with_a_scope_and_a_future_expiry_is_accepted() {
        // Arrange
        let now = Utc::now();
        let message = CoordinationMessage {
            message_id: "m-1".into(),
            scope: "org/project/prod".into(),
            name: "payment.received".into(),
            correlation_key: "order-1".into(),
            payload: serde_json::json!({"amount": 10}),
            expires_at: now + chrono::Duration::seconds(30),
        };

        // Act
        let result = message.validate(now);

        // Assert
        assert!(result.is_ok());
    }
}
