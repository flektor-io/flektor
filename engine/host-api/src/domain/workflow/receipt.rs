use serde::{Deserialize, Serialize};

use crate::domain::context::ExecutionRef;
use crate::domain::workflow::{ExecutionBinding, ExecutionProgramRef};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowReceipt {
    pub execution: ExecutionRef,
    pub fingerprint: String,
    pub program: ExecutionProgramRef,
    pub binding: ExecutionBinding,
    #[serde(default)]
    pub outcome: ReceiptOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_tag: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub enum ReceiptOutcome {
    #[default]
    Created,
    Deduplicated,
    Conflict,
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::ReceiptOutcome;

    #[test]
    fn receipt_outcomes_round_trip_through_the_canonical_contract() {
        for outcome in [
            ReceiptOutcome::Created,
            ReceiptOutcome::Deduplicated,
            ReceiptOutcome::Conflict,
        ] {
            let encoded = serde_json::to_string(&outcome).expect("receipt outcome");
            let decoded: ReceiptOutcome =
                serde_json::from_str(&encoded).expect("decoded receipt outcome");
            assert_eq!(decoded, outcome);
        }
    }
}
