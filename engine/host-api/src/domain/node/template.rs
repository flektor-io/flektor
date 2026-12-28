use crate::domain::node::{NodePolicies, Operation, Precondition};
use crate::domain::utils::JsonMap;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeTemplate {
    #[serde(default)]
    pub description: String,
    pub template: TemplateBody,
    pub input_schema: JsonMap,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonMap>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemplateBody {
    #[serde(rename = "operation")]
    pub operation: Operation,
    #[serde(default)]
    pub input: JsonMap,
    #[serde(default)]
    pub policies: NodePolicies,
    #[serde(default)]
    pub preconditions: Vec<Precondition>,
}
