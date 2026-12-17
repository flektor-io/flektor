use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompletionPolicy {
    #[default]
    FirstTerminal,
    AllActiveTerminals,
    AllCompleted,
    None,
}

impl CompletionPolicy {
    pub fn description(&self) -> &'static str {
        match self {
            CompletionPolicy::FirstTerminal => "Complete when any terminal node finishes",
            CompletionPolicy::AllActiveTerminals => {
                "Complete when all initially-active nodes finish"
            }
            CompletionPolicy::AllCompleted => "Complete when all nodes finish",
            CompletionPolicy::None => "Never complete automatically",
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::CompletionPolicy;

    #[test]
    fn completion_policies_have_distinct_descriptions() {
        // Arrange
        let policies = [
            CompletionPolicy::FirstTerminal,
            CompletionPolicy::AllActiveTerminals,
            CompletionPolicy::AllCompleted,
            CompletionPolicy::None,
        ];

        // Act
        let descriptions = policies.map(|policy| policy.description());

        // Assert
        assert_eq!(descriptions[0], "Complete when any terminal node finishes");
        assert_eq!(
            descriptions[1],
            "Complete when all initially-active nodes finish"
        );
        assert_eq!(descriptions[2], "Complete when all nodes finish");
        assert_eq!(descriptions[3], "Never complete automatically");
    }
}
