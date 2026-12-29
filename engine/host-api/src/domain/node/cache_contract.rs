use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheMode {
    Generation,
}

impl CacheMode {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim() {
            value if value.eq_ignore_ascii_case("generation") => Some(Self::Generation),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheEffect {
    Soft,
    Hard,
    Both,
}

impl CacheEffect {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim() {
            value if value.eq_ignore_ascii_case("soft") => Some(Self::Soft),
            value if value.eq_ignore_ascii_case("hard") => Some(Self::Hard),
            value if value.eq_ignore_ascii_case("both") => Some(Self::Both),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeCacheContract {
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub store: String,
    #[serde(default)]
    pub identity: Option<serde_json::Value>,
    #[serde(default)]
    pub prefix: Option<serde_json::Value>,
    #[serde(default)]
    pub hash_from: Option<serde_json::Value>,
    #[serde(default)]
    pub input_fields: Vec<String>,
    #[serde(default)]
    pub generation_key: String,
    #[serde(default)]
    pub modes: Vec<String>,
    #[serde(default)]
    pub default_effect: String,
    #[serde(default)]
    pub index_members: bool,
}

impl NodeCacheContract {
    pub fn has_mode(&self, mode: &str) -> bool {
        let mode = mode.trim();
        self.modes
            .iter()
            .any(|candidate| candidate.trim().eq_ignore_ascii_case(mode))
    }

    pub fn has_cache_mode(&self, mode: CacheMode) -> bool {
        match mode {
            CacheMode::Generation => self.has_mode("generation"),
        }
    }

    pub fn parsed_default_effect(&self) -> Option<CacheEffect> {
        CacheEffect::parse(&self.default_effect)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{CacheEffect, CacheMode, NodeCacheContract};

    #[test]
    fn an_unknown_cache_mode_is_not_parsed() {
        // Arrange
        let value = "eventual";

        // Act
        let parsed = CacheMode::parse(value);

        // Assert
        assert!(parsed.is_none());
    }

    #[test]
    fn cache_contract_parses_modes_and_effects_without_case_sensitivity() {
        // Arrange
        let contract = NodeCacheContract {
            modes: vec![" Generation ".into(), "soft".into()],
            default_effect: "BoTh".into(),
            ..NodeCacheContract::default()
        };

        // Act
        let generation = contract.has_cache_mode(CacheMode::Generation);
        let soft = contract.has_mode("SOFT");
        let effect = contract.parsed_default_effect();

        // Assert
        assert!(generation);
        assert!(soft);
        assert_eq!(effect, Some(CacheEffect::Both));
        assert_eq!(
            CacheMode::parse(" generation "),
            Some(CacheMode::Generation)
        );
        assert_eq!(CacheEffect::parse("unknown"), None);
    }
}
