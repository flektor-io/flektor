use serde_json::{Map, Value};

/// JSON object map with string keys and arbitrary JSON values.
pub type JsonMap = Map<String, Value>;

#[cfg(test)]
mod tests {
    use crate::domain::utils::JsonMap;

    #[test]
    fn json_map_starts_empty() {
        // Arrange
        let map = JsonMap::new();

        // Act
        let empty = map.is_empty();

        // Assert
        assert!(empty);
    }
}
