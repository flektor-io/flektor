use serde_json::Value;
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::ExprError;
use flektor_contracts::domain::utils::JsonMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// One key or array index in a parsed JSON path.
pub enum Segment<'a> {
    /// Object property name borrowed from the source path.
    Key(&'a str),
    /// Zero-based array index parsed from the source path.
    Index(usize),
}

#[derive(Debug, Clone, Copy)]
/// Iterator over object keys and array indexes in a JSON path.
pub struct PathSegments<'a> {
    rest: &'a str,
    finished: bool,
}

impl<'a> PathSegments<'a> {
    /// Creates an iterator over the supplied dotted and bracket path syntax.
    pub fn new(path: &'a str) -> Self {
        Self {
            rest: path,
            finished: false,
        }
    }
}

impl<'a> Iterator for PathSegments<'a> {
    type Item = Result<Segment<'a>, ExprError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        if self.rest.is_empty() {
            self.finished = true;
            return None;
        }
        if self.rest.starts_with('.') {
            self.rest = &self.rest[1..];
            if self.rest.is_empty() || self.rest.starts_with(['.', '[']) {
                self.finished = true;
                return Some(Err(ExprError::msg("empty path segment")));
            }
        }

        if self.rest.starts_with('[') {
            let Some(close) = self.rest[1..].find(']') else {
                self.finished = true;
                return Some(Err(ExprError::msg("invalid path segment")));
            };
            let close = close + 1;
            let raw = &self.rest[1..close];
            self.rest = &self.rest[close + 1..];
            if raw.is_empty() {
                self.finished = true;
                return Some(Err(ExprError::msg("empty path segment")));
            }
            if let Some(key) = PathSegments::quoted_key(raw) {
                if key.is_empty() {
                    self.finished = true;
                    return Some(Err(ExprError::msg("empty path segment")));
                }
                return Some(Ok(Segment::Key(key)));
            }
            return Some(raw.parse::<usize>().map(Segment::Index).map_err(|_| {
                ExprError::msg(format!("invalid array index \"{raw}\"", raw = "<redacted>"))
            }));
        }

        let end = self.rest.find(['.', '[']).unwrap_or(self.rest.len());
        let key = &self.rest[..end];
        self.rest = &self.rest[end..];
        Some(Ok(Segment::Key(key)))
    }
}

#[derive(Debug)]
/// Failure to resolve a JSON path without exposing object keys in diagnostics.
pub enum PathError<'a> {
    /// The requested object key does not exist at the current path position.
    KeyNotFound(&'a str),
    /// The requested array index does not exist at the current path position.
    IndexNotFound(usize),
    /// A path segment has invalid syntax or cannot be interpreted.
    InvalidSegment(String),
}

impl Display for PathError<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::KeyNotFound(_key) => formatter.write_str("path key \"<redacted>\" not found"),
            Self::IndexNotFound(index) => write!(formatter, "path index {index} not found"),
            Self::InvalidSegment(message) => formatter.write_str(message),
        }
    }
}

impl Error for PathError<'_> {}

impl From<PathError<'_>> for ExprError {
    fn from(error: PathError<'_>) -> Self {
        match error {
            PathError::KeyNotFound(key) => ExprError::MissingPathKey {
                key: key.to_owned(),
            },
            PathError::IndexNotFound(index) => ExprError::MissingPathIndex { index },
            PathError::InvalidSegment(message) => ExprError::msg(message),
        }
    }
}

impl<'a> PathSegments<'a> {
    fn quoted_key(raw: &str) -> Option<&str> {
        let bytes = raw.as_bytes();
        if bytes.len() < 2 {
            return None;
        }
        let first = *bytes.first()?;
        let last = *bytes.last()?;
        if (first == b'\'' || first == b'"') && first == last {
            Some(&raw[1..raw.len() - 1])
        } else {
            None
        }
    }

    /// Validates every segment without looking up values in a JSON document.
    pub fn validate_segments(path: &str) -> Result<(), ExprError> {
        for segment in PathSegments::new(path) {
            segment?;
        }
        Ok(())
    }

    #[inline]
    /// Resolves a path against a JSON value, returning a borrowed result.
    pub fn lookup_path<'v, 'p>(root: &'v Value, path: &'p str) -> Result<&'v Value, PathError<'p>> {
        let mut path = path.trim();

        if let Some(rest) = path.strip_prefix('$') {
            path = rest.strip_prefix('.').unwrap_or(rest).trim();
        }

        if path.is_empty() {
            return Ok(root);
        }

        let mut current = root;

        for segment in PathSegments::new(path) {
            let seg = segment.map_err(|error| PathError::InvalidSegment(error.to_string()))?;

            current = match seg {
                Segment::Key(key) => match current {
                    Value::Object(map) => map.get(key).ok_or(PathError::KeyNotFound(key))?,
                    _ => return Err(PathError::KeyNotFound(key)),
                },
                Segment::Index(idx) => match current {
                    Value::Array(arr) => arr.get(idx).ok_or(PathError::IndexNotFound(idx))?,
                    _ => return Err(PathError::IndexNotFound(idx)),
                },
            };
        }

        Ok(current)
    }

    /// Resolves a non-empty path within a workflow namespace map.
    pub fn lookup_map_path<'v, 'p>(
        map: &'v JsonMap,
        path: &'p str,
    ) -> Result<&'v Value, PathError<'p>> {
        let mut path = path.trim();
        if let Some(rest) = path.strip_prefix('$') {
            path = rest.strip_prefix('.').unwrap_or(rest).trim();
        }
        if path.is_empty() {
            return Err(PathError::InvalidSegment(
                "namespace root is not a borrowed path".into(),
            ));
        }

        let mut segments = PathSegments::new(path);
        let first = segments
            .next()
            .ok_or(PathError::InvalidSegment("empty path".into()))?
            .map_err(|error| PathError::InvalidSegment(error.to_string()))?;
        let Segment::Key(key) = first else {
            return Err(PathError::IndexNotFound(0));
        };
        let mut current = map.get(key).ok_or(PathError::KeyNotFound(key))?;
        for segment in segments {
            let seg = segment.map_err(|error| PathError::InvalidSegment(error.to_string()))?;
            current = match seg {
                Segment::Key(key) => match current {
                    Value::Object(object) => object.get(key).ok_or(PathError::KeyNotFound(key))?,
                    _ => return Err(PathError::KeyNotFound(key)),
                },
                Segment::Index(idx) => match current {
                    Value::Array(arr) => arr.get(idx).ok_or(PathError::IndexNotFound(idx))?,
                    _ => return Err(PathError::IndexNotFound(idx)),
                },
            };
        }
        Ok(current)
    }
}

#[cfg(test)]
mod tests {
    use super::{JsonMap, PathError, PathSegments, Segment};
    use serde_json::json;

    #[test]
    fn a_namespace_path_with_a_broken_segment_is_rejected() {
        // Arrange
        let map = JsonMap::from_iter([("list".to_string(), json!([1]))]);

        // Act
        let leading = PathSegments::lookup_map_path(&map, "[");
        let trailing = PathSegments::lookup_map_path(&map, "list..0");

        // Assert
        assert!(matches!(leading, Err(PathError::InvalidSegment(_))));
        assert!(matches!(trailing, Err(PathError::InvalidSegment(_))));
    }

    #[test]
    fn a_finished_path_iterator_yields_nothing_more() {
        // Arrange
        let mut segments = PathSegments::new("a..b");

        // Act
        let collected = segments.by_ref().collect::<Vec<_>>();
        let after_finish = segments.next();

        // Assert
        assert!(collected.last().expect("segments").is_err());
        assert!(after_finish.is_none());
    }

    #[test]
    fn an_empty_segment_is_rejected_in_every_spelling() {
        // Arrange
        let quoted = "a[\"\"]";
        let doubled = "a..b";

        // Act
        let quoted_result = PathSegments::validate_segments(quoted);
        let doubled_result = PathSegments::validate_segments(doubled);

        // Assert
        assert!(quoted_result.is_err());
        assert!(doubled_result.is_err());
    }

    #[test]
    fn indexing_a_value_that_is_not_an_array_is_rejected() {
        // Arrange
        let root = json!({"a": 5});

        // Act
        let result = PathSegments::lookup_path(&root, "a[0]");

        // Assert
        assert!(matches!(result, Err(PathError::IndexNotFound(0))));
    }

    #[test]
    fn a_namespace_path_walks_prefixes_objects_and_arrays() {
        // Arrange
        let map = JsonMap::from_iter([
            ("list".to_string(), json!([1, 2])),
            ("scalar".to_string(), json!(5)),
        ]);

        // Act
        let dollar_prefixed = PathSegments::lookup_map_path(&map, "$.list[1]");
        let indexed_root = PathSegments::lookup_map_path(&map, "[0]");
        let through_scalar = PathSegments::lookup_map_path(&map, "scalar.nested");

        // Assert
        assert_eq!(dollar_prefixed.expect("value"), &json!(2));
        assert!(matches!(indexed_root, Err(PathError::IndexNotFound(0))));
        assert!(matches!(
            through_scalar,
            Err(PathError::KeyNotFound("nested"))
        ));
    }

    #[test]
    fn a_path_iterator_yields_key_and_index_segments() {
        // Arrange
        let path = "body.items[2].id";

        // Act
        let segments: Vec<Segment<'_>> = PathSegments::new(path)
            .map(|segment| segment.expect("segment"))
            .collect();

        // Assert
        assert_eq!(
            segments,
            vec![
                Segment::Key("body"),
                Segment::Key("items"),
                Segment::Index(2),
                Segment::Key("id")
            ]
        );
    }

    #[test]
    fn a_quoted_bracket_segment_is_read_as_a_key() {
        // Arrange
        let path = "['clave con puntos'].id";

        // Act
        let segments: Vec<Segment<'_>> = PathSegments::new(path)
            .map(|segment| segment.expect("segment"))
            .collect();

        // Assert
        assert_eq!(
            segments,
            vec![Segment::Key("clave con puntos"), Segment::Key("id")]
        );
    }

    #[test]
    fn an_empty_segment_stops_the_iterator_with_an_error() {
        // Arrange
        let cases = ["a..b", "a.", "[]", "a[]"];

        // Act
        let results: Vec<bool> = cases
            .iter()
            .map(|path| PathSegments::new(path).any(|segment| segment.is_err()))
            .collect();

        // Assert
        assert!(results.iter().all(|failed| *failed));
    }

    #[test]
    fn an_unterminated_bracket_is_reported() {
        // Arrange
        let path = "a[1";

        // Act
        let failed = PathSegments::new(path).any(|segment| segment.is_err());

        // Assert
        assert!(failed);
    }

    #[test]
    fn an_empty_path_yields_no_segments() {
        // Arrange
        let path = "";

        // Act

        // Assert
        assert!(PathSegments::new(path).next().is_none());
    }

    #[test]
    fn validating_a_path_reports_a_malformed_segment() {
        // Arrange
        let valid = "a.b[0]";
        let invalid = "a..b";

        // Act
        let valid_result = PathSegments::validate_segments(valid);
        let invalid_result = PathSegments::validate_segments(invalid);

        // Assert
        assert!(valid_result.is_ok());
        assert!(invalid_result.is_err());
    }

    #[test]
    fn looking_up_a_path_walks_objects_and_arrays() {
        // Arrange
        let root = json!({"body": {"items": [{"id": 7}]}});

        // Act
        let found = PathSegments::lookup_path(&root, "body.items[0].id").expect("found");
        let whole = PathSegments::lookup_path(&root, "").expect("root");

        // Assert
        assert_eq!(found, &json!(7));
        assert_eq!(whole, &root);
    }

    #[test]
    fn a_dollar_prefix_is_accepted_at_the_head_of_a_path() {
        // Arrange
        let root = json!({"a": 1});

        // Act
        let with_dot = PathSegments::lookup_path(&root, "$.a").expect("found");
        let without_dot = PathSegments::lookup_path(&root, "$a").expect("found");

        // Assert
        assert_eq!(with_dot, &json!(1));
        assert_eq!(without_dot, &json!(1));
    }

    #[test]
    fn a_missing_key_or_index_is_reported_with_its_name() {
        // Arrange
        let root = json!({"a": [1]});

        // Act
        let missing_key = PathSegments::lookup_path(&root, "b");
        let missing_index = PathSegments::lookup_path(&root, "a[5]");
        let through_scalar = PathSegments::lookup_path(&root, "a[0].b");

        // Assert
        assert!(matches!(missing_key, Err(PathError::KeyNotFound(key)) if key == "b"));
        assert!(matches!(missing_index, Err(PathError::IndexNotFound(5))));
        assert!(through_scalar.is_err());
    }

    #[test]
    fn looking_up_inside_a_map_starts_at_its_first_key() {
        // Arrange
        let map = JsonMap::from_iter([("a".to_string(), json!({"b": 1}))]);

        // Act
        let found = PathSegments::lookup_map_path(&map, "a.b").expect("found");
        let missing = PathSegments::lookup_map_path(&map, "z");
        let empty = PathSegments::lookup_map_path(&map, "");

        // Assert
        assert_eq!(found, &json!(1));
        assert!(missing.is_err());
        assert!(empty.is_err());
    }

    #[test]
    fn every_path_error_renders_a_message() {
        // Arrange
        let errors = [
            PathError::KeyNotFound("a"),
            PathError::IndexNotFound(2),
            PathError::InvalidSegment("bad".into()),
        ];

        // Act
        let rendered: Vec<String> = errors.iter().map(ToString::to_string).collect();

        // Assert
        assert!(rendered[0].contains("a"));
        assert!(rendered[1].contains("2"));
        assert_eq!(rendered[2], "bad");
    }

    #[test]
    fn lookup_borrows_deep_values() {
        // Arrange
        let root = json!({"a": [{"b": [1, 2]}]});

        // Act
        let value = PathSegments::lookup_path(&root, "a[0].b[1]").unwrap();

        // Assert
        assert_eq!(value, &json!(2));
    }

    #[test]
    fn lookup_preserves_path_errors() {
        // Arrange
        let root = json!({"a": []});
        let paths = ["a[1]", "a..b", "a[", "a[x]"];

        // Act
        let rejected = paths.map(|path| PathSegments::lookup_path(&root, path).is_err());

        // Assert
        assert_eq!(rejected, [true; 4], "{paths:?}");
    }

    #[test]
    fn quoted_brackets_are_keys_not_indexes() {
        // Arrange
        let root = json!({"a": {"x": 1, "0": "cero"}, "list": [10, 20]});

        // Act

        assert_eq!(
            PathSegments::lookup_path(&root, "a['x']").unwrap(),
            &json!(1)
        );

        // Assert
        assert_eq!(
            PathSegments::lookup_path(&root, "a[\"x\"]").unwrap(),
            &json!(1)
        );
        assert_eq!(
            PathSegments::lookup_path(&root, "a['x']").unwrap(),
            PathSegments::lookup_path(&root, "a.x").unwrap()
        );
        assert_eq!(
            PathSegments::lookup_path(&root, "a['0']").unwrap(),
            &json!("cero")
        );
        assert_eq!(
            PathSegments::lookup_path(&root, "list[1]").unwrap(),
            &json!(20)
        );
        assert!(PathSegments::lookup_path(&root, "a['x\"]").is_err());
    }

    #[test]
    fn path_segments_parse_quoted_keys() {
        // Arrange
        let path = "a['b'][0]";

        // Act
        let segments: Vec<_> = PathSegments::new(path).collect();

        // Assert
        assert_eq!(segments[0].as_ref().unwrap(), &Segment::Key("a"));
        assert_eq!(segments[1].as_ref().unwrap(), &Segment::Key("b"));
        assert_eq!(segments[2].as_ref().unwrap(), &Segment::Index(0));
    }

    #[test]
    fn path_segments_are_borrowed() {
        // Arrange
        let path = "a.b[0].c";

        // Act
        let segments: Vec<_> = PathSegments::new(path).collect();

        // Assert
        assert_eq!(segments[0].as_ref().unwrap(), &Segment::Key("a"));
        assert_eq!(segments[1].as_ref().unwrap(), &Segment::Key("b"));
    }
}
