use std::fmt::{Debug, Display, Formatter, Result as FmtResult, Write};

const REDACTED: &str = "<redacted>";

pub(crate) struct Redacted<T> {
    _value: T,
    byte_len: Option<usize>,
}

impl<T> Redacted<T> {
    pub(crate) const fn new(value: T) -> Self {
        Self {
            _value: value,
            byte_len: None,
        }
    }
}

impl<T: AsRef<[u8]>> Redacted<T> {
    pub(crate) fn with_byte_length(value: T) -> Self {
        let byte_len = value.as_ref().len();
        Self {
            _value: value,
            byte_len: Some(byte_len),
        }
    }
}

impl<T> Display for Redacted<T> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self.byte_len {
            Some(length) => write!(formatter, "<redacted len={length}>"),
            None => formatter.write_str(REDACTED),
        }
    }
}

impl<T> Debug for Redacted<T> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        Display::fmt(self, formatter)
    }
}

pub(crate) struct Truncated<T, const N: usize> {
    _redacted: Redacted<T>,
}

impl<T, const N: usize> Truncated<T, N> {
    pub(crate) const fn new(value: T) -> Self {
        Self {
            _redacted: Redacted::new(value),
        }
    }
}

impl<T, const N: usize> Display for Truncated<T, N> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        for character in REDACTED.chars().take(N) {
            formatter.write_char(character)?;
        }
        Ok(())
    }
}

impl<T, const N: usize> Debug for Truncated<T, N> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        Display::fmt(self, formatter)
    }
}

pub(crate) struct IdentifierOnly<'a>(&'a str);

impl<'a> IdentifierOnly<'a> {
    pub(crate) const fn new(value: &'a str) -> Self {
        Self(value)
    }

    fn is_valid(&self) -> bool {
        !self.0.is_empty()
            && self.0.len() <= 128
            && self.0.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b':')
            })
    }
}

impl Display for IdentifierOnly<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        if self.is_valid() {
            formatter.write_str(self.0)
        } else {
            formatter.write_str("<invalid identifier>")
        }
    }
}

impl Debug for IdentifierOnly<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        Display::fmt(self, formatter)
    }
}

#[cfg(test)]
mod tests {
    use super::{IdentifierOnly, Redacted, Truncated};

    #[test]
    fn redacted_hides_source_from_display_and_debug() {
        // Arrange
        let value = Redacted::new("SECRET_SENTINEL");

        // Act
        let display = value.to_string();
        let debug = format!("{value:?}");

        // Assert
        assert_eq!(display, "<redacted>");
        assert_eq!(debug, "<redacted>");
        assert!(!display.contains("SECRET_SENTINEL"));
        assert!(!debug.contains("SECRET_SENTINEL"));
    }

    #[test]
    fn redacted_byte_length_is_available_without_contents() {
        // Arrange
        let value = Redacted::with_byte_length(b"SECRET_SENTINEL");

        // Act
        let display = value.to_string();

        // Assert
        assert_eq!(display, "<redacted len=15>");
        assert!(!display.contains("SECRET_SENTINEL"));
    }

    #[test]
    fn truncated_limits_only_redacted_output() {
        // Arrange
        let value = Truncated::<_, 5>::new("SECRET_SENTINEL");

        // Act
        let display = value.to_string();

        // Assert
        assert_eq!(display, "<reda");
        assert!(!display.contains("SECRET_SENTINEL"));
    }

    #[test]
    fn identifier_only_accepts_bounded_ascii_identifiers() {
        // Arrange
        let valid = IdentifierOnly::new("FLEKTOR.SQL.QUERY");
        let invalid = IdentifierOnly::new("user/path SECRET_SENTINEL");

        // Act
        let valid_display = valid.to_string();
        let invalid_display = invalid.to_string();

        // Assert
        assert_eq!(valid_display, "FLEKTOR.SQL.QUERY");
        assert_eq!(invalid_display, "<invalid identifier>");
        assert!(!invalid_display.contains("SECRET_SENTINEL"));
    }
}
