pub const REDACTED_VALUE: &str = "••••";
pub const REDACTED: &str = REDACTED_VALUE;
pub const MAX_BODY_CHARS: usize = 512;
const SENSITIVE_KEYS: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "authorization",
    "bearer",
    "api_key",
    "apikey",
    "api-key",
    "access_key",
    "accesskey",
    "access-key",
    "secret_key",
    "secret-key",
    "private_key",
    "privatekey",
    "private-key",
    "client_secret",
    "client-secret",
    "credential",
    "session",
    "cookie",
    "signature",
];

pub fn redact_text(input: &str) -> String {
    let mut output = String::with_capacity(input.len().min(MAX_BODY_CHARS * 2));
    let lowered = input.to_ascii_lowercase();

    let mut index = 0usize;
    while index < input.len() {
        let Some(hit) = SENSITIVE_KEYS
            .iter()
            .filter_map(|key| lowered[index..].find(key).map(|at| (index + at, key.len())))
            .min_by_key(|(at, _)| *at)
        else {
            output.push_str(&input[index..]);
            break;
        };

        let (start, key_len) = hit;
        let after_key = start + key_len;
        output.push_str(&input[index..after_key]);

        let rest = &input[after_key..];
        let separator_len = rest
            .find(|c: char| !matches!(c, ' ' | '\t' | ':' | '=' | '"' | '\''))
            .unwrap_or(rest.len());
        if separator_len == 0 {
            index = after_key;
            continue;
        }
        let value = &rest[separator_len..];
        let value_len = value
            .find(['"', '\'', ',', '}', '&', '\n', ';'])
            .unwrap_or(value.len());

        if value_len == 0 {
            index = after_key;
            continue;
        }
        output.push_str(&rest[..separator_len]);
        output.push_str(REDACTED);
        index = after_key + separator_len + value_len;
    }

    truncate(&output)
}

pub fn redact_bytes(bytes: &[u8]) -> String {
    redact_text(&String::from_utf8_lossy(bytes))
}

fn truncate(input: &str) -> String {
    if input.chars().count() <= MAX_BODY_CHARS {
        return input.to_string();
    }
    let head: String = input.chars().take(MAX_BODY_CHARS).collect();
    let omitted = input.chars().count() - MAX_BODY_CHARS;
    format!("{head}… (+{omitted} caracteres omitidos)")
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::{MAX_BODY_CHARS, REDACTED};
    use crate::domain::utils::{redact_bytes, redact_text};

    #[test]
    fn redaction_is_case_insensitive() {
        for input in ["password=hunter2", "PASSWORD=hunter2", "Password: hunter2"] {
            let output = redact_text(input);
            assert!(
                !output.contains("hunter2"),
                "{input} was not redacted: {output}"
            );
            assert!(output.contains(REDACTED));
        }
    }

    #[test]
    fn it_covers_the_keys_the_old_version_missed() {
        for input in [
            "Authorization: Bearer abc123xyz",
            "{\"api_key\": \"abc123xyz\"}",
            "token=abc123xyz",
            "x-access-key=abc123xyz",
            "client_secret=abc123xyz",
        ] {
            let output = redact_text(input);
            assert!(
                !output.contains("abc123xyz"),
                "{input} leaked the value: {output}"
            );
        }
    }

    #[test]
    fn redaction_preserves_sensitive_words_inside_field_paths() {
        // Arrange
        let message = "unsupported host configuration field: hostConfig.sessions.maxResultSessions";

        // Act
        let redacted = redact_text(message);

        // Assert
        assert_eq!(redacted, message);
    }

    #[test]
    fn json_bodies_keep_their_shape() {
        let output = redact_text("{\"user\":\"ada\",\"password\":\"hunter2\",\"id\":7}");
        assert!(output.contains("ada"), "non-sensitive data is preserved");
        assert!(!output.contains("hunter2"));
        assert!(
            output.contains("\"id\":7"),
            "the rest of the body should remain unchanged too"
        );
    }

    #[test]
    fn long_bodies_are_truncated() {
        let output = redact_text(&"a".repeat(MAX_BODY_CHARS * 3));
        assert!(output.chars().count() < MAX_BODY_CHARS * 2);
        assert!(output.contains("omitidos"));
    }

    #[test]
    fn invalid_utf8_does_not_panic() {
        let output = redact_bytes(&[0xff, 0xfe, b'p', b'a', b's', b's', b'w', b'o', b'r', b'd']);
        assert!(!output.is_empty());
    }
}
