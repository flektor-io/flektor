use std::fmt::{Display, Formatter, Result as FmtResult};
use std::ops::Deref;
use std::sync::Arc;

use serde::{Deserialize, Deserializer, Serialize};

use crate::domain::error::CoreError;
use crate::domain::utils::Component;

macro_rules! identifier_type {
    ($name:ident, $label:literal) => {
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
        #[serde(transparent)]
        #[doc = concat!("Validated ", $label, " identifier.")]
        pub struct $name(Arc<str>);

        impl $name {
            /// Maximum number of bytes accepted for a new identifier.
            pub const MAX_LEN: usize = 256;

            /// Creates an identifier after validating its size and characters.
            pub fn new(value: impl AsRef<str>) -> Result<Self, CoreError> {
                let value = value.as_ref();
                Component::validate_bounded(value, $label, Self::MAX_LEN)?;
                Ok(Self(Arc::from(value)))
            }

            /// Returns the identifier text without allocating.
            pub fn as_str(&self) -> &str {
                self.0.as_ref()
            }

            fn from_persisted(value: String) -> Self {
                Self(Arc::from(value))
            }
        }

        impl TryFrom<String> for $name {
            type Error = CoreError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Component::validate_bounded(&value, $label, Self::MAX_LEN)?;
                Ok(Self(Arc::from(value)))
            }
        }

        impl TryFrom<&str> for $name {
            type Error = CoreError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl PartialEq<&str> for $name {
            fn eq(&self, other: &&str) -> bool {
                self.as_str() == *other
            }
        }

        impl Deref for $name {
            type Target = str;

            fn deref(&self) -> &Self::Target {
                self.as_str()
            }
        }

        impl Display for $name {
            fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
                formatter.write_str(self.as_str())
            }
        }

        impl From<&$name> for String {
            fn from(value: &$name) -> Self {
                value.as_str().to_owned()
            }
        }

        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.as_str().to_owned()
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let value = String::deserialize(deserializer)?;
                Ok(Self::from_persisted(value))
            }
        }
    };
}

identifier_type!(ExecutionId, "execution id");
identifier_type!(RunId, "run id");
identifier_type!(InvocationId, "invocation id");
identifier_type!(NodeId, "node id");
identifier_type!(DefinitionHash, "definition hash");
identifier_type!(TransitionId, "transition id");

impl ExecutionId {
    pub(super) fn unassigned() -> Self {
        Self(Arc::from("unassigned-execution"))
    }

    pub(super) fn legacy_empty() -> Self {
        Self(Arc::from(""))
    }
}

impl RunId {
    pub(super) fn unassigned() -> Self {
        Self(Arc::from("unassigned-run"))
    }

    pub(super) fn legacy_empty() -> Self {
        Self(Arc::from(""))
    }
}

impl DefinitionHash {
    /// Represents a durable record created before a definition hash was available.
    pub fn legacy_empty() -> Self {
        Self(Arc::from(""))
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use proptest::prelude::*;
    use serde::{Deserialize, Serialize};
    use serde_json;

    use crate::domain::context::{
        DefinitionHash, ExecutionId, InvocationId, NodeId, RunId, TransitionId,
    };

    fn assert_identifier_round_trip<T>(value: String)
    where
        T: for<'de> Deserialize<'de> + Serialize + AsRef<str> + TryFrom<String>,
        <T as TryFrom<String>>::Error: Debug,
    {
        let identifier = T::try_from(value.clone()).expect("valid identifier");
        let encoded = serde_json::to_string(&identifier).expect("serialize identifier");
        let decoded: T = serde_json::from_str(&encoded).expect("deserialize identifier");

        assert_eq!(identifier.as_ref(), value);
        assert_eq!(decoded.as_ref(), value);
        assert_eq!(
            encoded,
            serde_json::to_string(&value).expect("serialize string")
        );
    }

    proptest! {
        #[test]
        fn identifiers_round_trip_as_their_existing_json_string(value in "[a-zA-Z0-9_-]{1,256}") {
            assert_identifier_round_trip::<ExecutionId>(value.clone());
            assert_identifier_round_trip::<RunId>(value.clone());
            assert_identifier_round_trip::<InvocationId>(value.clone());
            assert_identifier_round_trip::<NodeId>(value.clone());
            assert_identifier_round_trip::<DefinitionHash>(value.clone());
            assert_identifier_round_trip::<TransitionId>(value);
        }
    }

    #[test]
    fn identifiers_reject_empty_oversized_and_control_character_input() {
        let invalid = [String::new(), "x".repeat(257), "bad\nvalue".into()];

        for value in invalid {
            assert!(ExecutionId::try_from(value.clone()).is_err());
            assert!(RunId::try_from(value.clone()).is_err());
            assert!(InvocationId::try_from(value.clone()).is_err());
            assert!(NodeId::try_from(value.clone()).is_err());
            assert!(DefinitionHash::try_from(value.clone()).is_err());
            assert!(TransitionId::try_from(value).is_err());
        }
    }

    #[test]
    fn persisted_identifiers_preserve_legacy_values_outside_new_input_rules() {
        let identifier: ExecutionId = serde_json::from_value(serde_json::Value::String(format!(
            "{}\u{1}-id",
            "x".repeat(257)
        )))
        .expect("legacy identifier");

        assert_eq!(identifier.as_str(), format!("{}\u{1}-id", "x".repeat(257)));
    }
}
