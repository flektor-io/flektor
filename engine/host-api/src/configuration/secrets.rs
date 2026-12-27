use crate::domain::context::RuntimeProfileBinding;
use crate::domain::error::CoreError;
use crate::domain::runtime::{SecretScope, SecretString};
use crate::domain::workflow::LimitSet;
use std::collections::HashMap;
#[derive(Debug)]
pub struct ResolvedSecret {
    pub target_name: String,
    pub value: SecretString,
}

impl ResolvedSecret {
    pub fn check_targets<'a, I>(
        binding: &RuntimeProfileBinding,
        requested: I,
    ) -> Result<(), CoreError>
    where
        I: IntoIterator<Item = &'a str>,
    {
        for target in requested {
            if binding.secret_for_target(target).is_none() {
                return Err(CoreError::SecretReferenceNotFound {
                    secret: target.to_string(),
                });
            }
        }
        Ok(())
    }

    pub fn bounded_scope(
        binding: &RuntimeProfileBinding,
        resolved: Vec<ResolvedSecret>,
        limits: &LimitSet,
    ) -> Result<SecretScope, CoreError> {
        if resolved.len() > limits.secret_count {
            return Err(CoreError::SecretResolutionLimitExceeded {
                limit: "secret_count".into(),
                measured: resolved.len(),
                max: limits.secret_count,
            });
        }

        let mut total = 0usize;
        let mut values = HashMap::with_capacity(resolved.len());
        let mut redaction_ids = Vec::with_capacity(resolved.len());

        for secret in resolved {
            let Some(reference) = binding.secret_for_target(&secret.target_name) else {
                return Err(CoreError::SecretReferenceNotFound {
                    secret: secret.target_name,
                });
            };
            let bytes = secret.value.expose().len();
            if bytes > limits.secret_value_bytes {
                return Err(CoreError::SecretResolutionLimitExceeded {
                    limit: "secret_value_bytes".into(),
                    measured: bytes,
                    max: limits.secret_value_bytes,
                });
            }
            total = total.saturating_add(bytes);
            if total > limits.secret_total_bytes {
                return Err(CoreError::SecretResolutionLimitExceeded {
                    limit: "secret_total_bytes".into(),
                    measured: total,
                    max: limits.secret_total_bytes,
                });
            }
            redaction_ids.push((secret.target_name.clone(), reference.redaction_id.clone()));
            values.insert(secret.target_name, secret.value);
        }

        for reference in &binding.secret_refs {
            if reference.required && !values.contains_key(&reference.target_name) {
                return Err(CoreError::SecretReferenceNotFound {
                    secret: reference.target_name.clone(),
                });
            }
        }

        let mut scope = SecretScope::new(values);
        for (target_name, redaction_id) in redaction_ids {
            scope = scope.with_redaction_id(target_name, redaction_id);
        }
        Ok(scope)
    }
}

#[cfg(test)]
mod tests {
    use crate::configuration::secrets::{
        CoreError, LimitSet, ResolvedSecret, RuntimeProfileBinding, SecretString,
    };
    use crate::domain::context::{ProfileSelector, RuntimeProfileRef, VersionedSecretRef};

    fn binding(required: bool) -> RuntimeProfileBinding {
        let mut secret_ref =
            VersionedSecretRef::new("secret", "token", 1).expect("test secret reference");
        secret_ref.required = required;
        secret_ref.redaction_id = "redact-token".into();
        RuntimeProfileBinding {
            requested: ProfileSelector::new("profile"),
            effective: RuntimeProfileRef::default(),
            config_fingerprint: "config".into(),
            secret_refs: vec![secret_ref],
            resolved_at: chrono::Utc::now(),
            ..RuntimeProfileBinding::default()
        }
    }

    #[test]
    fn target_check_accepts_declared_names_and_rejects_unknown_names() {
        // Arrange
        let binding = binding(true);

        // Act
        let accepted = ResolvedSecret::check_targets(&binding, ["token"]);
        let rejected = ResolvedSecret::check_targets(&binding, ["missing"]);

        // Assert
        assert!(accepted.is_ok());
        assert!(matches!(
            rejected,
            Err(CoreError::SecretReferenceNotFound { .. })
        ));
    }

    #[test]
    fn bounded_scope_enforces_required_values_and_redaction_handles() {
        // Arrange
        let binding = binding(true);
        let limits = LimitSet::default();
        let resolved = vec![ResolvedSecret {
            target_name: "token".into(),
            value: SecretString::new("secret-value"),
        }];

        // Act
        let scope = ResolvedSecret::bounded_scope(&binding, resolved, &limits);

        // Assert
        let scope = scope.expect("bounded scope");
        assert_eq!(scope.get("token").expect("token").expose(), "secret-value");
        assert_eq!(scope.redaction_id("token"), Some("redact-token"));
    }

    #[test]
    fn bounded_scope_rejects_missing_required_and_size_limits() {
        // Arrange
        let required_binding = binding(true);
        let optional_binding = binding(false);
        let count_limited = LimitSet {
            secret_count: 0,
            ..Default::default()
        };
        let value_limited = LimitSet {
            secret_value_bytes: 1,
            ..Default::default()
        };

        // Act
        let missing =
            ResolvedSecret::bounded_scope(&required_binding, Vec::new(), &LimitSet::default());
        let too_many = ResolvedSecret::bounded_scope(
            &optional_binding,
            vec![ResolvedSecret {
                target_name: "token".into(),
                value: SecretString::new("x"),
            }],
            &count_limited,
        );
        let too_large = ResolvedSecret::bounded_scope(
            &optional_binding,
            vec![ResolvedSecret {
                target_name: "token".into(),
                value: SecretString::new("long"),
            }],
            &value_limited,
        );

        // Assert
        assert!(matches!(
            missing,
            Err(CoreError::SecretReferenceNotFound { .. })
        ));
        assert!(matches!(
            too_many,
            Err(CoreError::SecretResolutionLimitExceeded { .. })
        ));
        assert!(matches!(
            too_large,
            Err(CoreError::SecretResolutionLimitExceeded { .. })
        ));
    }
}
