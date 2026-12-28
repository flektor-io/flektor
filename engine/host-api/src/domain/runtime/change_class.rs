/// Application policy for when a Host change can safely take effect.
///
/// `Immediate` is limited to bounded capacity or observability changes that do not alter validated
/// workflow meaning. `NewStarts` applies semantic changes only to executions admitted afterward.
/// `AfterDrain` releases resources or finishes in-flight work before applying the change. `Rolling`
/// replaces listeners, adapters, stores, endpoints, or credentials without changing worker
/// identity. `Restart` applies to worker identity and scopes. Restrictive changes may take effect
/// before permissive changes, and process singletons must be classified as process-scoped rather
/// than as Host-local changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeClass {
    Immediate,
    NewStarts,
    AfterDrain,
    Rolling,
    Restart,
}

impl ChangeClass {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Immediate => "immediate",
            Self::NewStarts => "new_starts",
            Self::AfterDrain => "after_drain",
            Self::Rolling => "rolling",
            Self::Restart => "restart",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ChangeClass;

    #[test]
    fn every_change_class_has_a_stable_name() {
        // Arrange
        let classes = [
            ChangeClass::Immediate,
            ChangeClass::NewStarts,
            ChangeClass::AfterDrain,
            ChangeClass::Rolling,
            ChangeClass::Restart,
        ];

        // Act
        let names = classes.map(ChangeClass::as_str);

        // Assert
        assert_eq!(
            names,
            [
                "immediate",
                "new_starts",
                "after_drain",
                "rolling",
                "restart"
            ]
        );
    }
}
