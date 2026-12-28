const MAX_MATCHES: usize = 5;
const MAX_DISTANCE: usize = 4;

/// A name that does not exist where it was used.
pub struct MisspelledName<'a>(pub &'a str);

impl MisspelledName<'_> {
    /// Returns the existing names that resemble this one, closest first.
    ///
    /// The comparison ignores ASCII case. Short names accept fewer differences than long names.
    pub fn closest<'c>(&self, candidates: impl IntoIterator<Item = &'c str>) -> Vec<&'c str> {
        let name = self.0.to_ascii_lowercase();
        let allowed = name.len().div_ceil(3).clamp(1, MAX_DISTANCE);
        let mut matches = candidates
            .into_iter()
            .map(|candidate| {
                let distance = Self::distance(&name, &candidate.to_ascii_lowercase());
                (distance, candidate)
            })
            .filter(|(distance, _)| *distance <= allowed)
            .collect::<Vec<_>>();
        matches.sort_unstable();
        matches.truncate(MAX_MATCHES);
        matches
            .into_iter()
            .map(|(_, candidate)| candidate)
            .collect()
    }

    /// Returns a hint such as ` (did you mean "core.mapping"?)`, or an empty string.
    pub fn hint<'c>(&self, candidates: impl IntoIterator<Item = &'c str>) -> String {
        match self.closest(candidates).first() {
            Some(candidate) => [" (did you mean \"", candidate, "\"?)"].concat(),
            None => String::new(),
        }
    }

    fn distance(left: &str, right: &str) -> usize {
        let mut row = (0..=right.chars().count()).collect::<Vec<_>>();
        for (left_index, left_char) in left.chars().enumerate() {
            let mut diagonal = row[0];
            row[0] = left_index + 1;
            for (right_index, right_char) in right.chars().enumerate() {
                let above = row[right_index + 1];
                row[right_index + 1] = (row[right_index] + 1)
                    .min(above + 1)
                    .min(diagonal + usize::from(left_char != right_char));
                diagonal = above;
            }
        }
        row.last().copied().unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::MisspelledName;

    const NAMES: [&str; 4] = [
        "core.mapping",
        "core.match",
        "core.end",
        "app.payments:charge",
    ];

    #[test]
    fn the_hint_names_the_closest_candidate() {
        // Arrange
        let cases = [
            ("core.maping", " (did you mean \"core.mapping\"?)"),
            ("CORE.ENDS", " (did you mean \"core.end\"?)"),
            (
                "app.payments:chrge",
                " (did you mean \"app.payments:charge\"?)",
            ),
            ("vendor.unrelated", ""),
        ];

        for (name, expected) in cases {
            // Act
            let hint = MisspelledName(name).hint(NAMES);

            // Assert
            assert_eq!(hint, expected, "{name}");
        }
    }
}
