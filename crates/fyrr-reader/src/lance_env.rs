//! What the binary sets in the environment for the reader's Lance, which reads
//! each variable once per process.

/// Up to this percentage of a full-text partition's documents Lance looks at
/// every admitted one ("flat") and not at the postings of the query's terms.
/// Its default of 10 is far above the point where the two cost the same for a
/// mask whose rows lie scattered. At most 5 % keeps the default's plan: there
/// the postings cost more when the terms are common outside the mask.
const FLAT_SEARCH: (&str, &str) = ("LANCE_FLAT_SEARCH_PERCENT_THRESHOLD", "5");

/// The setting for the process, unless the operator made it.
pub fn setting(is_set: impl Fn(&str) -> bool) -> Option<(&'static str, &'static str)> {
    Some(FLAT_SEARCH).filter(|(name, _)| !is_set(name))
}

#[cfg(test)]
mod tests {
    use super::setting;

    #[test]
    fn the_flat_threshold_is_five_unless_the_operator_set_it() {
        const NAME: &str = "LANCE_FLAT_SEARCH_PERCENT_THRESHOLD";
        assert_eq!(setting(|_| false), Some((NAME, "5")));
        assert_eq!(setting(|name| name == NAME), None);
    }
}
