//! The crate's tests of what no one module holds: each role's guide held to the codes its code
//! gives; and the configuration its property tests share.

mod guides;

use proptest::prelude::ProptestConfig;

/// The configuration of a property test of the crate's: `PROPTEST_CASES` cases where set, as a
/// nightly sets them, else `cases`; no file of failures beside the tests, which would keep what a
/// failing case drew; and nothing printed of a case as a runner runs it.
pub(crate) fn properties(cases: u32) -> ProptestConfig {
    ProptestConfig {
        cases: nurt_testkit::cases(cases),
        failure_persistence: None,
        verbose: 0,
        ..ProptestConfig::default()
    }
}
