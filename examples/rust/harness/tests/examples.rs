#![forbid(unsafe_code)]
//! Each CLI example of the repository run as its README shows, one trial an example, named as
//! `just examples` names it.

use libtest_mimic::{Arguments, Failed, Trial};

fn main() {
    let arguments = Arguments::from_args();
    let examples = examples_harness::examples().unwrap_or_else(|failure| panic!("{failure}"));
    let trials = examples
        .into_iter()
        .map(|example| Trial::test(example.name(), move || example.run().map_err(Failed::from)))
        .collect();
    libtest_mimic::run(&arguments, trials).exit();
}
