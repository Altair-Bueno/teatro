//! What the compiler says of a mistake in `silo!`: each file of `silo/` holds
//! one, and what it says is beside it.
//!
//! With `TRYBUILD=overwrite` in the environment the test writes those files.

#[test]
fn mistakes_are_explained() {
    trybuild::TestCases::new().compile_fail("tests/silo/*.rs");
}
