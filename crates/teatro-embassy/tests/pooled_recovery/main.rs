//! The conformance scenarios on recovery, with its reminders and its panics,
//! on embassy, polled by a pool of futures.

extern crate alloc;

#[path = "../harness/clock.rs"]
mod clock;
#[path = "../harness/pooled.rs"]
mod harness;
#[path = "../harness/pool.rs"]
mod pool;

mod conformance {
    use core::time::Duration;

    use teatro_conformance::crashes;
    use teatro_fixtures::part;
    use teatro_fixtures::rerun;
    use teatro_fixtures::tell;

    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(Harness, recovery);

    teatro_conformance::reminder_tests!(Harness);

    /// How long the process may take that a panic is to end, on a busy machine.
    const WITHIN: Duration = Duration::from_secs(60);

    /// A panic in a write turn ends the process: that turn is neither saved nor
    /// answered, and the one before it stays both.
    #[test]
    fn a_panicking_write_turn_ends_the_process() {
        if part().is_some() {
            return <Harness as teatro_conformance::Harness>::run(|binding| {
                crashes::a_panicking_write_turn::<Harness>(binding, tell)
            });
        }
        let path = concat!(module_path!(), "::a_panicking_write_turn_ends_the_process");
        let ended = rerun(path, "panic", WITHIN);
        assert!(
            ended.aborted() && ended.stderr.contains(crashes::BLOWN),
            "{ended:?}"
        );
        assert_eq!(ended.told(), crashes::TOLD);
    }
}
