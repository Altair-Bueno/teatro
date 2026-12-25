//! A stage passes the turns that do what they are expected to, and fails,
//! saying why, the ones that do not.

use core::future::Future;
use core::future::pending;
use core::future::ready;

use teatro::Activation;
use teatro::Anywhere;
use teatro::Blocking;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Messenger;
use teatro::Persist;
use teatro::Persistence;
use teatro::Query;
use teatro::Refusal;
use teatro::Virtual;
use teatro_test::Kind;
use teatro_test::Stage;

#[teatro::interface(
    name = "test.stage.bell",
    version = 1,
    key = u8,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
)]
trait BellApi {
    /// Ring the bell `to`, and count the ring.
    fn ring(to: u8) -> u32;
    /// Count a ring without ringing, and without saving it.
    fn count();
    /// Forget every ring, and the stored bell.
    fn silence();
    /// Count as many rings more as a slow count comes to.
    fn recount(rings: u32) -> u32;
    /// Wait for ever.
    fn hang();
    /// Rings counted.
    #[query]
    fn rings() -> u32;
}

#[derive(Debug, Default, PartialEq, Eq, Dispatch)]
struct Bell {
    rings: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Broken;

impl Grain for Bell {
    type Interface = BellApi;
    type Error = Broken;
}

impl Virtual for Bell {}

impl<C> Handle<Ring, C> for Bell
where
    C: Activation<Interface = BellApi> + Messenger<BellApi, Count> + Send,
{
    async fn handle(&mut self, Ring { to }: Ring, cx: &mut C) -> Result<u32, Broken> {
        cx.send(&GrainId::new(to), Count)
            .await
            .map_err(|_| Broken)?;
        self.rings += 1;
        Ok(self.rings)
    }
}

impl<C: Persist + Send> Handle<Count, C> for Bell {
    fn handle(
        &mut self,
        Count: Count,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), Broken>> + Send {
        self.rings += 1;
        cx.persist(Persistence::Skip);
        ready(Ok(()))
    }
}

impl<C: Persist + Send> Handle<Silence, C> for Bell {
    fn handle(
        &mut self,
        Silence: Silence,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), Broken>> + Send {
        self.rings = 0;
        cx.persist(Persistence::Clear);
        ready(Ok(()))
    }
}

impl<C: Blocking + Send> Handle<Recount, C> for Bell {
    async fn handle(&mut self, Recount { rings }: Recount, cx: &mut C) -> Result<u32, Broken> {
        let counted = cx.blocking(move || (0..rings).map(|_| 1).sum::<u32>());
        self.rings += counted.await.map_err(|_| Broken)?;
        Ok(self.rings)
    }
}

impl<C: Send> Handle<Hang, C> for Bell {
    fn handle(&mut self, Hang: Hang, _: &mut C) -> impl Future<Output = Result<(), Broken>> + Send {
        pending()
    }
}

impl<C: Send> Query<Rings, C> for Bell {
    fn query(&self, Rings: Rings, _: &mut C) -> impl Future<Output = Result<u32, Broken>> + Send {
        ready(Ok(self.rings))
    }
}

fn bell(key: u8) -> GrainId<BellApi> {
    GrainId::new(key)
}

#[test]
fn blocking_work_runs_in_place() {
    let mut stage = Stage::<Bell>::new(1);
    let _ran = stage.on(Recount { rings: 3 }).replies(3).run();
    assert_eq!(stage.grain().rings, 3);
}

#[test]
fn a_turn_that_does_what_it_is_expected_to_passes() {
    let mut stage = Stage::<Bell>::new(1);

    let ran = stage
        .on(Ring { to: 2 })
        .sends(&bell(2), Count)
        .replies(1)
        .persists(Persistence::Save)
        .run();

    assert_eq!(ran.reply(), 1);
    assert_eq!(stage.grain(), &Bell { rings: 1 });
    stage.on(Rings).replies(1).only_reads().run();
}

#[test]
fn a_grain_starts_from_the_value_given() {
    Stage::with(Bell { rings: 41 }, 1)
        .on(Rings)
        .replies(41)
        .run();
}

#[test]
fn an_undelivered_message_reaches_the_grain_as_such() {
    let error = Stage::<Bell>::new(1)
        .on(Ring { to: 2 })
        .sends_undelivered(&bell(2), Count, CallError::Refused(Refusal::Other))
        .fails(Broken)
        .persists(Persistence::Save)
        .run()
        .error();

    assert_eq!(error, Broken);
}

#[test]
fn a_predicate_can_stand_for_the_message() {
    Stage::<Bell>::new(1)
        .on(Ring { to: 2 })
        .sends_where(&bell(2), |Count: &Count| true)
        .run();
}

#[test]
fn a_catch_all_accepts_what_no_expectation_names() {
    Stage::<Bell>::new(1)
        .on(Ring { to: 2 })
        .accepts(|effect| {
            effect.kind() == Kind::Send && effect.message() == "test.stage.bell.count"
        })
        .replies(1)
        .run();
}

#[test]
fn a_turn_chooses_how_it_is_persisted() {
    Stage::<Bell>::new(1)
        .on(Count)
        .persists(Persistence::Skip)
        .run();
}

#[test]
fn a_turn_can_clear_its_stored_grain() {
    let mut stage = Stage::with(Bell { rings: 3 }, 1);

    stage.on(Silence).persists(Persistence::Clear).run();

    assert_eq!(stage.grain(), &Bell { rings: 0 });
}

#[test]
#[should_panic(expected = "the turn persisted as Some(Clear), expected Some(Save)")]
fn a_turn_expected_to_save_that_clears_fails_the_test() {
    Stage::<Bell>::new(1)
        .on(Silence)
        .persists(Persistence::Save)
        .run();
}

#[test]
#[should_panic(expected = "unexpected send of `test.stage.bell.count` to `test.stage.bell` 2")]
fn a_request_nobody_expected_fails_the_turn() {
    Stage::<Bell>::new(1).on(Ring { to: 2 }).run();
}

#[test]
#[should_panic(expected = "which never came")]
fn an_expected_request_that_never_came_fails_the_turn() {
    Stage::<Bell>::new(1).on(Rings).sends(&bell(2), Count).run();
}

#[test]
#[should_panic(expected = "the target was test.stage.bell(3), expected test.stage.bell(2)")]
fn a_request_to_another_grain_fails_the_turn() {
    Stage::<Bell>::new(1)
        .on(Ring { to: 3 })
        .sends(&bell(2), Count)
        .run();
}

#[test]
#[should_panic(expected = "the message did not satisfy the test")]
fn a_message_the_predicate_refuses_fails_the_turn() {
    Stage::<Bell>::new(1)
        .on(Ring { to: 2 })
        .sends_where(&bell(2), |Count: &Count| false)
        .run();
}

#[test]
#[should_panic(expected = "the turn ended with Ok(1), expected Ok(2)")]
fn another_reply_fails_the_turn() {
    Stage::<Bell>::new(1)
        .on(Ring { to: 2 })
        .accepts(|_| true)
        .replies(2)
        .run();
}

#[test]
#[should_panic(expected = "the turn ended with Ok(1), expected Err(Broken)")]
fn a_turn_expected_to_fail_that_succeeds_fails_the_test() {
    Stage::<Bell>::new(1)
        .on(Ring { to: 2 })
        .accepts(|_| true)
        .fails(Broken)
        .run();
}

#[test]
#[should_panic(expected = "the turn persisted as Some(Skip), expected Some(Save)")]
fn another_persistence_fails_the_turn() {
    Stage::<Bell>::new(1)
        .on(Count)
        .persists(Persistence::Save)
        .run();
}

#[test]
#[should_panic(expected = "expected a read turn")]
fn a_write_turn_expected_to_read_fails_the_test() {
    Stage::<Bell>::new(1).on(Count).only_reads().run();
}

#[test]
#[should_panic(expected = "the turn waited on something the stage never answers")]
fn a_turn_that_waits_fails_the_test() {
    Stage::<Bell>::new(1).on(Hang).run();
}

#[test]
#[should_panic(expected = "unexpected send")]
fn a_catch_all_that_refuses_leaves_the_request_unexpected() {
    Stage::<Bell>::new(1)
        .on(Ring { to: 2 })
        .accepts(|effect| effect.kind() == Kind::Call)
        .run();
}
