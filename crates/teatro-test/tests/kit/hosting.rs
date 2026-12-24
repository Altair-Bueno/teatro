//! A stage hosts pinned grains for the capabilities its grain calls, fires
//! the reminders its grain sets, and waits for turns that wait.

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::Interfaces;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::Virtual;
use teatro::system::LocalSetReminder;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminderApi;
use teatro::system::Stop;
use teatro_test::Stage;

#[teatro::interface(
    name = "test.hosting.lamp",
    version = 1,
    key = u8,
    placement = SiloOnly,
    derive(Debug, Clone, Copy, PartialEq, Eq),
)]
trait LampApi {
    /// Switch the lamp, and tell whether it was on.
    #[silo_only]
    fn switch(on: bool) -> bool;
}

/// A lamp the silo drives.
#[derive(Debug, Default, LocalDispatch)]
struct Lamp {
    on: bool,
}

impl Grain for Lamp {
    type Interface = LampApi;
    type Error = Infallible;
}

impl Pinned for Lamp {}

impl<C> LocalHandle<Switch, C> for Lamp {
    fn handle(
        &mut self,
        Switch { on }: Switch,
        _: &mut C,
    ) -> impl Future<Output = Result<bool, Infallible>> {
        ready(Ok(core::mem::replace(&mut self.on, on)))
    }
}

#[teatro::interface(
    name = "test.hosting.room",
    version = 1,
    key = u8,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
)]
trait RoomApi {
    /// Switch `lamp` on, and tell whether it was on.
    fn light(lamp: u8) -> bool;
    /// Dim the room in a second.
    fn arm();
    /// Do not dim the room after all.
    fn disarm();
    /// Answer once the executor has polled twice.
    fn wait() -> u8;
    /// Be woken every morning.
    fn remind();
    /// Be woken no more.
    fn unremind();
    /// How many times the room dimmed.
    #[query]
    fn dims() -> u32;
}

#[teatro::interface(private)]
trait RoomReminders {
    #[message(name = "test.hosting.room.dim")]
    fn dim();
    #[message(name = "test.hosting.room.wake")]
    fn wake();
}

const WAKE: ReminderName = ReminderName::new("wake");

const DIM: ReminderName = ReminderName::new("dim");

const MORNINGS: Schedule = Schedule::every(Duration::from_hours(24));

const IN_A_SECOND: Schedule = Schedule::once(Duration::from_secs(1));

#[derive(Debug, Default, LocalDispatch, Interfaces)]
#[interfaces(RoomReminders)]
struct Room {
    dims: u32,
}

impl Grain for Room {
    type Interface = RoomApi;
    type Error = CallError;
}

impl Virtual for Room {}

impl<C: LocalOnSilo<LampApi, Switch>> LocalHandle<Light, C> for Room {
    async fn handle(&mut self, Light { lamp }: Light, cx: &mut C) -> Result<bool, CallError> {
        cx.call_on_silo(&lamp, Switch { on: true }).await
    }
}

impl<C: LocalSetReminder<Self>> LocalHandle<Arm, C> for Room {
    async fn handle(&mut self, Arm: Arm, cx: &mut C) -> Result<(), CallError> {
        cx.remind(DIM, IN_A_SECOND, Dim).await
    }
}

/// The reminders that deliver a room's mail.
type RoomReminder = SetReminderApi<RoomApi, <Room as Interfaces>::Mailbox>;

impl<C: LocalSetReminder<Self>> LocalHandle<Disarm, C> for Room {
    async fn handle(&mut self, Disarm: Disarm, cx: &mut C) -> Result<(), CallError> {
        cx.forget(DIM).await
    }
}

impl<C: LocalSetReminder<Self>> LocalHandle<Remind, C> for Room {
    async fn handle(&mut self, Remind: Remind, cx: &mut C) -> Result<(), CallError> {
        cx.remind(WAKE, MORNINGS, Wake).await
    }
}

impl<C: LocalSetReminder<Self>> LocalHandle<Unremind, C> for Room {
    async fn handle(&mut self, Unremind: Unremind, cx: &mut C) -> Result<(), CallError> {
        cx.forget(WAKE).await
    }
}

impl<C> LocalHandle<Wake, C> for Room {
    fn handle(&mut self, Wake: Wake, _: &mut C) -> impl Future<Output = Result<(), CallError>> {
        self.dims = 0;
        ready(Ok(()))
    }
}

impl<C> LocalQuery<Dims, C> for Room {
    fn query(&self, Dims: Dims, _: &mut C) -> impl Future<Output = Result<u32, CallError>> {
        ready(Ok(self.dims))
    }
}

impl<C> LocalHandle<Dim, C> for Room {
    fn handle(&mut self, Dim: Dim, _: &mut C) -> impl Future<Output = Result<(), CallError>> {
        self.dims += 1;
        ready(Ok(()))
    }
}

/// Pending on its first poll, after waking its task.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

impl<C> LocalHandle<Wait, C> for Room {
    async fn handle(&mut self, Wait: Wait, _: &mut C) -> Result<u8, CallError> {
        YieldOnce(false).await;
        Ok(3)
    }
}

fn lit_room() -> Stage<Room> {
    let mut stage = Stage::new(1);
    stage.hosts(1, Lamp::default());
    stage
}

#[test]
fn a_hosted_grain_answers_the_calls_no_turn_expects() {
    let mut stage = lit_room();

    stage.on(Light { lamp: 1 }).replies(false).run();
    stage.on(Light { lamp: 1 }).replies(true).run();

    assert_eq!(stage.ask::<LampApi, _>(&1, Switch { on: false }), Ok(true));
}

#[test]
fn an_expected_call_is_answered_by_the_expectation_alone() {
    let mut stage = lit_room();

    stage
        .on(Light { lamp: 1 })
        .calls_on_silo::<LampApi, _>(&1, Switch { on: true }, Ok(true))
        .replies(true)
        .run();

    assert_eq!(
        stage.ask::<LampApi, _>(&1, Switch { on: false }),
        Ok(false),
        "the hosted lamp was never switched"
    );
}

#[test]
fn a_hosted_grain_can_be_replaced() {
    let mut stage = lit_room();
    stage.hosts(1, Lamp { on: true });

    stage.on(Light { lamp: 1 }).replies(true).run();
}

#[test]
#[should_panic(
    expected = "unexpected on-silo call of `test.hosting.lamp.switch` to `test.hosting.lamp` 2"
)]
fn a_call_to_a_capability_nobody_hosts_fails_the_turn() {
    lit_room().on(Light { lamp: 2 }).run();
}

#[test]
#[should_panic(expected = "the stage hosts no `test.hosting.lamp` 2")]
fn asking_a_capability_the_stage_does_not_host_fails() {
    let _ = lit_room().ask::<LampApi, _>(&2, Switch { on: true });
}

#[test]
fn a_turn_run_as_a_future_waits_for_the_grain() {
    let mut stage = Stage::<Room>::new(1);

    let ran = pollster::block_on(stage.on(Wait).replies(3).run_async());

    assert_eq!(ran.reply(), 3);
}

#[test]
#[should_panic(expected = "the turn waited on something the stage never answers")]
fn a_turn_run_at_once_must_not_wait() {
    Stage::<Room>::new(1).on(Wait).run();
}

#[test]
fn a_reminder_fires_the_request_it_was_set_with() {
    let mut stage = Stage::with(Room { dims: 4 }, 1);
    stage
        .on(Remind)
        .sets_reminder(WAKE, MORNINGS)
        .replies(())
        .run();

    stage.fire(WAKE).persists(teatro::Persistence::Save).run();

    stage.on(Dims).replies(0).run();
}

#[test]
#[should_panic(expected = "was set")]
fn a_reminder_fires_once_for_each_time_it_was_set() {
    let mut stage = Stage::<Room>::new(1);
    stage.on(Arm).sets_reminder(DIM, IN_A_SECOND).run();
    stage.fire(DIM).run();

    stage.fire(DIM).run();
}

#[test]
#[should_panic(expected = "was set")]
fn a_forgotten_reminder_never_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage.on(Arm).sets_reminder(DIM, IN_A_SECOND).run();
    stage.on(Disarm).forgets(DIM).replies(()).run();

    stage.fire(DIM).run();
}

#[test]
#[should_panic(expected = "was set")]
fn a_reminder_forgotten_under_a_catch_all_never_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage.on(Arm).sets_reminder(DIM, IN_A_SECOND).run();
    stage.on(Disarm).accepts(|_| true).replies(()).run();

    stage.fire(DIM).run();
}

#[test]
fn a_reminder_whose_forgetting_failed_still_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage.on(Arm).sets_reminder(DIM, IN_A_SECOND).run();
    stage
        .on(Disarm)
        .calls_on_silo::<RoomReminder, _>(&(GrainId::new(1), DIM), Stop, Err(CallError::NoReply))
        .fails(CallError::NoReply)
        .run();

    stage.fire(DIM).run();

    assert_eq!(stage.grain().dims, 1);
}

#[test]
fn a_forgotten_reminder_set_again_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage.on(Arm).sets_reminder(DIM, IN_A_SECOND).run();
    stage.on(Disarm).forgets(DIM).run();
    stage.on(Arm).sets_reminder(DIM, IN_A_SECOND).run();

    stage.fire(DIM).run();

    assert_eq!(stage.grain().dims, 1);
}

#[test]
#[should_panic(expected = "the schedule was")]
fn a_reminder_set_on_another_schedule_fails_the_turn() {
    Stage::<Room>::new(1)
        .on(Remind)
        .sets_reminder(WAKE, IN_A_SECOND)
        .run();
}

#[test]
fn a_catch_all_answers_a_reminder_of_a_stage_that_checks_no_codec() {
    Stage::<Room>::new(1).on(Remind).accepts(|_| true).run();
}

#[test]
#[should_panic(expected = "the reminder was")]
fn a_reminder_set_under_another_name_fails_the_turn() {
    Stage::<Room>::new(1)
        .on(Remind)
        .sets_reminder(DIM, MORNINGS)
        .run();
}

#[test]
#[should_panic(expected = "unexpected on-silo call of `_teatro.set_reminder.start`")]
fn a_reminder_no_turn_expects_fails_the_turn() {
    Stage::<Room>::new(1).on(Remind).run();
}

#[test]
#[should_panic(expected = "unexpected on-silo call of `_teatro.set_reminder.stop`")]
fn a_forgetting_no_turn_expects_fails_the_turn() {
    Stage::<Room>::new(1).on(Unremind).run();
}

#[test]
#[should_panic(expected = "was set")]
fn a_reminder_a_catch_all_accepted_never_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage.on(Arm).accepts(|_| true).run();

    stage.fire(DIM).run();
}

#[test]
fn a_write_request_is_handed_back_from_a_read_turn() {
    Stage::<Room>::new(1).on(Arm).hands_back();
}

#[test]
#[should_panic(expected = "the grain took the request in a read turn, expected it handed back")]
fn a_query_is_never_handed_back() {
    Stage::<Room>::new(1).on(Dims).hands_back();
}
