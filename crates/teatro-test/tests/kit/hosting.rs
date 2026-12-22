//! A stage hosts pinned grains for the capabilities its grain calls, fires
//! the timers its grain sets, and waits for turns that wait.

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use teatro::Activation;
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
use teatro::system::LocalForget;
use teatro::system::LocalSetReminder;
use teatro::system::LocalSetTimer;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::Stop;
use teatro::system::TimerApi;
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
    #[local]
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
trait RoomTimers {
    #[message(name = "test.hosting.room.dim")]
    fn dim();
    #[message(name = "test.hosting.room.wake")]
    fn wake();
}

const WAKE: ReminderName = ReminderName::new("wake");

const MORNINGS: Schedule = Schedule::Every(Duration::from_hours(24));

#[derive(Debug, Default, LocalDispatch, Interfaces)]
#[interfaces(RoomTimers)]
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
        cx.call_local(&lamp, Switch { on: true }).await
    }
}

impl<C: LocalSetTimer<Self>> LocalHandle<Arm, C> for Room {
    async fn handle(&mut self, Arm: Arm, cx: &mut C) -> Result<(), CallError> {
        cx.after("dim", Duration::from_secs(1), Dim).await
    }
}

/// The timers that deliver a room's mail.
type RoomTimer = TimerApi<RoomApi, <Room as Interfaces>::Mailbox>;

impl<C> LocalHandle<Disarm, C> for Room
where
    C: Activation<Interface = RoomApi> + LocalOnSilo<RoomTimer, Stop>,
{
    async fn handle(&mut self, Disarm: Disarm, cx: &mut C) -> Result<(), CallError> {
        let timer = (cx.id().clone(), "dim");
        cx.call_local(&timer, Stop).await
    }
}

impl<C: LocalSetReminder<Self>> LocalHandle<Remind, C> for Room {
    async fn handle(&mut self, Remind: Remind, cx: &mut C) -> Result<(), CallError> {
        cx.remind(WAKE, MORNINGS, Wake).await
    }
}

impl<C: LocalForget> LocalHandle<Unremind, C> for Room {
    async fn handle(&mut self, Unremind: Unremind, cx: &mut C) -> Result<(), CallError> {
        cx.forget(WAKE)
            .await
            .map_err(|_undelivered| CallError::Refused)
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
        .calls_local::<LampApi, _>(&1, Switch { on: true }, Ok(true))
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
    expected = "unexpected local call of `test.hosting.lamp.switch` to `test.hosting.lamp` 2"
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
fn a_timer_fires_the_request_it_was_set_with() {
    let mut stage = Stage::<Room>::new(1);
    stage
        .on(Arm)
        .sets_timer("dim", Duration::from_secs(1), None)
        .replies(())
        .run();

    stage.fire("dim").persists(teatro::Persistence::Save).run();

    assert_eq!(stage.grain().dims, 1);
}

#[test]
#[should_panic(expected = "no timer `dim` was set")]
fn a_timer_fires_once() {
    let mut stage = Stage::<Room>::new(1);
    stage
        .on(Arm)
        .sets_timer("dim", Duration::from_secs(1), None)
        .run();
    stage.fire("dim").run();

    stage.fire("dim").run();
}

#[test]
#[should_panic(expected = "no timer `dim` was set")]
fn a_stopped_timer_never_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage
        .on(Arm)
        .sets_timer("dim", Duration::from_secs(1), None)
        .run();
    stage
        .on(Disarm)
        .calls_local::<RoomTimer, _>(&(GrainId::new(1), "dim"), Stop, Ok(()))
        .replies(())
        .run();

    stage.fire("dim").run();
}

#[test]
#[should_panic(expected = "no timer `dim` was set")]
fn a_timer_stopped_under_a_catch_all_never_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage
        .on(Arm)
        .sets_timer("dim", Duration::from_secs(1), None)
        .run();
    stage.on(Disarm).accepts(|_| true).replies(()).run();

    stage.fire("dim").run();
}

#[test]
fn a_timer_whose_stop_failed_still_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage
        .on(Arm)
        .sets_timer("dim", Duration::from_secs(1), None)
        .run();
    stage
        .on(Disarm)
        .calls_local::<RoomTimer, _>(&(GrainId::new(1), "dim"), Stop, Err(CallError::NoReply))
        .fails(CallError::NoReply)
        .run();

    stage.fire("dim").run();

    assert_eq!(stage.grain().dims, 1);
}

#[test]
fn a_stopped_timer_set_again_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage
        .on(Arm)
        .sets_timer("dim", Duration::from_secs(1), None)
        .run();
    stage
        .on(Disarm)
        .calls_local::<RoomTimer, _>(&(GrainId::new(1), "dim"), Stop, Ok(()))
        .run();
    stage
        .on(Arm)
        .sets_timer("dim", Duration::from_secs(1), None)
        .run();

    stage.fire("dim").run();

    assert_eq!(stage.grain().dims, 1);
}

#[test]
#[should_panic(expected = "the delay was 1s, expected 2s")]
fn a_timer_set_for_another_time_fails_the_turn() {
    Stage::<Room>::new(1)
        .on(Arm)
        .sets_timer("dim", Duration::from_secs(2), None)
        .run();
}

#[test]
#[should_panic(expected = "no timer `dim` was set")]
fn a_timer_a_catch_all_accepted_never_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage.on(Arm).accepts(|_| true).run();

    stage.fire("dim").run();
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

    stage.fire(WAKE).run();

    stage.on(Dims).replies(0).run();
}

#[test]
#[should_panic(expected = "the schedule was Every(86400s), expected Once(0ns)")]
fn a_reminder_set_on_another_schedule_fails_the_turn() {
    Stage::<Room>::new(1)
        .on(Remind)
        .sets_reminder(WAKE, Schedule::Once(Duration::ZERO))
        .run();
}

#[test]
#[should_panic(expected = "was set")]
fn a_forgotten_reminder_never_fires() {
    let mut stage = Stage::<Room>::new(1);
    stage.on(Remind).sets_reminder(WAKE, MORNINGS).run();
    stage.on(Unremind).forgets(WAKE).replies(()).run();

    stage.fire(WAKE).run();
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
