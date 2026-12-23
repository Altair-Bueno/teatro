use core::future::Future;
use core::future::ready;

use duplicate::duplicate;
use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Persist;
use teatro::Persistence;
use teatro::Query;
use teatro::Virtual;
use teatro::system::LocalSetTimer;
use teatro::system::Schedule;
use teatro::system::SetTimer;
use teatro::system::Stop;
use teatro::system::TimerApi;

/// A counter that reminds itself to count.
#[teatro::interface(
    name = "nats.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug, Clone)),
)]
pub(crate) trait TallyApi {
    /// Count by `by`, after failing as often as `failures` says in total.
    fn bump(by: u32, failures: u32) -> u32;
    /// The count, and how often counting failed.
    #[query]
    fn read() -> (u32, u32);
    /// Be reminded of `bump`, and tell whether the silo took the reminder.
    fn arm(schedule: Schedule, bump: Bump) -> bool;
    /// Drop the reminder, and tell whether the silo did.
    fn disarm() -> bool;
    /// Count one, after this many milliseconds.
    fn nap(millis: u64);
    /// Carry bytes to nowhere.
    fn ballast(bytes: Vec<u8>);
    /// Be reminded of `chime`, and tell whether the silo took the reminder.
    fn arm_chime(schedule: Schedule, by: u32, failures: u32) -> bool;
    /// Delete the stored tally, and tell the count the activation keeps.
    fn erase() -> u32;
}

/// What only a tally reminds itself of.
#[teatro::interface(
    private,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug, Clone))
)]
pub(crate) trait TallyReminders {
    /// Count by `by`, after failing as often as `failures` says in total.
    #[message(name = "nats.tally.chime")]
    fn chime(by: u32, failures: u32) -> u32;
}

/// What a tally takes: the requests of [`TallyApi`] and those of
/// [`TallyReminders`].
pub(crate) type TallyMail = <Tally as Interfaces>::Mailbox;

pub(crate) const WAKE: &str = "wake";

#[derive(Debug, Default, Clone, Serialize, Deserialize, LocalDispatch, Dispatch, Interfaces)]
#[interfaces(TallyReminders)]
pub(crate) struct Tally {
    count: u32,
    failures: u32,
}

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {}

impl Tally {
    /// Count by `by`, unless the count has yet to fail `failures` times.
    fn count(&mut self, by: u32, failures: u32) -> Result<u32, NoReply> {
        if self.failures < failures {
            self.failures += 1;
            return Err(NoReply);
        }
        self.count += by;
        Ok(self.count)
    }
}

duplicate! {
[
    handle_trait set_timer_trait on_silo maybe_send any_cx;
    [LocalHandle] [LocalSetTimer] [LocalOnSilo] [] [C];
    [Handle] [SetTimer] [OnSilo] [+ Send] [C: Send];
]
impl<C> handle_trait<Bump, C> for Tally {
    fn handle(
        &mut self,
        Bump { by, failures }: Bump,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        ready(self.count(by, failures))
    }
}

impl<C> handle_trait<Chime, C> for Tally {
    fn handle(
        &mut self,
        Chime { by, failures }: Chime,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        ready(self.count(by, failures))
    }
}

impl<C: set_timer_trait<Self> maybe_send> handle_trait<Arm, C> for Tally {
    async fn handle(&mut self, Arm { schedule, bump }: Arm, cx: &mut C) -> Result<bool, NoReply> {
        let set = match schedule {
            Schedule::Once(due) => cx.after(WAKE, due, bump).await,
            Schedule::Every(period) => cx.every(WAKE, period, period, bump).await,
        };
        Ok(set.is_ok())
    }
}

impl<C> handle_trait<Disarm, C> for Tally
where
    C: Activation<Interface = TallyApi> + on_silo<TimerApi<TallyApi, TallyMail>, Stop> maybe_send,
{
    async fn handle(&mut self, Disarm {}: Disarm, cx: &mut C) -> Result<bool, NoReply> {
        let timer = (cx.id().clone(), WAKE);
        Ok(cx.call_local(&timer, Stop).await.is_ok())
    }
}

impl<any_cx> handle_trait<Nap, C> for Tally {
    async fn handle(&mut self, Nap { millis }: Nap, _: &mut C) -> Result<(), NoReply> {
        tokio::time::sleep(core::time::Duration::from_millis(millis)).await;
        self.count += 1;
        Ok(())
    }
}

impl<C: Persist> handle_trait<Erase, C> for Tally {
    fn handle(&mut self, Erase {}: Erase, cx: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        cx.persist(Persistence::Clear);
        ready(Ok(self.count))
    }
}

impl<C> handle_trait<Ballast, C> for Tally {
    fn handle(&mut self, _: Ballast, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C: set_timer_trait<Self> maybe_send> handle_trait<ArmChime, C> for Tally {
    async fn handle(
        &mut self,
        ArmChime { schedule, by, failures }: ArmChime,
        cx: &mut C,
    ) -> Result<bool, NoReply> {
        let chime = Chime { by, failures };
        let set = match schedule {
            Schedule::Once(due) => cx.after(WAKE, due, chime).await,
            Schedule::Every(period) => cx.every(WAKE, period, period, chime).await,
        };
        Ok(set.is_ok())
    }
}
}

duplicate! {
[
    query_trait;
    [LocalQuery];
    [Query];
]
impl<C> query_trait<Read, C> for Tally {
    fn query(&self, Read {}: Read, _: &mut C) -> impl Future<Output = Result<(u32, u32), NoReply>> {
        ready(Ok((self.count, self.failures)))
    }
}
}
