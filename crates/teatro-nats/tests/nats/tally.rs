use core::future::Future;
use core::future::ready;

use duplicate::duplicate;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::Query;
use teatro::Virtual;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::system::Forget;
use teatro::system::LocalForget;
use teatro::system::LocalRemind;
use teatro::system::LocalSetReminder;
use teatro::system::Remind;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminder;

/// Encodes with postcard whatever serde can.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Postcard;

impl Codec for Postcard {
    type Error = postcard::Error;
}

impl<T: Serialize + ?Sized> Encode<T> for Postcard {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, postcard::Error> {
        postcard::to_slice(value, buf).map(|written| written.len())
    }
}

impl<T: DeserializeOwned> Decode<T> for Postcard {
    fn decode(&self, bytes: &[u8]) -> Result<T, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

/// A counter that reminds itself to count.
#[teatro::interface(
    name = "nats.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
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
    /// Be reminded of a message no silo knows how to deliver.
    #[message(name = "nats.tally.arm-unknown")]
    fn arm_unknown() -> bool;
    /// Count one, after this many milliseconds.
    fn nap(millis: u64);
    /// Be reminded at once to nap.
    #[message(name = "nats.tally.arm-nap")]
    fn arm_nap(nap: Nap) -> bool;
    /// Carry bytes to nowhere.
    fn ballast(bytes: Vec<u8>);
    /// Be reminded of `chime`, and tell whether the silo took the reminder.
    fn arm_chime(schedule: Schedule, by: u32, failures: u32) -> bool;
    /// Be reminded at once of `lapse`.
    fn arm_lapse() -> bool;
}

/// What only a tally reminds itself of.
#[teatro::interface(
    private,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug))
)]
pub(crate) trait TallyReminders {
    /// Count by `by`, after failing as often as `failures` says in total.
    #[message(name = "nats.tally.chime")]
    fn chime(by: u32, failures: u32) -> u32;
    /// Count one, unless it expired first, which it always does.
    #[message(name = "nats.tally.lapse", ttl = core::time::Duration::from_nanos(1))]
    fn lapse();
}

/// What a tally takes: the requests of [`TallyApi`] and those of
/// [`TallyReminders`].
pub(crate) type TallyMail = <Tally as Interfaces>::Mailbox;

pub(crate) const WAKE: ReminderName = ReminderName::new("wake");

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
    handle_trait remind_trait set_reminder_trait forget_trait maybe_send any_cx;
    [LocalHandle] [LocalRemind] [LocalSetReminder] [LocalForget] [] [C];
    [Handle] [Remind] [SetReminder] [Forget] [+ Send] [C: Send];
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

impl<C> handle_trait<Lapse, C> for Tally {
    fn handle(&mut self, Lapse {}: Lapse, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.count += 1;
        ready(Ok(()))
    }
}

impl<C: remind_trait<Bump> maybe_send> handle_trait<Arm, C> for Tally {
    async fn handle(&mut self, Arm { schedule, bump }: Arm, cx: &mut C) -> Result<bool, NoReply> {
        Ok(remind_trait::<Bump>::remind(cx, WAKE, schedule, bump)
            .await
            .is_ok())
    }
}

impl<C: forget_trait maybe_send> handle_trait<Disarm, C> for Tally {
    async fn handle(&mut self, Disarm {}: Disarm, cx: &mut C) -> Result<bool, NoReply> {
        Ok(cx.forget(WAKE).await.is_ok())
    }
}

impl<any_cx> handle_trait<Nap, C> for Tally {
    async fn handle(&mut self, Nap { millis }: Nap, _: &mut C) -> Result<(), NoReply> {
        tokio::time::sleep(core::time::Duration::from_millis(millis)).await;
        self.count += 1;
        Ok(())
    }
}

impl<C: remind_trait<Nap> maybe_send> handle_trait<ArmNap, C> for Tally {
    async fn handle(&mut self, ArmNap { nap }: ArmNap, cx: &mut C) -> Result<bool, NoReply> {
        let soon = Schedule::Once(core::time::Duration::ZERO);
        Ok(remind_trait::<Nap>::remind(cx, WAKE, soon, nap).await.is_ok())
    }
}

impl<C: remind_trait<Ballast> maybe_send> handle_trait<ArmUnknown, C> for Tally {
    async fn handle(&mut self, ArmUnknown {}: ArmUnknown, cx: &mut C) -> Result<bool, NoReply> {
        let soon = Schedule::Once(core::time::Duration::ZERO);
        let unknown = Ballast { bytes: Vec::new() };
        Ok(remind_trait::<Ballast>::remind(cx, WAKE, soon, unknown)
            .await
            .is_ok())
    }
}

impl<C> handle_trait<Ballast, C> for Tally {
    fn handle(&mut self, _: Ballast, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C: set_reminder_trait<Self> maybe_send> handle_trait<ArmChime, C> for Tally {
    async fn handle(
        &mut self,
        ArmChime { schedule, by, failures }: ArmChime,
        cx: &mut C,
    ) -> Result<bool, NoReply> {
        let chime = Chime { by, failures };
        Ok(set_reminder_trait::<Self>::remind(cx, WAKE, schedule, chime)
            .await
            .is_ok())
    }
}

impl<C: set_reminder_trait<Self> maybe_send> handle_trait<ArmLapse, C> for Tally {
    async fn handle(&mut self, ArmLapse {}: ArmLapse, cx: &mut C) -> Result<bool, NoReply> {
        let soon = Schedule::Once(core::time::Duration::ZERO);
        Ok(set_reminder_trait::<Self>::remind(cx, WAKE, soon, Lapse {})
            .await
            .is_ok())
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
