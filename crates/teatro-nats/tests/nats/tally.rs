use core::future::Future;
use core::future::ready;

use duplicate::duplicate;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Anywhere;
use teatro::Grain;
use teatro::Interfaces;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Also;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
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

#[derive(Debug, Default, Clone, Serialize, Deserialize, Interfaces)]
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
    dispatch_trait remind_trait set_reminder_trait forget_trait maybe_send;
    [LocalDispatch] [LocalRemind] [LocalSetReminder] [LocalForget] [];
    [Dispatch] [Remind] [SetReminder] [Forget] [+ Send];
]
impl<C, R> dispatch_trait<C, R> for Tally
where
    C: remind_trait<Bump>
        + remind_trait<Nap>
        + remind_trait<Ballast>
        + set_reminder_trait<Self>
        + forget_trait
        maybe_send,
    R: Respond<Bump>
        + Respond<Read>
        + Respond<Arm>
        + Respond<Disarm>
        + Respond<ArmUnknown>
        + Respond<Nap>
        + Respond<ArmNap>
        + Respond<Ballast>
        + Respond<ArmChime>
        + Respond<Chime>
        + Respond<ArmLapse>
        + Respond<Lapse>
        maybe_send,
{
    type Mailbox = TallyMail;

    fn access(request: &TallyMail) -> Access {
        if matches!(request, Also::Here(TallyApiRequest::Read(_))) {
            Access::Read
        } else {
            Access::Write
        }
    }

    async fn dispatch(
        &mut self,
        request: TallyMail,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), NoReply> {
        let request = match request {
            Also::Here(request) => request,
            Also::There(Also::Here(TallyRemindersRequest::Chime(Chime { by, failures }))) => {
                let count = self.count(by, failures)?;
                Respond::<Chime>::respond(responder, count);
                return Ok(());
            }
            Also::There(Also::Here(TallyRemindersRequest::Lapse(Lapse {}))) => {
                self.count += 1;
                Respond::<Lapse>::respond(responder, ());
                return Ok(());
            }
            Also::There(Also::There(never)) => match never {},
        };
        match request {
            TallyApiRequest::Bump(Bump { by, failures }) => {
                let count = self.count(by, failures)?;
                Respond::<Bump>::respond(responder, count);
            }
            TallyApiRequest::Read(Read {}) => {
                Respond::<Read>::respond(responder, (self.count, self.failures));
            }
            TallyApiRequest::Arm(Arm { schedule, bump }) => {
                let armed = remind_trait::<Bump>::remind(cx, WAKE, schedule, bump)
                    .await
                    .is_ok();
                Respond::<Arm>::respond(responder, armed);
            }
            TallyApiRequest::Disarm(Disarm {}) => {
                let disarmed = cx.forget(WAKE).await.is_ok();
                Respond::<Disarm>::respond(responder, disarmed);
            }
            TallyApiRequest::Nap(Nap { millis }) => {
                tokio::time::sleep(core::time::Duration::from_millis(millis)).await;
                self.count += 1;
                Respond::<Nap>::respond(responder, ());
            }
            TallyApiRequest::ArmNap(ArmNap { nap }) => {
                let soon = Schedule::Once(core::time::Duration::ZERO);
                let armed = remind_trait::<Nap>::remind(cx, WAKE, soon, nap).await.is_ok();
                Respond::<ArmNap>::respond(responder, armed);
            }
            TallyApiRequest::ArmUnknown(ArmUnknown {}) => {
                let soon = Schedule::Once(core::time::Duration::ZERO);
                let unknown = Ballast { bytes: Vec::new() };
                let armed = remind_trait::<Ballast>::remind(cx, WAKE, soon, unknown)
                    .await
                    .is_ok();
                Respond::<ArmUnknown>::respond(responder, armed);
            }
            TallyApiRequest::Ballast(Ballast { .. }) => {
                Respond::<Ballast>::respond(responder, ());
            }
            TallyApiRequest::ArmChime(ArmChime { schedule, by, failures }) => {
                let chime = Chime { by, failures };
                let armed = set_reminder_trait::<Self>::remind(cx, WAKE, schedule, chime)
                    .await
                    .is_ok();
                Respond::<ArmChime>::respond(responder, armed);
            }
            TallyApiRequest::ArmLapse(ArmLapse {}) => {
                let soon = Schedule::Once(core::time::Duration::ZERO);
                let armed = set_reminder_trait::<Self>::remind(cx, WAKE, soon, Lapse {})
                    .await
                    .is_ok();
                Respond::<ArmLapse>::respond(responder, armed);
            }
        }
        Ok(())
    }

    fn query(
        &self,
        request: TallyMail,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, TallyMail>> maybe_send {
        ready(if matches!(request, Also::Here(TallyApiRequest::Read(_))) {
            Respond::<Read>::respond(responder, (self.count, self.failures));
            Ok(Ok(()))
        } else {
            Err(request)
        })
    }
}}
