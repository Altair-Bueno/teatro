use core::future::Future;
use core::future::ready;

use duplicate::duplicate;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Mailbox;
use teatro::Message;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Forget;
use teatro::system::LocalForget;
use teatro::system::LocalRemind;
use teatro::system::Remind;
use teatro::system::ReminderName;
use teatro::system::Schedule;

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
#[derive(GrainInterface)]
#[interface(
    name = "nats.tally",
    version = 1,
    key = u32,
    request = TallyRequest,
    placement = Anywhere,
)]
pub(crate) enum TallyApi {}

#[derive(Debug, Mailbox)]
#[mailbox(interface = TallyApi)]
pub(crate) enum TallyRequest {
    Bump(Bump),
    Read(Read),
    Arm(Arm),
    Disarm(Disarm),
    ArmUnknown(ArmUnknown),
    Nap(Nap),
    ArmNap(ArmNap),
    Ballast(Ballast),
}

/// Count by `by`, after failing as often as `failures` says in total.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "nats.tally.bump", reply = u32)]
pub(crate) struct Bump {
    pub(crate) by: u32,
    pub(crate) failures: u32,
}

/// The count, and how often counting failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "nats.tally.read", reply = (u32, u32))]
pub(crate) struct Read {}

/// Be reminded of `bump`, and tell whether the silo took the reminder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "nats.tally.arm", reply = bool)]
pub(crate) struct Arm {
    pub(crate) schedule: Schedule,
    pub(crate) bump: Bump,
}

/// Drop the reminder, and tell whether the silo did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "nats.tally.disarm", reply = bool)]
pub(crate) struct Disarm {}

/// Be reminded of a message no silo knows how to deliver.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "nats.tally.arm-unknown", reply = bool)]
pub(crate) struct ArmUnknown {}

/// Count one, after this many milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "nats.tally.nap", reply = ())]
pub(crate) struct Nap {
    pub(crate) millis: u64,
}

/// Be reminded at once to nap.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "nats.tally.arm-nap", reply = bool)]
pub(crate) struct ArmNap {
    pub(crate) nap: Nap,
}

/// Carry bytes to nowhere.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "nats.tally.ballast", reply = ())]
pub(crate) struct Ballast {
    pub(crate) bytes: Vec<u8>,
}

pub(crate) const WAKE: ReminderName = ReminderName::new("wake");

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub(crate) struct Tally {
    count: u32,
    failures: u32,
}

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {}

duplicate! {
[
    dispatch_trait remind_trait forget_trait maybe_send;
    [LocalDispatch] [LocalRemind] [LocalForget] [];
    [Dispatch] [Remind] [Forget] [+ Send];
]
impl<C, R> dispatch_trait<C, R> for Tally
where
    C: remind_trait<Bump> + remind_trait<Nap> + remind_trait<Ballast> + forget_trait maybe_send,
    R: Respond<Bump>
        + Respond<Read>
        + Respond<Arm>
        + Respond<Disarm>
        + Respond<ArmUnknown>
        + Respond<Nap>
        + Respond<ArmNap>
        + Respond<Ballast>
        maybe_send,
{
    fn access(request: &TallyRequest) -> Access {
        if matches!(request, TallyRequest::Read(_)) {
            Access::Read
        } else {
            Access::Write
        }
    }

    async fn dispatch(
        &mut self,
        request: TallyRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), NoReply> {
        match request {
            TallyRequest::Bump(Bump { failures, .. }) if self.failures < failures => {
                self.failures += 1;
                return Err(NoReply);
            }
            TallyRequest::Bump(Bump { by, .. }) => {
                self.count += by;
                Respond::<Bump>::respond(responder, self.count);
            }
            TallyRequest::Read(Read {}) => {
                Respond::<Read>::respond(responder, (self.count, self.failures));
            }
            TallyRequest::Arm(Arm { schedule, bump }) => {
                let armed = cx.remind(WAKE, schedule, bump).await.is_ok();
                Respond::<Arm>::respond(responder, armed);
            }
            TallyRequest::Disarm(Disarm {}) => {
                let disarmed = cx.forget(WAKE).await.is_ok();
                Respond::<Disarm>::respond(responder, disarmed);
            }
            TallyRequest::Nap(Nap { millis }) => {
                tokio::time::sleep(core::time::Duration::from_millis(millis)).await;
                self.count += 1;
                Respond::<Nap>::respond(responder, ());
            }
            TallyRequest::ArmNap(ArmNap { nap }) => {
                let soon = Schedule::Once(core::time::Duration::ZERO);
                let armed = cx.remind(WAKE, soon, nap).await.is_ok();
                Respond::<ArmNap>::respond(responder, armed);
            }
            TallyRequest::ArmUnknown(ArmUnknown {}) => {
                let soon = Schedule::Once(core::time::Duration::ZERO);
                let unknown = Ballast { bytes: Vec::new() };
                let armed = cx.remind(WAKE, soon, unknown).await.is_ok();
                Respond::<ArmUnknown>::respond(responder, armed);
            }
            TallyRequest::Ballast(Ballast { .. }) => {
                Respond::<Ballast>::respond(responder, ());
            }
        }
        Ok(())
    }

    fn query(
        &self,
        request: TallyRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, TallyRequest>> maybe_send {
        ready(if matches!(request, TallyRequest::Read(_)) {
            Respond::<Read>::respond(responder, (self.count, self.failures));
            Ok(Ok(()))
        } else {
            Err(request)
        })
    }
}}
