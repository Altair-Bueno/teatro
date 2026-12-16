use core::future::Future;
use core::future::ready;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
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
pub(crate) enum TallyApi {}

impl GrainInterface for TallyApi {
    const NAME: &'static str = "nats.tally";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = TallyRequest;
    type Placement = Anywhere;
}

macro_rules! messages {
    ($($(#[$doc:meta])* $name:ident $body:tt => $id:literal, $reply:ty;)*) => {
        $(
            $(#[$doc])*
            #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
            pub(crate) struct $name $body

            impl Message for $name {
                const NAME: &'static str = $id;
                type Reply = $reply;
            }

            impl From<$name> for TallyRequest {
                fn from(msg: $name) -> Self {
                    Self::$name(msg)
                }
            }

            impl Accepts<$name> for TallyApi {}
        )*

        #[derive(Debug)]
        pub(crate) enum TallyRequest {
            $($name($name),)*
        }

        impl DecodeRequest<Postcard> for TallyApi {
            fn decode_request(
                codec: &Postcard,
                message: Fingerprint,
                payload: &[u8],
            ) -> Result<TallyRequest, DecodeError<postcard::Error>> {
                $(
                    if message == Fingerprint::message::<$name>() {
                        return Decode::<$name>::decode(codec, payload)
                            .map(TallyRequest::from)
                            .map_err(DecodeError::Codec);
                    }
                )*
                Err(DecodeError::UnknownMessage)
            }
        }
    };
}

messages! {
    /// Count by `by`, after failing as often as `failures` says in total.
    Bump { pub(crate) by: u32, pub(crate) failures: u32 } => "nats.tally.bump", u32;
    /// The count, and how often counting failed.
    Read {} => "nats.tally.read", (u32, u32);
    /// Be reminded of `bump`, and tell whether the silo took the reminder.
    Arm { pub(crate) schedule: Schedule, pub(crate) bump: Bump } => "nats.tally.arm", bool;
    /// Drop the reminder, and tell whether the silo did.
    Disarm {} => "nats.tally.disarm", bool;
    /// Be reminded of a message no silo knows how to deliver.
    ArmUnknown {} => "nats.tally.arm-unknown", bool;
    /// Count one, after this many milliseconds.
    Nap { pub(crate) millis: u64 } => "nats.tally.nap", ();
    /// Be reminded at once to nap.
    ArmNap { pub(crate) nap: Nap } => "nats.tally.arm-nap", bool;
    /// Carry bytes to nowhere.
    Ballast { pub(crate) bytes: Vec<u8> } => "nats.tally.ballast", ();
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

macro_rules! dispatch {
    ($dispatch:ident, $remind:ident, $forget:ident, [$($send:tt)*]) => {
        impl<C, R> $dispatch<C, R> for Tally
        where
            C: $remind<Bump> + $remind<Nap> + $remind<Ballast> + $forget $($send)*,
            R: Respond<Bump>
                + Respond<Read>
                + Respond<Arm>
                + Respond<Disarm>
                + Respond<ArmUnknown>
                + Respond<Nap>
                + Respond<ArmNap>
                + Respond<Ballast>
                $($send)*,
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
            ) -> impl Future<Output = Result<Result<(), NoReply>, TallyRequest>> $($send)* {
                ready(if matches!(request, TallyRequest::Read(_)) {
                    Respond::<Read>::respond(responder, (self.count, self.failures));
                    Ok(Ok(()))
                } else {
                    Err(request)
                })
            }
        }
    };
}

dispatch!(LocalDispatch, LocalRemind, LocalForget, []);
dispatch!(Dispatch, Remind, Forget, [+ Send]);
