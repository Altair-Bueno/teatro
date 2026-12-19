//! Plays the runtime against the example grains: placement, request
//! classification, dispatch through stub contexts, and saving after every
//! write turn.

extern crate alloc;

use alloc::collections::VecDeque;
use alloc::rc::Rc;
use core::any::Any;
use core::convert::Infallible;
use core::future::Future;
use core::future::Ready;
use core::future::ready;
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;
use std::pin::pin;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;
use std::sync::mpsc::TryRecvError;
use std::sync::mpsc::channel;

use embedded_hal_async::i2c::ErrorKind;
use embedded_hal_async::i2c::ErrorType;
use embedded_hal_async::i2c::I2c;
use embedded_hal_async::i2c::Operation;
use example_cloud_to_things::api::COMMAND_TTL;
use example_cloud_to_things::api::DeadLetters;
use example_cloud_to_things::api::DeviceApi;
use example_cloud_to_things::api::DeviceDisconnected;
use example_cloud_to_things::api::DeviceId;
use example_cloud_to_things::api::DeviceSettingsApi;
use example_cloud_to_things::api::GatewayApi;
use example_cloud_to_things::api::GetDevicePower;
use example_cloud_to_things::api::GetPower;
use example_cloud_to_things::api::GetVerifyAfter;
use example_cloud_to_things::api::HvacBusApi;
use example_cloud_to_things::api::InstallationApi;
use example_cloud_to_things::api::InstallationId;
use example_cloud_to_things::api::PostPower;
use example_cloud_to_things::api::Power;
use example_cloud_to_things::api::PowerReported;
use example_cloud_to_things::api::ReadPower;
use example_cloud_to_things::api::RefreshPower;
use example_cloud_to_things::api::SetDevicePower;
use example_cloud_to_things::api::SetPower;
use example_cloud_to_things::api::Timestamp;
use example_cloud_to_things::api::UnitFault;
use example_cloud_to_things::api::WritePower;
use example_cloud_to_things::cloud::Gateway;
use example_cloud_to_things::cloud::Installation;
use example_cloud_to_things::cloud::InstallationError;
use example_cloud_to_things::edge::Device;
use example_cloud_to_things::edge::DeviceError;
use example_cloud_to_things::edge::DeviceMail;
use example_cloud_to_things::edge::DeviceTimersRequest;
use example_cloud_to_things::edge::HvacBus;
use example_cloud_to_things::edge::VERIFY_TIMER;
use example_cloud_to_things::edge::VerifyPower;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activation;
use teatro::Anywhere;
use teatro::CallInto;
use teatro::Caller;
use teatro::Capability;
use teatro::Clock;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::InterfaceId;
use teatro::Interfaces;
use teatro::LocalCallInto;
use teatro::LocalForKey;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Message;
use teatro::Messenger;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Pinned;
use teatro::Placement as _;
use teatro::Receives;
use teatro::Remote;
use teatro::Stateless;
use teatro::Undelivered;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Also;
use teatro::runtime::Capabilities;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeMail as _;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Dispatch;
use teatro::runtime::Embed;
use teatro::runtime::Encode;
use teatro::runtime::EncodeMail;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Pick;
use teatro::runtime::Respond;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::Continuation;
use teatro::system::Delivery;
use teatro::system::DirectoryApi;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::IngressApi;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::LocalForget;
use teatro::system::LocalRemind;
use teatro::system::LocalSetReminder;
use teatro::system::LocalSubscriptions;
use teatro::system::Locate;
use teatro::system::Publish;
use teatro::system::Receive;
use teatro::system::Refused;
use teatro::system::Register;
use teatro::system::Release;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::Start;
use teatro::system::TimerApi;
use teatro::system::TopicApi;
use teatro::system::Transmit;

type DeviceRequest = <DeviceApi as GrainInterface>::Request;
type InstallationRequest = <InstallationApi as GrainInterface>::Request;

/// Every stub resolves immediately, so one poll finishes a turn.
#[expect(clippy::panic, reason = "a stub that waits is a bug in this test")]
fn run<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("stub contexts never wait"),
    }
}

/// Responder that keeps every reply, as a local runtime would before
/// handing each to its caller.
#[derive(Default)]
struct Replies(Vec<Box<dyn Any + Send>>);

impl<M: Message<Reply: Send>> Respond<M> for Replies {
    fn respond(&mut self, reply: M::Reply) {
        self.0.push(Box::new(reply));
    }
}

impl Replies {
    fn last<T: 'static>(&self) -> Option<&T> {
        self.0.last().and_then(|reply| reply.downcast_ref())
    }
}

/// The runtime's view of a store grain: counts saves.
fn save_after(saves: &mut u32, access: Access) {
    if access == Access::Write {
        *saves += 1;
    }
}

/// A turn on a local executor: reads go through `query`, sharing the grain;
/// writes through `dispatch`, then the grain is saved.
async fn local_turn<G, C, R>(
    grain: &mut G,
    saves: &mut u32,
    request: impl Into<<G as LocalDispatch<C, R>>::Mailbox>,
    cx: &mut C,
    responder: &mut R,
) -> Result<(), G::Error>
where
    G: Virtual + LocalDispatch<C, R>,
{
    let request = request.into();
    let access = G::access(&request);
    let outcome = match access {
        Access::Read => match grain.query(request, cx, responder).await {
            Ok(outcome) => outcome,
            Err(_) => unreachable!("a read request was handed back as a write"),
        },
        Access::Write => grain.dispatch(request, cx, responder).await,
    };
    save_after(saves, access);
    outcome
}

fn assert_send<F: Future + Send>(future: F) -> F {
    future
}

/// A turn on a work-stealing executor: the turn futures must be `Send`.
async fn send_turn<G, C, R>(
    grain: &mut G,
    saves: &mut u32,
    request: impl Into<<G as Dispatch<C, R>>::Mailbox>,
    cx: &mut C,
    responder: &mut R,
) -> Result<(), G::Error>
where
    G: Virtual + Dispatch<C, R>,
{
    let request = request.into();
    let access = G::access(&request);
    let outcome = match access {
        Access::Read => match assert_send(grain.query(request, cx, responder)).await {
            Ok(outcome) => outcome,
            Err(_) => unreachable!("a read request was handed back as a write"),
        },
        Access::Write => assert_send(grain.dispatch(request, cx, responder)).await,
    };
    save_after(saves, access);
    outcome
}

/// A turn of a stateless grain: a fresh activation, queries only, never
/// saved. A write request is handed back, and its caller gets no reply.
async fn stateless_turn<G, C, R>(
    request: impl Into<G::Mailbox>,
    cx: &mut C,
    responder: &mut R,
) -> Result<Result<(), G::Error>, G::Mailbox>
where
    G: Stateless + Dispatch<C, R>,
{
    assert_send(G::default().query(request.into(), cx, responder)).await
}

/// Cloud silo context for a grain of interface `I`.
struct CloudCx<I: GrainInterface> {
    id: GrainId<I>,
    device_online: bool,
    sent: Vec<(DeviceId, SetPower)>,
    dead_letters: Vec<DeviceDisconnected>,
    calls: Vec<(InstallationId, SetDevicePower)>,
}

impl<I: GrainInterface> CloudCx<I> {
    fn new(key: I::Key) -> Self {
        Self {
            id: GrainId::new(key),
            device_online: true,
            sent: Vec::new(),
            dead_letters: Vec::new(),
            calls: Vec::new(),
        }
    }
}

impl<I: GrainInterface> Activation for CloudCx<I> {
    type Interface = I;

    fn id(&self) -> &GrainId<I> {
        &self.id
    }
}

impl<I: GrainInterface> Messenger<DeviceApi, SetPower> for CloudCx<I> {
    fn send(
        &mut self,
        to: &GrainId<DeviceApi>,
        msg: SetPower,
    ) -> impl Future<Output = Result<(), Undelivered<SetPower>>> + Send {
        ready(if self.device_online {
            self.sent.push((*to.key(), msg));
            Ok(())
        } else {
            Err(Undelivered::new(msg))
        })
    }
}

impl<I: GrainInterface> Messenger<TopicApi<DeadLetters>, Publish<DeadLetters>> for CloudCx<I> {
    fn send(
        &mut self,
        _: &GrainId<TopicApi<DeadLetters>>,
        Publish(item): Publish<DeadLetters>,
    ) -> impl Future<Output = Result<(), Undelivered<Publish<DeadLetters>>>> + Send {
        self.dead_letters.push(item);
        ready(Ok(()))
    }
}

impl<I: GrainInterface> Clock for CloudCx<I> {
    type Instant = Timestamp;

    fn now(&self) -> Timestamp {
        Timestamp(Duration::from_mins(29_425_000))
    }
}

impl<I: GrainInterface> CallInto<DeviceApi, GetPower, InstallationApi, PowerReported>
    for CloudCx<I>
{
    fn call_into(
        &mut self,
        _: &GrainId<DeviceApi>,
        _: GetPower,
        _: &GrainId<InstallationApi>,
        _: DeviceId,
    ) -> impl Future<Output = Result<(), Undelivered<GetPower>>> + Send {
        ready(Ok(()))
    }
}

impl<I: GrainInterface> Caller<InstallationApi, SetDevicePower> for CloudCx<I> {
    type Pending = Ready<Result<(), NoReply>>;

    fn call(
        &mut self,
        to: &GrainId<InstallationApi>,
        msg: SetDevicePower,
    ) -> impl Future<Output = Result<Self::Pending, Undelivered<SetDevicePower>>> + Send {
        self.calls.push((*to.key(), msg));
        ready(Ok(ready(Ok(()))))
    }
}

/// An I2C register file standing in for the HVAC unit.
struct Registers([u8; 256]);

impl ErrorType for Registers {
    type Error = ErrorKind;
}

impl I2c for Registers {
    fn transaction(
        &mut self,
        _: u8,
        operations: &mut [Operation<'_>],
    ) -> impl Future<Output = Result<(), ErrorKind>> {
        let mut cursor = 0;
        for operation in operations {
            match operation {
                Operation::Write([register, values @ ..]) => {
                    cursor = usize::from(*register);
                    for value in values {
                        self.0[cursor] = *value;
                        cursor += 1;
                    }
                }
                Operation::Write([]) => {}
                Operation::Read(buffer) => {
                    let len = buffer.len();
                    buffer.copy_from_slice(&self.0[cursor..cursor + len]);
                }
            }
        }
        ready(Ok(()))
    }
}

/// Edge silo context of one device. It hosts the device's pinned bus grain
/// and a timer capability, and delivers calls to them on the same thread.
struct EdgeCx {
    id: GrainId<DeviceApi>,
    hvac: HvacBus<Registers>,
    timers: Vec<(&'static str, Duration)>,
}

impl EdgeCx {
    fn new(device: DeviceId) -> Self {
        Self {
            id: GrainId::new(device),
            hvac: HvacBus::new(Registers([0; 256]), 0x42),
            timers: Vec::new(),
        }
    }

    fn unit(&mut self) -> Result<Power, UnitFault> {
        let Ok(reply) = run(LocalHandle::handle(&mut self.hvac, ReadPower, &mut ()));
        reply
    }

    fn force_unit(&mut self, power: Power) -> Result<(), UnitFault> {
        let Ok(reply) = run(LocalHandle::handle(
            &mut self.hvac,
            WritePower { power },
            &mut (),
        ));
        reply
    }
}

impl Activation for EdgeCx {
    type Interface = DeviceApi;

    fn id(&self) -> &GrainId<DeviceApi> {
        &self.id
    }
}

impl<M: Message> LocalForKey<HvacBusApi, M> for EdgeCx
where
    HvacBusApi: Accepts<M>,
    HvacBus<Registers>: LocalHandle<M, ()>,
{
    async fn call_colocated(&mut self, msg: M) -> Result<M::Reply, NoReply> {
        let Ok(reply) = LocalHandle::handle(&mut self.hvac, msg, &mut ()).await;
        Ok(reply)
    }
}

/// The read-back delay the edge silo is configured with.
const READ_BACK: Duration = Duration::from_secs(3);

impl LocalOnSilo<DeviceSettingsApi, GetVerifyAfter> for EdgeCx {
    fn call_local(
        &mut self,
        (): &(),
        _: GetVerifyAfter,
    ) -> impl Future<Output = Result<Duration, NoReply>> {
        ready(Ok(READ_BACK))
    }
}

impl LocalOnSilo<TimerApi<DeviceApi, DeviceMail>, Start<DeviceApi, DeviceMail>> for EdgeCx {
    fn call_local(
        &mut self,
        (_, name): &(GrainId<DeviceApi>, &'static str),
        msg: Start<DeviceApi, DeviceMail>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.timers.push((name, msg.due));
        ready(Ok(()))
    }
}

#[test]
fn installation_saves_power_when_the_device_accepts() {
    let mut saves = 0;
    let mut cx = CloudCx::<InstallationApi>::new(InstallationId(1));
    let mut replies = Replies::default();
    let mut installation = Installation::default();
    let set = SetDevicePower {
        device: DeviceId(9),
        power: Power::On,
    };

    run(send_turn(
        &mut installation,
        &mut saves,
        set,
        &mut cx,
        &mut replies,
    ))
    .unwrap();
    let get = InstallationRequest::from(GetDevicePower {
        device: DeviceId(9),
    });
    run(send_turn(
        &mut installation,
        &mut saves,
        get,
        &mut cx,
        &mut replies,
    ))
    .unwrap();

    assert_eq!(cx.sent, [(DeviceId(9), SetPower { power: Power::On })]);
    assert_eq!(replies.last::<Option<Power>>(), Some(&Some(Power::On)));
    assert_eq!(saves, 1, "the query turn must not save");
}

#[test]
fn installation_publishes_a_dead_letter_and_keeps_its_state_when_the_device_is_offline() {
    let mut saves = 0;
    let mut cx = CloudCx::<InstallationApi>::new(InstallationId(1));
    cx.device_online = false;
    let mut replies = Replies::default();
    let mut installation = Installation::default();
    let set = SetDevicePower {
        device: DeviceId(9),
        power: Power::On,
    };

    let result = run(send_turn(
        &mut installation,
        &mut saves,
        set,
        &mut cx,
        &mut replies,
    ));
    let get = InstallationRequest::from(GetDevicePower {
        device: DeviceId(9),
    });
    run(send_turn(
        &mut installation,
        &mut saves,
        get,
        &mut cx,
        &mut replies,
    ))
    .unwrap();

    assert_eq!(result, Err(InstallationError::DeviceUnreachable));
    assert_eq!(saves, 1, "failed write turns are saved too");
    assert_eq!(replies.last::<Option<Power>>(), Some(&None));
    assert_eq!(cx.dead_letters.len(), 1);
    assert_eq!(cx.dead_letters[0].message, SetPower { power: Power::On });
    assert_eq!(cx.dead_letters[0].installation, InstallationId(1));
}

#[test]
fn stateless_gateway_calls_the_installation_named_by_its_own_key() {
    let mut cx = CloudCx::<GatewayApi>::new(InstallationId(7));
    let mut replies = Replies::default();
    let post = PostPower {
        device: DeviceId(3),
        power: Power::Off,
    };

    let outcome = run(stateless_turn::<Gateway, _, _>(post, &mut cx, &mut replies));

    assert!(matches!(outcome, Ok(Ok(()))));
    let expected = SetDevicePower {
        device: DeviceId(3),
        power: Power::Off,
    };
    assert_eq!(cx.calls, [(InstallationId(7), expected)]);
}

#[test]
fn a_query_turn_hands_a_write_request_back_unhandled() {
    let mut cx = CloudCx::<InstallationApi>::new(InstallationId(1));
    let installation = Installation::default();
    let set = SetDevicePower {
        device: DeviceId(9),
        power: Power::On,
    };

    let outcome = run(Dispatch::query(
        &installation,
        set.into(),
        &mut cx,
        &mut Replies::default(),
    ));

    assert!(matches!(
        outcome,
        Err(InstallationRequest::SetDevicePower(handed_back)) if handed_back == set
    ));
    assert_eq!(cx.sent, []);
}

#[test]
fn an_activated_device_reapplies_its_stored_power_before_anything_else() {
    let mut saves = 0;
    let mut cx = EdgeCx::new(DeviceId(9));
    let mut replies = Replies::default();
    let mut device = Device::default();
    let set = DeviceRequest::from(SetPower { power: Power::On });
    run(local_turn(
        &mut device,
        &mut saves,
        set,
        &mut cx,
        &mut replies,
    ))
    .unwrap();
    // The silo restarts: the unit lost its state, the store kept the device.
    cx.force_unit(Power::Off).unwrap();

    let first = <Device as LocalDispatch<EdgeCx, Replies>>::activated().unwrap();
    run(local_turn(
        &mut device,
        &mut saves,
        first,
        &mut cx,
        &mut replies,
    ))
    .unwrap();

    assert_eq!(cx.unit(), Ok(Power::On));
    assert_eq!(saves, 2, "the activation turn is a saved write turn");
}

#[test]
fn grains_that_do_not_accept_activated_get_no_first_turn() {
    assert!(<HvacBus<Registers> as LocalDispatch<(), Replies>>::activated().is_none());
}

#[test]
fn device_writes_the_unit_and_starts_a_read_back_timer() {
    let mut saves = 0;
    let mut cx = EdgeCx::new(DeviceId(9));
    let mut replies = Replies::default();
    let mut device = Device::default();
    let set = DeviceRequest::from(SetPower { power: Power::On });

    run(local_turn(
        &mut device,
        &mut saves,
        set,
        &mut cx,
        &mut replies,
    ))
    .unwrap();

    assert_eq!(cx.unit(), Ok(Power::On));
    assert_eq!(cx.timers, [(VERIFY_TIMER, READ_BACK)]);
    assert_eq!(saves, 1);
}

#[test]
fn device_read_back_restores_a_unit_that_drifted() {
    let mut saves = 0;
    let mut cx = EdgeCx::new(DeviceId(9));
    let mut replies = Replies::default();
    let mut device = Device::default();
    let set = DeviceRequest::from(SetPower { power: Power::On });
    run(local_turn(
        &mut device,
        &mut saves,
        set,
        &mut cx,
        &mut replies,
    ))
    .unwrap();
    cx.force_unit(Power::Off).unwrap();

    let verify = Device::mail(VerifyPower);
    run(local_turn(
        &mut device,
        &mut saves,
        verify,
        &mut cx,
        &mut replies,
    ))
    .unwrap();
    let get = DeviceRequest::from(GetPower);
    run(local_turn(
        &mut device,
        &mut saves,
        get,
        &mut cx,
        &mut replies,
    ))
    .unwrap();

    assert_eq!(cx.unit(), Ok(Power::On));
    assert_eq!(replies.last::<Option<Power>>(), Some(&Some(Power::On)));
}

#[test]
fn device_turn_fails_but_is_saved_when_the_unit_reports_garbage() {
    let mut saves = 0;
    let mut cx = EdgeCx::new(DeviceId(9));
    let mut replies = Replies::default();
    let mut device = Device::default();
    let set = DeviceRequest::from(SetPower { power: Power::On });
    run(local_turn(
        &mut device,
        &mut saves,
        set,
        &mut cx,
        &mut replies,
    ))
    .unwrap();
    cx.hvac = HvacBus::new(Registers([0xff; 256]), 0x42);

    let verify = Device::mail(VerifyPower);
    let result = run(local_turn(
        &mut device,
        &mut saves,
        verify,
        &mut cx,
        &mut replies,
    ));

    assert_eq!(result, Err(DeviceError::Unit(UnitFault::InvalidReading)));
    assert_eq!(saves, 2);
}

/// What a silo advertises about the bus capabilities it hosts.
struct SiloDescriptor {
    buses: Vec<DeviceId>,
}

impl Capabilities for SiloDescriptor {
    fn hosts<C: Capability>(&self, id: &GrainId<C>) -> bool {
        let key: &dyn Any = id.key();
        InterfaceId::of::<C>() == InterfaceId::of::<HvacBusApi>()
            && key
                .downcast_ref::<DeviceId>()
                .is_some_and(|device| self.buses.contains(device))
    }
}

fn placeable<I: GrainInterface>(silo: &SiloDescriptor, key: I::Key) -> bool {
    I::Placement::allows(silo, &GrainId::<I>::new(key))
}

#[test]
fn a_device_is_placed_only_next_to_its_own_bus() {
    let edge9 = SiloDescriptor {
        buses: vec![DeviceId(9)],
    };
    let edge8 = SiloDescriptor {
        buses: vec![DeviceId(8)],
    };
    let cloud = SiloDescriptor { buses: vec![] };

    assert!(placeable::<DeviceApi>(&edge9, DeviceId(9)));
    assert!(!placeable::<DeviceApi>(&edge8, DeviceId(9)));
    assert!(!placeable::<DeviceApi>(&cloud, DeviceId(9)));
}

#[test]
fn installations_go_anywhere_and_capabilities_are_never_placed_remotely() {
    let cloud = SiloDescriptor { buses: vec![] };
    let edge9 = SiloDescriptor {
        buses: vec![DeviceId(9)],
    };

    assert!(placeable::<InstallationApi>(&cloud, InstallationId(1)));
    assert!(!placeable::<HvacBusApi>(&edge9, DeviceId(9)));
}

/// A real codec: postcard over serde, as a `teatro-postcard` crate would
/// provide it.
#[derive(Clone, Copy)]
struct Postcard;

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

type Bytes = Vec<u8>;
/// The silos of the contract tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum Peer {
    #[default]
    Unnamed,
    Cloud,
    CloudA,
    CloudB,
    Edge9,
    V1,
    V2,
    Gateway,
    Topics,
}

/// Encode `value` into an owned buffer.
fn encoded<T: ?Sized>(value: &T) -> Option<Bytes>
where
    Postcard: Encode<T>,
{
    let mut buf = [0; 512];
    let len = Postcard.encode(value, &mut buf).ok()?;
    Some(buf[..len].to_vec())
}

/// Bytes in flight towards one silo: whole frames, encoded with the codec.
/// Writers hold a clone of its sender; the test reads from its receiver.
struct Wire {
    tx: Sender<Bytes>,
    rx: Receiver<Bytes>,
}

impl Default for Wire {
    fn default() -> Self {
        let (tx, rx) = channel();
        Self { tx, rx }
    }
}

impl Wire {
    fn push(&self, bytes: Bytes) {
        let _never_disconnected = self.tx.send(bytes);
    }

    fn pop(&self) -> Option<Bytes> {
        self.rx.try_recv().ok()
    }

    /// The next frame on the wire, decoded as its reader would.
    fn frame(&self) -> Option<Frame<Bytes, Peer>> {
        Postcard.decode(&self.pop()?).ok()
    }
}

/// A pinned link grain to one peer: it writes each frame as bytes, and
/// refuses frames while the peer is offline.
struct QueueLink {
    wire: Sender<Bytes>,
    online: bool,
}

impl QueueLink {
    fn to(wire: &Wire) -> Self {
        Self {
            wire: wire.tx.clone(),
            online: true,
        }
    }
}

impl Grain for QueueLink {
    type Interface = LinkApi<Bytes, Peer>;
    type Error = Infallible;
}

impl Pinned for QueueLink {}

impl<C> Handle<Transmit<Bytes, Peer>, C> for QueueLink {
    fn handle(
        &mut self,
        Transmit(frame): Transmit<Bytes, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Refused>, Infallible>> + Send {
        let sent = match encoded(&frame) {
            Some(bytes) if self.online => {
                let _unread_when_nobody_listens = self.wire.send(bytes);
                Ok(())
            }
            Some(_) | None => Err(Refused),
        };
        ready(Ok(sent))
    }
}

/// Activations claimed across the cluster: the backend every silo's
/// directory reaches through its context. Whoever drives a directory's turn
/// lends it the backend for that turn, so there is one owner and no sharing.
#[derive(Default)]
struct Claims(Vec<(Fingerprint, Bytes, Peer)>);

/// The grain directory as one silo sees it: a pinned grain answering where
/// grains are activated, and claiming activations for its own silo.
#[derive(Default)]
struct Directory {
    /// Silos that may host a grain, at the interface version they run.
    advertised: Vec<(Fingerprint, Bytes, Peer, u16)>,
    me: Peer,
}

impl Directory {
    fn knows<I: GrainInterface>(self, key: &I::Key, peer: Peer) -> Self
    where
        Postcard: Encode<I::Key>,
    {
        self.knows_at::<I>(key, peer, I::VERSION)
    }

    fn knows_at<I: GrainInterface>(mut self, key: &I::Key, peer: Peer, version: u16) -> Self
    where
        Postcard: Encode<I::Key>,
    {
        let key = encoded(key).unwrap_or_default();
        self.advertised
            .push((Fingerprint::interface::<I>(), key, peer, version));
        self
    }

    fn of(me: Peer) -> Self {
        Self {
            me,
            ..Self::default()
        }
    }

    /// The silo to send to: one advertising at least the caller's version
    /// when there is one, any advertiser otherwise.
    fn find(&self, interface: Fingerprint, version: u16, key: &[u8]) -> Option<Peer> {
        let eligible = || {
            self.advertised
                .iter()
                .filter(move |(at, stored, _, _)| *at == interface && stored == key)
        };
        eligible()
            .find(|&&(_, _, _, at)| at >= version)
            .or_else(|| eligible().next())
            .map(|&(_, _, peer, _)| peer)
    }
}

impl Grain for Directory {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = Infallible;
}

impl Pinned for Directory {}

impl<C> LocalHandle<Locate<Bytes, Peer>, C> for Directory {
    fn handle(
        &mut self,
        locate: Locate<Bytes, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Peer>, Infallible>> {
        ready(Ok(self.find(locate.interface, locate.version, &locate.key)))
    }
}

impl LocalHandle<Claim<Bytes, Peer>, Claims> for Directory {
    fn handle(
        &mut self,
        claim: Claim<Bytes, Peer>,
        Claims(claims): &mut Claims,
    ) -> impl Future<Output = Result<Result<(), Claimed<Peer>>, Infallible>> {
        let held = claims
            .iter()
            .find(|(at, key, _)| *at == claim.interface && *key == claim.key);
        let outcome = match held {
            Some(&(_, _, holder)) if holder != self.me => Err(Claimed(holder)),
            Some(_) => Ok(()),
            None => {
                claims.push((claim.interface, claim.key, self.me));
                Ok(())
            }
        };
        ready(Ok(outcome))
    }
}

impl LocalHandle<Release<Bytes>, Claims> for Directory {
    fn handle(
        &mut self,
        release: Release<Bytes>,
        Claims(claims): &mut Claims,
    ) -> impl Future<Output = Result<(), Infallible>> {
        claims.retain(|(at, key, holder)| {
            !(*at == release.interface && *key == release.key && *holder == self.me)
        });
        ready(Ok(()))
    }
}

/// The pinned grains a silo's runtime routes through: its links, by peer,
/// and its directory.
struct SiloCx {
    links: Vec<(Peer, QueueLink)>,
    directory: Directory,
}

impl SiloCx {
    fn new(directory: Directory) -> Self {
        Self {
            links: Vec::new(),
            directory,
        }
    }

    fn link(mut self, peer: Peer, wire: &Wire) -> Self {
        self.links.push((peer, QueueLink::to(wire)));
        self
    }

    fn link_mut(&mut self, peer: Peer) -> Option<&mut QueueLink> {
        self.links
            .iter_mut()
            .find(|(to, _)| *to == peer)
            .map(|(_, link)| link)
    }

    /// Locate the target of `frame` and hand the frame to the link there.
    async fn route(&mut self, frame: Frame<Bytes, Peer>) -> Result<(), Refused> {
        let Header {
            interface, version, ..
        } = frame.header;
        let Ok(Some(peer)) = LocalHandle::handle(
            &mut self.directory,
            Locate::new(interface, version, frame.key.clone()),
            &mut (),
        )
        .await
        else {
            return Err(Refused);
        };
        let link = self.link_mut(peer).ok_or(Refused)?;
        let Ok(sent) = Handle::handle(link, Transmit(frame), &mut ()).await;
        sent
    }
}

impl LocalOnSilo<LinkApi<Bytes, Peer>, Transmit<Bytes, Peer>> for SiloCx {
    async fn call_local(
        &mut self,
        peer: &Peer,
        msg: Transmit<Bytes, Peer>,
    ) -> Result<Result<(), Refused>, NoReply> {
        let Some(link) = self.link_mut(*peer) else {
            return Ok(Err(Refused));
        };
        let Ok(sent) = Handle::handle(link, msg, &mut ()).await;
        Ok(sent)
    }
}

impl LocalOnSilo<DirectoryApi<Bytes, Peer>, Locate<Bytes, Peer>> for SiloCx {
    async fn call_local(
        &mut self,
        (): &(),
        msg: Locate<Bytes, Peer>,
    ) -> Result<Option<Peer>, NoReply> {
        let Ok(found) = LocalHandle::handle(&mut self.directory, msg, &mut ()).await;
        Ok(found)
    }
}

/// Encode message `msg` to grain `key` of `I`, borrowing it so the caller
/// keeps it.
fn encode_frame<I: GrainInterface, M: Message>(
    kind: Kind,
    key: &I::Key,
    msg: &M,
    continuation: Option<Continuation<Bytes>>,
) -> Option<Frame<Bytes, Peer>>
where
    Postcard: Encode<I::Key> + Encode<M>,
{
    Some(Frame {
        header: Header {
            interface: Fingerprint::interface::<I>(),
            version: I::VERSION,
            message: Fingerprint::message::<M>(),
            kind,
            ttl: M::TTL,
            hops: 0,
            trace: None,
        },
        key: encoded(key)?,
        payload: encoded(msg)?,
        continuation,
        peer: None,
    })
}

/// Route `msg` and give it back if no link takes it.
async fn route<I: GrainInterface, M: Message>(
    silo: &mut SiloCx,
    to: &GrainId<I>,
    msg: M,
    continuation: Option<Continuation<Bytes>>,
) -> Result<(), Undelivered<M>>
where
    Postcard: Encode<I::Key> + Encode<M>,
{
    let Some(frame) = encode_frame::<I, M>(Kind::Send, to.key(), &msg, continuation) else {
        return Err(Undelivered::new(msg));
    };
    silo.route(frame)
        .await
        .map_err(|Refused| Undelivered::new(msg))
}

/// Where the reply to one call goes: the caller's own reply channel.
type ReplyTo = (u64, Sender<Frame<Bytes, Peer>>);

/// The caller's end of a silo's awaited calls: it registers each call's
/// correlation and reply channel with the router.
type Calls = Sender<ReplyTo>;

/// The router's end of the calls made from this silo: it owns the table of
/// awaited calls, and files each reply frame to the channel registered for
/// its correlation.
struct Awaiting {
    calls: Receiver<ReplyTo>,
    waiting: Vec<ReplyTo>,
}

impl Default for Awaiting {
    fn default() -> Self {
        awaiting().1
    }
}

/// A silo's awaited calls: callers register on the sender, the router files.
fn awaiting() -> (Calls, Awaiting) {
    let (calls, registered) = channel();
    let awaiting = Awaiting {
        calls: registered,
        waiting: Vec::new(),
    };
    (calls, awaiting)
}

impl Awaiting {
    fn file(&mut self, frame: Frame<Bytes, Peer>) {
        let (Kind::Reply(correlation) | Kind::NoReply(correlation)) = frame.header.kind else {
            return;
        };
        self.waiting.extend(self.calls.try_iter());
        let Some(at) = self.waiting.iter().position(|(id, _)| *id == correlation) else {
            return;
        };
        let (_, reply_to) = self.waiting.swap_remove(at);
        let _caller_gave_up = reply_to.send(frame);
    }
}

/// What the sender of an incoming request expects back.
enum Answer {
    /// A one-way message: nothing.
    Nothing,
    /// A call awaited at `peer` under `correlation`.
    Await {
        peer: Peer,
        correlation: u64,
        header: Header,
    },
    /// A call whose outcome goes to another grain.
    Continue(Continuation<Bytes>),
}

impl Answer {
    fn of(from: Peer, frame: &Frame<Bytes, Peer>) -> Self {
        match (&frame.continuation, frame.header.kind) {
            (Some(continuation), Kind::Send) => Self::Continue(continuation.clone()),
            (_, Kind::Call(correlation)) => Self::Await {
                peer: from,
                correlation,
                header: frame.header,
            },
            (
                _,
                Kind::Send
                | Kind::Reply(_)
                | Kind::NoReply(_)
                | Kind::Outcome
                | Kind::NoOutcome
                | Kind::Delivery
                | Kind::Moved,
            ) => Self::Nothing,
        }
    }
}

/// Send the answer to an incoming request: `reply` is the encoded reply,
/// `None` when the turn failed or the request could not be decoded.
async fn send_answer<C>(cx: &mut C, answer: Answer, reply: Option<Bytes>)
where
    C: LocalOnSilo<LinkApi<Bytes, Peer>, Transmit<Bytes, Peer>>
        + LocalOnSilo<DirectoryApi<Bytes, Peer>, Locate<Bytes, Peer>>,
{
    let (peer, frame) = match answer {
        Answer::Nothing => return,
        Answer::Await {
            peer,
            correlation,
            header,
        } => {
            let (kind, payload) = match reply {
                Some(reply) => (Kind::Reply(correlation), reply),
                None => (Kind::NoReply(correlation), Vec::new()),
            };
            let frame = Frame {
                header: Header { kind, ..header },
                key: Vec::new(),
                payload,
                continuation: None,
                peer: None,
            };
            (peer, frame)
        }
        Answer::Continue(to) => {
            let locate = Locate::new(to.interface, to.version, to.key.clone());
            let Ok(Some(peer)) = cx.call_local(&(), locate).await else {
                return;
            };
            let (kind, payload) = match reply {
                Some(reply) => (Kind::Outcome, reply),
                None => (Kind::NoOutcome, Vec::new()),
            };
            let header = Header {
                interface: to.interface,
                version: to.version,
                message: to.message,
                kind,
                ttl: None,
                hops: 0,
                trace: None,
            };
            let frame = Frame {
                header,
                key: to.key.clone(),
                payload,
                continuation: Some(to),
                peer: None,
            };
            (peer, frame)
        }
    };
    let _refused_or_sent = cx.call_local(&peer, Transmit(frame)).await;
}

/// A request decoded by the router, waiting for its target's next turn.
struct Inbound<I: GrainInterface> {
    target: GrainId<I>,
    request: I::Request,
    answer: Answer,
}

/// The silo's router: a pinned grain implementing `IngressApi`. Links hand
/// it every frame they read. It decodes requests and outcomes for interface
/// `I` into an inbox and returns, leaving the work to the target's own
/// turn; it files replies for the calls this silo awaits; and it answers
/// requests it cannot decode, so callers are not left waiting.
struct Router<I: GrainInterface> {
    inbox: VecDeque<Inbound<I>>,
    awaiting: Awaiting,
}

impl<I: GrainInterface> Router<I> {
    fn new(awaiting: Awaiting) -> Self {
        Self {
            inbox: VecDeque::new(),
            awaiting,
        }
    }

    fn decode(frame: &Frame<Bytes, Peer>) -> Option<(GrainId<I>, I::Request)>
    where
        I: DecodeRequest<Postcard>,
        Postcard: Decode<I::Key>,
    {
        if frame.header.interface != Fingerprint::interface::<I>() {
            return None;
        }
        let key = Postcard.decode(&frame.key).ok()?;
        let message = frame.header.message;
        let request = match (frame.header.kind, &frame.continuation) {
            (Kind::Outcome, Some(to)) => {
                I::decode_outcome(&Postcard, message, &to.context, Some(&frame.payload))
            }
            (Kind::NoOutcome, Some(to)) => I::decode_outcome(&Postcard, message, &to.context, None),
            _ => I::decode_request(&Postcard, message, &frame.payload),
        };
        Some((GrainId::new(key), request.ok()?))
    }
}

impl<I: GrainInterface> Grain for Router<I> {
    type Interface = IngressApi<Bytes, Peer>;
    type Error = Infallible;
}

impl<I: GrainInterface> Pinned for Router<I> {}

impl<I, C> LocalHandle<Receive<Bytes, Peer>, C> for Router<I>
where
    I: DecodeRequest<Postcard>,
    Postcard: Decode<I::Key>,
    C: LocalOnSilo<LinkApi<Bytes, Peer>, Transmit<Bytes, Peer>>
        + LocalOnSilo<DirectoryApi<Bytes, Peer>, Locate<Bytes, Peer>>,
{
    async fn handle(
        &mut self,
        Receive { from, frame }: Receive<Bytes, Peer>,
        cx: &mut C,
    ) -> Result<(), Infallible> {
        if matches!(frame.header.kind, Kind::Reply(_) | Kind::NoReply(_)) {
            self.awaiting.file(frame);
            return Ok(());
        }
        let answer = Answer::of(from, &frame);
        match Self::decode(&frame) {
            Some((target, request)) => self.inbox.push_back(Inbound {
                target,
                request,
                answer,
            }),
            None => send_answer(cx, answer, None).await,
        }
        Ok(())
    }
}

/// A link's reader task decoding the next frame on `wire` and handing it to
/// its silo's router.
fn deliver<I>(router: &mut Router<I>, silo: &mut SiloCx, from: Peer, wire: &Wire)
where
    I: DecodeRequest<Postcard>,
    Postcard: Decode<I::Key>,
{
    let Some(frame) = wire.frame() else {
        return;
    };
    let Ok(()) = run(LocalHandle::handle(router, Receive { from, frame }, silo));
}

/// Runtime-side responder that encodes the reply for the wire.
#[derive(Default)]
struct WireResponder {
    reply: Option<Bytes>,
}

impl<M: Message<Reply: Serialize>> Respond<M> for WireResponder {
    fn respond(&mut self, reply: M::Reply) {
        self.reply = encoded(&reply);
    }
}

/// Context of an installation on a cloud silo: everything else is reached
/// through the directory and byte links.
struct InstallationCx {
    id: GrainId<InstallationApi>,
    silo: SiloCx,
}

impl InstallationCx {
    fn new(silo: SiloCx) -> Self {
        Self {
            id: GrainId::new(InstallationId(1)),
            silo,
        }
    }
}

impl Activation for InstallationCx {
    type Interface = InstallationApi;

    fn id(&self) -> &GrainId<InstallationApi> {
        &self.id
    }
}

impl Clock for InstallationCx {
    type Instant = Timestamp;

    fn now(&self) -> Timestamp {
        Timestamp(Duration::from_mins(29_425_000))
    }
}

/// Any message to a device crosses a link, provided the codec can encode it:
/// a silo whose codec cannot, cannot host grains that send it.
impl<M> Messenger<DeviceApi, M> for InstallationCx
where
    DeviceApi: Accepts<M>,
    M: Message + Serialize + Send + Sync,
{
    async fn send(&mut self, to: &GrainId<DeviceApi>, msg: M) -> Result<(), Undelivered<M>> {
        route(&mut self.silo, to, msg, None).await
    }
}

/// Dead letters cross a link too, now that `Publish` is encodable.
impl<M> Messenger<TopicApi<DeadLetters>, M> for InstallationCx
where
    TopicApi<DeadLetters>: Accepts<M>,
    M: Message + Serialize + Send + Sync,
{
    async fn send(
        &mut self,
        to: &GrainId<TopicApi<DeadLetters>>,
        msg: M,
    ) -> Result<(), Undelivered<M>> {
        route(&mut self.silo, to, msg, None).await
    }
}

/// A call to a device whose outcome is delivered later to another grain:
/// the frame names that grain, the outcome message and the caller's context.
impl<M, J, R> CallInto<DeviceApi, M, J, R> for InstallationCx
where
    DeviceApi: Accepts<M>,
    M: Message + Serialize + Send + Sync,
    J: Receives<R> + GrainInterface<Placement: Remote, Key: Serialize + Sync>,
    R: Outcome<M, Context: Serialize + Send>,
{
    async fn call_into(
        &mut self,
        to: &GrainId<DeviceApi>,
        msg: M,
        reply_to: &GrainId<J>,
        context: R::Context,
    ) -> Result<(), Undelivered<M>> {
        let (Some(key), Some(context)) = (encoded(reply_to.key()), encoded(&context)) else {
            return Err(Undelivered::new(msg));
        };
        let continuation = Continuation {
            interface: Fingerprint::interface::<J>(),
            version: J::VERSION,
            key,
            message: Fingerprint::message::<R>(),
            context,
        };
        route(&mut self.silo, to, msg, Some(continuation)).await
    }
}

/// The cloud: devices on `edge-9`, dead letters on `topics`.
fn cloud_silo(to_edge: &Wire, to_topics: &Wire) -> SiloCx {
    let directory = Directory::default()
        .knows::<DeviceApi>(&DeviceId(9), Peer::Edge9)
        .knows::<TopicApi<DeadLetters>>(&DeviceId(9), Peer::Topics);
    SiloCx::new(directory)
        .link(Peer::Edge9, to_edge)
        .link(Peer::Topics, to_topics)
}

/// The edge of device 9: installations on `cloud`.
fn edge_silo(to_cloud: &Wire) -> SiloCx {
    let directory = Directory::default().knows::<InstallationApi>(&InstallationId(1), Peer::Cloud);
    SiloCx::new(directory).link(Peer::Cloud, to_cloud)
}

fn set_device_power(device: u64, power: Power) -> InstallationRequest {
    SetDevicePower {
        device: DeviceId(device),
        power,
    }
    .into()
}

/// Run one installation turn, discarding its reply.
fn installation_turn(
    installation: &mut Installation,
    cx: &mut InstallationCx,
    request: InstallationRequest,
) -> Result<(), InstallationError> {
    run(send_turn(
        installation,
        &mut 0,
        request,
        cx,
        &mut Replies::default(),
    ))
}

fn known_power(installation: &mut Installation, cx: &mut InstallationCx) -> Option<Power> {
    let mut replies = Replies::default();
    let get = GetDevicePower {
        device: DeviceId(9),
    };
    let asked = run(send_turn(installation, &mut 0, get, cx, &mut replies));
    asked
        .ok()
        .and(replies.last::<Option<Power>>().copied().flatten())
}

#[test]
fn a_command_is_located_crosses_the_byte_link_and_runs_on_the_edge() {
    let to_edge = Wire::default();
    let mut cloud = InstallationCx::new(cloud_silo(&to_edge, &Wire::default()));
    let mut installation = Installation::default();
    installation_turn(
        &mut installation,
        &mut cloud,
        set_device_power(9, Power::On),
    )
    .unwrap();

    let mut silo = SiloCx::new(Directory::default());
    let mut router = Router::<DeviceApi>::new(Awaiting::default());
    deliver(&mut router, &mut silo, Peer::Cloud, &to_edge);
    let inbound = router.inbox.pop_front().unwrap();
    let mut edge = EdgeCx::new(*inbound.target.key());
    let mut device = Device::default();
    run(local_turn(
        &mut device,
        &mut 0,
        inbound.request,
        &mut edge,
        &mut Replies::default(),
    ))
    .unwrap();

    assert!(matches!(inbound.answer, Answer::Nothing));
    assert_eq!(edge.unit(), Ok(Power::On));
}

#[test]
fn a_command_carries_its_time_to_live_across_the_link() {
    let to_edge = Wire::default();
    let mut cloud = InstallationCx::new(cloud_silo(&to_edge, &Wire::default()));
    let mut installation = Installation::default();

    installation_turn(
        &mut installation,
        &mut cloud,
        set_device_power(9, Power::On),
    )
    .unwrap();

    let frame = to_edge.frame().unwrap();
    assert_eq!(frame.header.ttl, Some(COMMAND_TTL));
    assert_eq!(SetPower::TTL, Some(COMMAND_TTL));
}

#[test]
fn a_device_no_silo_is_known_to_host_is_undelivered() {
    let mut cloud = InstallationCx::new(SiloCx::new(Directory::default()));
    let mut installation = Installation::default();

    let result = installation_turn(
        &mut installation,
        &mut cloud,
        set_device_power(9, Power::On),
    );

    assert_eq!(result, Err(InstallationError::DeadLetterLost));
}

#[test]
fn an_offline_device_yields_a_dead_letter_received_by_the_topic_silo() {
    let to_edge = Wire::default();
    let to_topics = Wire::default();
    let mut cloud = InstallationCx::new(cloud_silo(&to_edge, &to_topics));
    if let Some(link) = cloud.silo.link_mut(Peer::Edge9) {
        link.online = false;
    }
    let mut installation = Installation::default();

    let result = installation_turn(
        &mut installation,
        &mut cloud,
        set_device_power(9, Power::On),
    );
    let mut topics = SiloCx::new(Directory::default());
    let mut router = Router::<TopicApi<DeadLetters>>::new(Awaiting::default());
    deliver(&mut router, &mut topics, Peer::Cloud, &to_topics);

    assert_eq!(result, Err(InstallationError::DeviceUnreachable));
    assert!(to_edge.pop().is_none());
    let Publish(letter) = router.inbox.pop_front().unwrap().request;
    assert_eq!(letter.message, SetPower { power: Power::On });
    assert_eq!(letter.device, DeviceId(9));
}

#[test]
fn a_continuation_delivers_the_device_power_to_the_installation_later() {
    let to_edge = Wire::default();
    let to_cloud = Wire::default();
    let mut cloud = InstallationCx::new(cloud_silo(&to_edge, &Wire::default()));
    let mut installation = Installation::default();
    let refresh = RefreshPower {
        device: DeviceId(9),
    };
    installation_turn(&mut installation, &mut cloud, refresh.into()).unwrap();

    let mut edge = EdgeCx::new(DeviceId(9));
    let mut device = Device::default();
    run(local_turn(
        &mut device,
        &mut 0,
        DeviceRequest::from(SetPower { power: Power::On }),
        &mut edge,
        &mut Replies::default(),
    ))
    .unwrap();
    let mut edge_silo = edge_silo(&to_cloud);
    let mut edge_router = Router::<DeviceApi>::new(Awaiting::default());
    deliver(&mut edge_router, &mut edge_silo, Peer::Cloud, &to_edge);
    let inbound = edge_router.inbox.pop_front().unwrap();
    let mut responder = WireResponder::default();
    let reply = run(local_turn(
        &mut device,
        &mut 0,
        inbound.request,
        &mut edge,
        &mut responder,
    ))
    .ok()
    .and(responder.reply);
    run(send_answer(&mut edge_silo, inbound.answer, reply));

    let mut cloud_router = Router::<InstallationApi>::new(Awaiting::default());
    deliver(&mut cloud_router, &mut cloud.silo, Peer::Edge9, &to_cloud);
    let reported = cloud_router.inbox.pop_front().unwrap();
    installation_turn(&mut installation, &mut cloud, reported.request).unwrap();

    assert_eq!(known_power(&mut installation, &mut cloud), Some(Power::On));
}

#[test]
fn a_failed_continuation_still_names_its_device() {
    let to_cloud = Wire::default();
    let mut cloud = InstallationCx::new(cloud_silo(&Wire::default(), &Wire::default()));
    let mut installation = Installation::default();
    installation_turn(
        &mut installation,
        &mut cloud,
        set_device_power(9, Power::On),
    )
    .unwrap();

    let continuation = Continuation {
        interface: Fingerprint::interface::<InstallationApi>(),
        version: InstallationApi::VERSION,
        key: encoded(&InstallationId(1)).unwrap(),
        message: Fingerprint::message::<PowerReported>(),
        context: encoded(&DeviceId(9)).unwrap(),
    };
    let unknown = Fingerprint::message::<PostPower>();
    let call = frame_to::<DeviceApi>(&DeviceId(9), unknown, Kind::Send, Some(continuation));
    let to_edge = Wire::default();
    to_edge.push(encoded(&call.unwrap()).unwrap());
    let mut edge_silo = edge_silo(&to_cloud);
    let mut edge_router = Router::<DeviceApi>::new(Awaiting::default());
    deliver(&mut edge_router, &mut edge_silo, Peer::Cloud, &to_edge);

    let mut cloud_router = Router::<InstallationApi>::new(Awaiting::default());
    deliver(&mut cloud_router, &mut cloud.silo, Peer::Edge9, &to_cloud);
    let failed = cloud_router.inbox.pop_front().unwrap();
    assert!(matches!(
        failed.request,
        InstallationRequest::PowerReported(PowerReported {
            device: DeviceId(9),
            power: Err(NoReply),
        })
    ));
    installation_turn(&mut installation, &mut cloud, failed.request).unwrap();
    assert_eq!(known_power(&mut installation, &mut cloud), None);
}

/// A frame to device grain `key` of `I` with an empty payload as message
/// `message`.
fn frame_to<I: GrainInterface>(
    key: &I::Key,
    message: Fingerprint,
    kind: Kind,
    continuation: Option<Continuation<Bytes>>,
) -> Option<Frame<Bytes, Peer>>
where
    Postcard: Encode<I::Key>,
{
    Some(Frame {
        header: Header {
            interface: Fingerprint::interface::<I>(),
            version: I::VERSION,
            message,
            kind,
            ttl: None,
            hops: 0,
            trace: None,
        },
        key: encoded(key)?,
        payload: encoded::<()>(&())?,
        continuation,
        peer: None,
    })
}

#[test]
fn the_router_answers_a_call_it_cannot_decode_with_no_reply() {
    let back = Wire::default();
    let mut silo = SiloCx::new(Directory::default()).link(Peer::Gateway, &back);
    let unknown = Fingerprint::message::<PostPower>();
    let call = frame_to::<DeviceApi>(&DeviceId(9), unknown, Kind::Call(7), None).unwrap();
    let to_edge = Wire::default();
    to_edge.push(encoded(&call).unwrap());
    let mut router = Router::<DeviceApi>::new(Awaiting::default());

    deliver(&mut router, &mut silo, Peer::Gateway, &to_edge);

    assert!(router.inbox.is_empty());
    assert_eq!(back.frame().unwrap().header.kind, Kind::NoReply(7));
}

#[test]
fn the_router_drops_one_way_frames_for_other_interfaces_and_unknown_messages() {
    let to_edge = Wire::default();
    let set_power = Fingerprint::message::<SetPower>();
    let elsewhere = frame_to::<InstallationApi>(&InstallationId(1), set_power, Kind::Send, None);
    let unknown = Fingerprint::message::<PostPower>();
    let garbled = frame_to::<DeviceApi>(&DeviceId(9), unknown, Kind::Send, None);
    to_edge.push(encoded(&elsewhere.unwrap()).unwrap());
    to_edge.push(encoded(&garbled.unwrap()).unwrap());
    let mut silo = SiloCx::new(Directory::default());
    let mut router = Router::<DeviceApi>::new(Awaiting::default());

    deliver(&mut router, &mut silo, Peer::Cloud, &to_edge);
    deliver(&mut router, &mut silo, Peer::Cloud, &to_edge);

    assert!(router.inbox.is_empty());
}

/// A reply slot at the caller, filled when the router files the reply.
struct PendingReply<T> {
    frame: Receiver<Frame<Bytes, Peer>>,
    reply: PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned> Future for PendingReply<T> {
    type Output = Result<T, NoReply>;

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        match self.frame.try_recv() {
            Err(TryRecvError::Empty) => Poll::Pending,
            Err(TryRecvError::Disconnected) => Poll::Ready(Err(NoReply)),
            Ok(frame) => Poll::Ready(match frame.header.kind {
                Kind::Reply(_) => Postcard.decode(&frame.payload).map_err(|_| NoReply),
                Kind::Send
                | Kind::Call(_)
                | Kind::NoReply(_)
                | Kind::Outcome
                | Kind::NoOutcome
                | Kind::Delivery
                | Kind::Moved => Err(NoReply),
            }),
        }
    }
}

/// Context of a grain on a gateway silo calling installations through a
/// byte link.
struct GatewayCx {
    installations: QueueLink,
    calls: Calls,
    next: u64,
}

impl<M> Caller<InstallationApi, M> for GatewayCx
where
    InstallationApi: Accepts<M>,
    M: Message<Reply: DeserializeOwned + Send> + Serialize + Send + Sync,
{
    type Pending = PendingReply<M::Reply>;

    async fn call(
        &mut self,
        to: &GrainId<InstallationApi>,
        msg: M,
    ) -> Result<Self::Pending, Undelivered<M>> {
        self.next += 1;
        let kind = Kind::Call(self.next);
        let Some(frame) = encode_frame::<InstallationApi, M>(kind, to.key(), &msg, None) else {
            return Err(Undelivered::new(msg));
        };
        let (reply_to, reply) = channel();
        if self.calls.send((self.next, reply_to)).is_err() {
            return Err(Undelivered::new(msg));
        }
        let Ok(Ok(())) = Handle::handle(&mut self.installations, Transmit(frame), &mut ()).await
        else {
            return Err(Undelivered::new(msg));
        };
        Ok(PendingReply {
            frame: reply,
            reply: PhantomData,
        })
    }
}

#[test]
fn a_call_reply_travels_back_through_both_routers() {
    let to_cloud = Wire::default();
    let to_gateway = Wire::default();
    let (calls, gateway_awaiting) = awaiting();
    let mut gateway = GatewayCx {
        installations: QueueLink::to(&to_cloud),
        calls,
        next: 0,
    };
    let mut cloud = InstallationCx::new(SiloCx::new(Directory::default()));
    let mut installation = Installation::default();
    let reported = PowerReported::from((DeviceId(9), Ok(Some(Power::Off))));
    installation_turn(&mut installation, &mut cloud, reported.into()).unwrap();

    let query = GetDevicePower {
        device: DeviceId(9),
    };
    let pending = run(gateway.call(&GrainId::new(InstallationId(1)), query)).unwrap();

    let mut cloud_silo = SiloCx::new(Directory::default()).link(Peer::Gateway, &to_gateway);
    let mut cloud_router = Router::<InstallationApi>::new(Awaiting::default());
    deliver(&mut cloud_router, &mut cloud_silo, Peer::Gateway, &to_cloud);
    let inbound = cloud_router.inbox.pop_front().unwrap();
    let mut responder = WireResponder::default();
    let reply = run(send_turn(
        &mut installation,
        &mut 0,
        inbound.request,
        &mut cloud,
        &mut responder,
    ))
    .ok()
    .and(responder.reply);
    run(send_answer(&mut cloud_silo, inbound.answer, reply));

    let mut gateway_silo = SiloCx::new(Directory::default());
    let mut gateway_router = Router::<GatewayApi>::new(gateway_awaiting);
    deliver(
        &mut gateway_router,
        &mut gateway_silo,
        Peer::Cloud,
        &to_gateway,
    );

    assert_eq!(run(pending), Ok(Some(Power::Off)));
}

/// A test-only interface with a message that cannot leave the process.
#[derive(Debug)]
enum ShardApi {}

impl GrainInterface for ShardApi {
    const NAME: &'static str = "test.shard";
    const VERSION: u16 = 1;
    type Key = u8;
    type Request = Handoff;
    type Placement = Anywhere;
}

/// Hands an in-process resource to another grain: neither `Send` nor
/// encodable.
#[derive(Debug, Message)]
#[message(name = "test.shard.handoff", reply = ())]
struct Handoff(Rc<()>);

impl Accepts<Handoff> for ShardApi {}

/// A context delivering to grains in the same process: it moves the typed
/// request and asks nothing of a codec.
struct InProcessCx<I: GrainInterface> {
    mailbox: VecDeque<I::Request>,
}

impl<I, M> LocalMessenger<I, M> for InProcessCx<I>
where
    I: Accepts<M> + GrainInterface<Placement: Remote>,
    M: Message,
{
    fn send(&mut self, _: &GrainId<I>, msg: M) -> impl Future<Output = Result<(), Undelivered<M>>> {
        self.mailbox.push_back(msg.into());
        ready(Ok(()))
    }
}

#[test]
fn in_process_delivery_moves_messages_that_are_neither_send_nor_encodable() {
    let resource = Rc::new(());
    let mut cx = InProcessCx::<ShardApi> {
        mailbox: VecDeque::new(),
    };

    run(cx.send(&GrainId::new(1), Handoff(Rc::clone(&resource)))).unwrap();

    let Some(Handoff(moved)) = cx.mailbox.pop_front() else {
        unreachable!("the message was just queued");
    };
    assert!(Rc::ptr_eq(&moved, &resource));
}

/// An in-process `call_into`: it runs the device's query directly and builds
/// the outcome message with `From`, with no codec at all.
struct InProcessCallCx {
    device: Device,
    installations: VecDeque<InstallationRequest>,
}

impl<R> LocalCallInto<DeviceApi, GetPower, InstallationApi, R> for InProcessCallCx
where
    R: Outcome<GetPower>,
    InstallationApi: Receives<R>,
{
    async fn call_into(
        &mut self,
        _: &GrainId<DeviceApi>,
        msg: GetPower,
        _: &GrainId<InstallationApi>,
        context: R::Context,
    ) -> Result<(), Undelivered<GetPower>> {
        let outcome = LocalQuery::query(&self.device, msg, &mut ())
            .await
            .map_err(|_failed| NoReply);
        self.installations
            .push_back(R::from((context, outcome)).into());
        Ok(())
    }
}

#[test]
fn an_in_process_continuation_builds_its_outcome_without_a_codec() {
    let mut edge = EdgeCx::new(DeviceId(9));
    let mut device = Device::default();
    run(local_turn(
        &mut device,
        &mut 0,
        DeviceRequest::from(SetPower { power: Power::On }),
        &mut edge,
        &mut Replies::default(),
    ))
    .unwrap();
    let mut cx = InProcessCallCx {
        device,
        installations: VecDeque::new(),
    };

    run(LocalCallInto::<_, _, _, PowerReported>::call_into(
        &mut cx,
        &GrainId::new(DeviceId(9)),
        GetPower,
        &GrainId::new(InstallationId(1)),
        DeviceId(9),
    ))
    .unwrap();

    assert!(matches!(
        cx.installations.pop_front(),
        Some(InstallationRequest::PowerReported(PowerReported {
            device: DeviceId(9),
            power: Ok(Some(Power::On)),
        }))
    ));
}

#[test]
fn fingerprints_tell_generic_interfaces_apart() {
    assert_ne!(
        Fingerprint::interface::<TimerApi<DeviceApi>>(),
        Fingerprint::interface::<TimerApi<InstallationApi>>()
    );
}

#[test]
fn a_second_silo_cannot_claim_an_activation_until_it_is_released() {
    let mut claims = Claims::default();
    let mut cloud_a = Directory::of(Peer::CloudA);
    let mut cloud_b = Directory::of(Peer::CloudB);
    let interface = Fingerprint::interface::<InstallationApi>();
    let key = encoded(&InstallationId(1)).unwrap();
    let claim = |directory: &mut Directory, claims: &mut Claims| {
        let Ok(outcome) = run(LocalHandle::handle(
            directory,
            Claim::new(interface, key.clone()),
            claims,
        ));
        outcome
    };

    assert_eq!(claim(&mut cloud_a, &mut claims), Ok(()));
    assert_eq!(claim(&mut cloud_b, &mut claims), Err(Claimed(Peer::CloudA)));
    let release = Release {
        interface,
        key: key.clone(),
    };
    let Ok(()) = run(LocalHandle::handle(&mut cloud_a, release, &mut claims));
    assert_eq!(claim(&mut cloud_b, &mut claims), Ok(()));
}

#[test]
fn locate_prefers_a_silo_at_or_above_the_callers_version() {
    let mut directory = Directory::default()
        .knows_at::<InstallationApi>(&InstallationId(1), Peer::V1, 1)
        .knows_at::<InstallationApi>(&InstallationId(1), Peer::V2, 2);
    let mut locate = |version| {
        let key = encoded(&InstallationId(1)).unwrap();
        let interface = Fingerprint::interface::<InstallationApi>();
        let Ok(peer) = run(LocalHandle::handle(
            &mut directory,
            Locate::new(interface, version, key),
            &mut (),
        ));
        peer
    };

    assert_eq!(locate(2), Some(Peer::V2));
    assert_eq!(
        locate(3),
        Some(Peer::V1),
        "with no newer silo, an older one still serves the messages it knows"
    );
}

/// A test-only operator console that watches dead letters.
#[derive(Debug)]
enum OperatorApi {}

impl GrainInterface for OperatorApi {
    const NAME: &'static str = "test.operator";
    const VERSION: u16 = 1;
    type Key = u8;
    type Request = LetterReceived;
    type Placement = Anywhere;
}

/// A dead letter, delivered with the shift the console subscribed for.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "test.operator.letter_received", reply = ())]
struct LetterReceived {
    shift: u8,
    letter: DeviceDisconnected,
}

impl Accepts<LetterReceived> for OperatorApi {}

impl Delivery<DeadLetters> for LetterReceived {
    type Context = u8;
}

impl From<(u8, DeviceDisconnected)> for LetterReceived {
    fn from((shift, letter): (u8, DeviceDisconnected)) -> Self {
        Self { shift, letter }
    }
}

impl DecodeRequest<Postcard> for OperatorApi {
    fn decode_request(
        codec: &Postcard,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<LetterReceived, DecodeError<postcard::Error>> {
        if message != Fingerprint::message::<LetterReceived>() {
            return Err(DecodeError::UnknownMessage);
        }
        codec.decode(payload).map_err(DecodeError::Codec)
    }
}

/// Builds the frame carrying an item to one subscriber.
type Deliver = Box<dyn Fn(&DeviceDisconnected) -> Frame<Bytes, Peer>>;

/// One subscriber of [`DeadLetterTopic`].
struct Subscription {
    stream: DeviceId,
    interface: Fingerprint,
    key: Bytes,
    deliver: Deliver,
}

/// The dead-letter topic's backend, also standing in for the subscribing
/// grain's context: it keeps one subscription per stream and subscriber, and
/// sends each its own message when an item is published.
#[derive(Default)]
struct DeadLetterTopic {
    subscriptions: Vec<Subscription>,
}

impl DeadLetterTopic {
    fn publish(&self, stream: DeviceId, item: &DeviceDisconnected, wire: &Wire) {
        for subscription in self.subscriptions.iter().filter(|at| at.stream == stream) {
            wire.push(encoded(&(subscription.deliver)(item)).unwrap_or_default());
        }
    }

    fn forget(&mut self, stream: DeviceId, interface: Fingerprint, key: &[u8]) {
        self.subscriptions
            .retain(|at| !(at.stream == stream && at.interface == interface && at.key == key));
    }
}

impl<J, R> LocalSubscriptions<DeadLetters, J, R> for DeadLetterTopic
where
    J: Accepts<R> + GrainInterface<Placement: Remote, Key: Serialize>,
    R: Delivery<DeadLetters> + Serialize,
{
    fn subscribe(
        &mut self,
        stream: &DeviceId,
        subscriber: &GrainId<J>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<R::Context>>> {
        let Some(key) = encoded(subscriber.key()) else {
            return ready(Err(Undelivered::new(context)));
        };
        let interface = Fingerprint::interface::<J>();
        self.forget(*stream, interface, &key);
        let to = key.clone();
        self.subscriptions.push(Subscription {
            stream: *stream,
            interface,
            key,
            deliver: Box::new(move |item| Frame {
                header: Header {
                    interface,
                    version: J::VERSION,
                    message: Fingerprint::message::<R>(),
                    kind: Kind::Send,
                    ttl: None,
                    hops: 0,
                    trace: None,
                },
                key: to.clone(),
                payload: encoded(&R::from((context.clone(), *item))).unwrap_or_default(),
                continuation: None,
                peer: None,
            }),
        });
        ready(Ok(()))
    }

    fn unsubscribe(
        &mut self,
        stream: &DeviceId,
        subscriber: &GrainId<J>,
    ) -> impl Future<Output = Result<(), Undelivered<()>>> {
        ready(match encoded(subscriber.key()) {
            Some(key) => {
                self.forget(*stream, Fingerprint::interface::<J>(), &key);
                Ok(())
            }
            None => Err(Undelivered::new(())),
        })
    }
}

fn a_dead_letter() -> DeviceDisconnected {
    DeviceDisconnected {
        installation: InstallationId(1),
        device: DeviceId(9),
        message: SetPower { power: Power::On },
        at: Timestamp(Duration::from_secs(1)),
    }
}

#[test]
fn a_dead_letter_reaches_a_subscribed_operator_as_its_own_message() {
    let mut topic = DeadLetterTopic::default();
    let console = GrainId::<OperatorApi>::new(1);
    run(
        LocalSubscriptions::<DeadLetters, _, LetterReceived>::subscribe(
            &mut topic,
            &DeviceId(9),
            &console,
            7,
        ),
    )
    .unwrap();
    let to_operator = Wire::default();

    topic.publish(DeviceId(9), &a_dead_letter(), &to_operator);
    topic.publish(DeviceId(8), &a_dead_letter(), &to_operator);

    let mut router = Router::<OperatorApi>::new(Awaiting::default());
    let mut silo = SiloCx::new(Directory::default());
    deliver(&mut router, &mut silo, Peer::Topics, &to_operator);
    let inbound = router.inbox.pop_front().unwrap();
    assert_eq!(inbound.target, console);
    let expected = LetterReceived {
        shift: 7,
        letter: a_dead_letter(),
    };
    assert_eq!(inbound.request, expected);
    assert!(matches!(inbound.answer, Answer::Nothing));
    assert!(to_operator.pop().is_none(), "nobody watches device 8");
}

#[test]
fn an_unsubscribed_operator_receives_nothing() {
    let mut topic = DeadLetterTopic::default();
    let console = GrainId::<OperatorApi>::new(1);
    run(
        LocalSubscriptions::<DeadLetters, _, LetterReceived>::subscribe(
            &mut topic,
            &DeviceId(9),
            &console,
            7,
        ),
    )
    .unwrap();
    run(
        LocalSubscriptions::<DeadLetters, _, LetterReceived>::unsubscribe(
            &mut topic,
            &DeviceId(9),
            &console,
        ),
    )
    .unwrap();
    let to_operator = Wire::default();

    topic.publish(DeviceId(9), &a_dead_letter(), &to_operator);

    assert!(to_operator.pop().is_none());
}

/// A device's context registering reminders on itself: it encodes each
/// message with the silo's codec into the `Register` its reminder grain
/// stores.
struct ReminderCx {
    id: GrainId<DeviceApi>,
    reminders: Vec<(ReminderName, Register<Bytes>)>,
}

impl Activation for ReminderCx {
    type Interface = DeviceApi;

    fn id(&self) -> &GrainId<DeviceApi> {
        &self.id
    }
}

impl<M> LocalRemind<M> for ReminderCx
where
    DeviceApi: Accepts<M>,
    M: Message + Serialize,
{
    fn remind(
        &mut self,
        name: ReminderName,
        schedule: Schedule,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> {
        let Some(payload) = encoded(&msg) else {
            return ready(Err(Undelivered::new(msg)));
        };
        self.reminders.retain(|(at, _)| *at != name);
        let register = Register {
            schedule,
            message: Fingerprint::message::<M>(),
            payload,
        };
        self.reminders.push((name, register));
        ready(Ok(()))
    }
}

impl LocalForget for ReminderCx {
    fn forget(&mut self, name: ReminderName) -> impl Future<Output = Result<(), Undelivered<()>>> {
        self.reminders.retain(|(at, _)| *at != name);
        ready(Ok(()))
    }
}

impl<G> LocalSetReminder<G> for ReminderCx
where
    G: Interfaces<Interface = DeviceApi, Implements: EncodeMail<Postcard>>,
{
    fn remind<M, N>(
        &mut self,
        name: ReminderName,
        schedule: Schedule,
        msg: M,
    ) -> impl Future<Output = Result<(), NoReply>>
    where
        G::Implements: Pick<M, N>,
        G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
    {
        let mut buf = [0; 512];
        let mail = G::mail(msg);
        let Some((message, Ok(len))) = G::Implements::encode_mail(&Postcard, &mail, &mut buf)
        else {
            return ready(Err(NoReply));
        };
        self.reminders.retain(|(at, _)| *at != name);
        let register = Register {
            schedule,
            message,
            payload: buf[..len].to_vec(),
        };
        self.reminders.push((name, register));
        ready(Ok(()))
    }
}

const WAKE: ReminderName = ReminderName::new("wake");

#[test]
fn a_stored_reminder_fires_as_the_message_it_was_registered_with() {
    let mut cx = ReminderCx {
        id: GrainId::new(DeviceId(9)),
        reminders: Vec::new(),
    };
    let hourly = Schedule::Every(Duration::from_secs(3600));
    let on = SetPower { power: Power::On };
    run(LocalRemind::<SetPower>::remind(&mut cx, WAKE, hourly, on)).unwrap();

    // After a restart, the reminder grain fires what it stored.
    let (_, stored) = cx.reminders.first().unwrap();
    let fired = DeviceApi::decode_request(&Postcard, stored.message, &stored.payload).unwrap();
    assert!(matches!(fired, DeviceRequest::SetPower(fired) if fired == on));

    run(cx.forget(WAKE)).unwrap();
    assert_eq!(cx.reminders, []);
}

/// A device reminds itself of what only its timers send: the reminder
/// stores it by its wire name, and any silo hosting devices finds it again
/// in their mailbox.
#[test]
fn a_reminder_stores_what_only_the_device_takes() {
    let mut cx = ReminderCx {
        id: GrainId::new(DeviceId(9)),
        reminders: Vec::new(),
    };
    let daily = Schedule::Every(Duration::from_hours(24));
    run(LocalSetReminder::<Device>::remind(
        &mut cx,
        WAKE,
        daily,
        VerifyPower,
    ))
    .unwrap();

    let (_, stored) = cx.reminders.first().unwrap();
    assert_eq!(stored.message, Fingerprint::message::<VerifyPower>());
    let fired =
        <Device as Interfaces>::Implements::decode_mail(&Postcard, stored.message, &stored.payload);
    assert!(matches!(
        fired,
        Ok(Also::There(Also::There(Also::Here(
            DeviceTimersRequest::VerifyPower(VerifyPower)
        ))))
    ));
}
