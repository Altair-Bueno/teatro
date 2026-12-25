//! `#[interface]` and the dispatch it serves, used as grain authors do.

extern crate alloc;

use alloc::rc::Rc;
use core::future::Future;
use core::future::Ready;
use core::future::ready;
use core::marker::PhantomData;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use teatro::Activated;
use teatro::Activation;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Outcome;
use teatro::Persistence;
use teatro::Query;
use teatro::Refusal;
use teatro::Worker;
use teatro::runtime;
use teatro::runtime::Access;
use teatro::runtime::Acknowledgement;
use teatro::runtime::Also;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeMail;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Encode;
use teatro::runtime::EncodeMail as _;
use teatro::runtime::EncodeRequest as _;
use teatro::runtime::Fingerprint;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminder;
use teatro::system::SetReminderApi;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro_test::Local;
use teatro_test::Slot;
use teatro_test::Stage;

#[teatro::interface(
    name = "test.counter",
    version = 2,
    key = u8,
    placement = Anywhere,
    derive(Debug, PartialEq, Eq),
    mailbox(derive(Debug, PartialEq)),
)]
trait CounterApi {
    /// Add `n` to the count.
    fn add(n: u32) -> u32;
    #[query]
    #[message(ttl = Duration::from_secs(3))]
    fn get() -> u32;
    #[outcome(Get)]
    #[message(name = "test.counter.heard")]
    fn got(from: u8, count: Result<u32, CallError>);
    #[silo_only]
    fn poke();
}

impl Outcome<Get> for Got {
    type Context = u8;
}

impl From<(u8, Result<u32, CallError>)> for Got {
    fn from((from, count): (u8, Result<u32, CallError>)) -> Self {
        Self { from, count }
    }
}

type Request = <Counter as runtime::LocalDispatch<(), Slot>>::Mailbox;

/// `msg` in the mailbox of [`Counter`], as a request of its own interface.
fn mail(msg: impl Into<<CounterApi as GrainInterface>::Request>) -> Request {
    Also::Here(msg.into())
}

/// [`Activated`] in the mailbox of [`Counter`], from [`LifecycleApi`].
fn activated() -> Request {
    Also::There(Also::Here(runtime::activated()))
}

/// Numbers as one little-endian byte, and `Get` as nothing.
struct Bytes;

impl Codec for Bytes {
    type Error = ();
}

impl Decode<u8> for Bytes {
    fn decode(&self, bytes: &[u8]) -> Result<u8, ()> {
        match bytes {
            [byte] => Ok(*byte),
            _ => Err(()),
        }
    }
}

impl Decode<u32> for Bytes {
    fn decode(&self, bytes: &[u8]) -> Result<u32, ()> {
        Decode::<u8>::decode(self, bytes).map(u32::from)
    }
}

impl Decode<Add> for Bytes {
    fn decode(&self, bytes: &[u8]) -> Result<Add, ()> {
        Decode::<u32>::decode(self, bytes).map(|n| Add { n })
    }
}

impl Decode<Get> for Bytes {
    fn decode(&self, bytes: &[u8]) -> Result<Get, ()> {
        bytes.is_empty().then_some(Get).ok_or(())
    }
}

#[derive(Default, LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi)]
struct Counter {
    total: u32,
    activations: u32,
    pokes: u32,
    heard: Vec<Got>,
}

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl<C> LocalHandle<Add, C> for Counter {
    fn handle(&mut self, Add { n }: Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        let total = self.total.checked_add(n).ok_or(NoReply);
        if let Ok(total) = total {
            self.total = total;
        }
        ready(total)
    }
}

impl<C> LocalHandle<Got, C> for Counter {
    fn handle(&mut self, got: Got, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.heard.push(got);
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Poke, C> for Counter {
    fn handle(&mut self, Poke: Poke, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.pokes += 1;
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Activated, C> for Counter {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.activations += 1;
        ready(Ok(()))
    }
}

impl<C> LocalQuery<Get, C> for Counter {
    fn query(&self, Get: Get, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.total))
    }
}

#[test]
fn the_interface_has_its_name_and_version() {
    assert_eq!(CounterApi::NAME, "test.counter");
    assert_eq!(CounterApi::VERSION, 2);
}

#[test]
fn methods_become_messages_named_after_the_interface() {
    assert_eq!(Add::NAME, "test.counter.add");
    assert_eq!(Get::NAME, "test.counter.get");
    assert_eq!(Got::NAME, "test.counter.heard");
    assert_eq!(Add::TTL, None);
    assert_eq!(Get::TTL, Some(Duration::from_secs(3)));
}

#[test]
fn requests_are_decoded_by_fingerprint() {
    let decode = |message, payload| CounterApi::decode_request(&Bytes, message, payload);
    assert_eq!(
        decode(Fingerprint::message::<Add>(), &[5]),
        Ok(Add { n: 5 }.into())
    );
    assert_eq!(decode(Fingerprint::message::<Get>(), &[]), Ok(Get.into()));
    assert_eq!(
        decode(Fingerprint::message::<Add>(), &[]),
        Err(DecodeError::Codec(()))
    );
}

#[test]
fn silo_only_outcome_and_activated_messages_are_not_requests() {
    let decode = |message| CounterApi::decode_request(&Bytes, message, &[]);
    for message in [
        Fingerprint::message::<Poke>(),
        Fingerprint::message::<Got>(),
        Fingerprint::message::<Activated>(),
    ] {
        assert_eq!(decode(message), Err(DecodeError::UnknownMessage));
    }
}

#[test]
fn outcomes_are_decoded_from_their_context_and_reply() {
    let decode = |message, reply| CounterApi::decode_outcome(&Bytes, message, &[7], reply);
    let got = Fingerprint::message::<Got>();
    assert_eq!(
        decode(got, Ok(&[3])),
        Ok(Got {
            from: 7,
            count: Ok(3)
        }
        .into())
    );
    for error in [CallError::Refused(Refusal::Other), CallError::NoReply] {
        assert_eq!(
            decode(got, Err(error)),
            Ok(Got {
                from: 7,
                count: Err(error)
            }
            .into())
        );
    }
}

#[teatro::interface(
    name = "test.poller",
    version = 1,
    key = u8,
    placement = Anywhere,
    derive(Debug, PartialEq, Eq),
    mailbox(derive(Debug, PartialEq)),
)]
trait PollerApi {
    #[outcome(Asked, acknowledged)]
    fn answered(from: u8, handled: Result<Acknowledgement, CallError>);
}

struct Asked;

impl Message for Asked {
    const NAME: &'static str = "test.poller.asked";
    type Reply = Acknowledgement;
}

impl Outcome<Asked> for Answered {
    type Context = u8;
}

impl From<(u8, Result<Acknowledgement, CallError>)> for Answered {
    fn from((from, handled): (u8, Result<Acknowledgement, CallError>)) -> Self {
        Self { from, handled }
    }
}

#[test]
fn an_acknowledged_outcome_needs_no_codec_for_its_reply() {
    let answered = Fingerprint::message::<Answered>();
    let acknowledged = |ended: Acknowledgement| (Ok(ended.as_bytes()), Ok(ended));
    for (reply, handled) in [
        acknowledged(Acknowledgement::Handled),
        acknowledged(Acknowledgement::Failed),
        (Ok(&[3, 4, 5][..]), Err(CallError::NoReply)),
        (Ok(&[]), Err(CallError::NoReply)),
        (Err(CallError::NoReply), Err(CallError::NoReply)),
        (
            Err(CallError::Refused(Refusal::Other)),
            Err(CallError::Refused(Refusal::Other)),
        ),
    ] {
        assert_eq!(
            PollerApi::decode_outcome(&Bytes, answered, &[7], reply),
            Ok(Answered { from: 7, handled }.into())
        );
    }
}

impl Encode<u32> for Bytes {
    fn encode(&self, value: &u32, buf: &mut [u8]) -> Result<usize, ()> {
        let byte = u8::try_from(*value).map_err(drop)?;
        *buf.first_mut().ok_or(())? = byte;
        Ok(1)
    }
}

impl Encode<Add> for Bytes {
    fn encode(&self, value: &Add, buf: &mut [u8]) -> Result<usize, ()> {
        Encode::<u32>::encode(self, &value.n, buf)
    }
}

impl Encode<Get> for Bytes {
    fn encode(&self, Get: &Get, _: &mut [u8]) -> Result<usize, ()> {
        Ok(0)
    }
}

#[test]
fn requests_are_encoded_with_their_fingerprint() {
    let mut buf = [0; 4];
    let request = Add { n: 5 }.into();
    assert_eq!(
        CounterApi::encode_request(&Bytes, &request, &mut buf),
        Some((Fingerprint::message::<Add>(), Ok(1)))
    );
    assert_eq!(
        CounterApi::decode_request(&Bytes, Fingerprint::message::<Add>(), &buf[..1]),
        Ok(request)
    );
}

#[test]
fn silo_only_and_outcome_messages_are_not_encoded() {
    let got = Got {
        from: 1,
        count: Ok(2),
    };
    for request in [Poke.into(), got.into()] {
        assert_eq!(
            CounterApi::encode_request(&Bytes, &request, &mut [0; 4]),
            None
        );
    }
}

#[test]
fn messages_that_cross_silos_are_named() {
    let name = <CounterApi as DecodeRequest<Bytes>>::message_name;
    assert_eq!(name(Fingerprint::message::<Add>()), Some(Add::NAME));
    assert_eq!(name(Fingerprint::message::<Got>()), Some(Got::NAME));
    assert_eq!(name(Fingerprint::message::<Poke>()), None);
}

#[test]
fn queries_are_reads_and_the_rest_writes() {
    let access = <Counter as runtime::LocalDispatch<(), Slot>>::access;
    assert_eq!(access(&mail(Get)), Access::Read);
    assert_eq!(access(&mail(Add { n: 1 })), Access::Write);
    assert_eq!(access(&mail(Poke)), Access::Write);
    assert_eq!(access(&activated()), Access::Write);
}

#[test]
fn implementing_the_lifecycle_makes_activated_the_first_turn() {
    assert_eq!(
        <Counter as runtime::LocalDispatch<(), Slot>>::activated(),
        Some(activated())
    );
}

#[test]
fn write_turns_run_every_handler_and_reply() {
    let mut stage = Stage::<Counter>::new(1);
    stage.deliver(runtime::activated()).replies(()).run();
    stage.on(Add { n: 2 }).replies(2).run();
    stage.on(Add { n: 3 }).replies(5).run();
    stage.on(Get).replies(5).only_reads().run();
    let got = Got {
        from: 1,
        count: Ok(9),
    };
    stage.on(got).replies(()).run();
    stage.on(Poke).replies(()).run();

    let counter = stage.grain();
    assert_eq!((counter.activations, counter.pokes), (1, 1));
    assert_eq!(
        counter.heard,
        [Got {
            from: 1,
            count: Ok(9)
        }]
    );
}

#[test]
fn failed_handlers_send_no_reply() {
    let counter = Counter {
        total: u32::MAX,
        ..Counter::default()
    };
    Stage::with(counter, 1)
        .on(Add { n: 1 })
        .fails(NoReply)
        .run();
}

#[test]
fn read_turns_answer_queries_and_hand_writes_back() {
    let counter = Counter {
        total: 4,
        ..Counter::default()
    };
    let mut stage = Stage::with(counter, 1);
    stage.on(Get).replies(4).only_reads().run();
    stage.deliver(runtime::activated()).hands_back();
    stage.on(Add { n: 1 }).hands_back();
    assert_eq!(stage.grain().total, 4);
}

/// A grain for work-stealing executors.
#[derive(Default, Dispatch)]
struct Shared(u32);

impl Grain for Shared {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl<M: Message<Reply: Send>, C: Send> Handle<M, C> for Shared
where
    CounterApi: teatro::Receives<M>,
{
    fn handle(
        &mut self,
        _: M,
        _: &mut C,
    ) -> impl Future<Output = Result<M::Reply, NoReply>> + Send {
        ready(Err(NoReply))
    }
}

impl<C: Send> Query<Get, C> for Shared {
    fn query(&self, Get: Get, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(self.0))
    }
}

fn assert_send<T: Send>(value: T) -> T {
    value
}

#[test]
fn shared_turns_are_send() {
    Stage::with(Shared(6), 1)
        .on(Get)
        .replies(6)
        .only_reads()
        .run::<teatro_test::Shared>();
    Stage::with(Shared(6), 1)
        .on(Add { n: 1 })
        .hands_back::<teatro_test::Shared>();
}

trait Fruit: 'static {}

enum Apple {}

impl Fruit for Apple {}

/// Put one fruit of kind `F` in the basket.
#[derive(Message)]
#[message(name = "test.basket.put", reply = u32, bounds(F: Fruit))]
struct Put<F>(PhantomData<F>);

#[teatro::interface(name = "test.basket", version = 1, key = (), placement = Anywhere)]
trait BasketApi<F: Fruit> {
    #[accepts]
    fn add(_: Add);
    #[accepts]
    fn put(_: Put<F>);
}

/// Bound by its `Grain` impl only, as grains over a bus or a pin are.
#[derive(LocalDispatch)]
struct Basket<F>(u32, PhantomData<F>);

impl<F: Fruit> Grain for Basket<F> {
    type Interface = BasketApi<F>;
    type Error = NoReply;
}

impl<F: Fruit, C> LocalHandle<Add, C> for Basket<F> {
    fn handle(&mut self, Add { n }: Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += n;
        ready(Ok(self.0))
    }
}

impl<F: Fruit, C> LocalHandle<Put<F>, C> for Basket<F> {
    fn handle(&mut self, _: Put<F>, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += 1;
        ready(Ok(self.0))
    }
}

#[test]
fn generic_interfaces_serve_their_grains() {
    let mut stage = Stage::with(Basket::<Apple>(1, PhantomData), ());
    stage.on(Add { n: 2 }).replies(3).run();
    stage.on(Put(PhantomData)).replies(4).run();
}

#[teatro::interface(name = "test.lookup", version = 1, key = (), placement = Anywhere)]
trait LookupApi {
    #[query]
    fn look() -> u32;
}

/// A grain for work-stealing executors that only answers queries.
#[derive(Default, Dispatch)]
struct Lookup(u32);

impl Grain for Lookup {
    type Interface = LookupApi;
    type Error = NoReply;
}

impl<C: Send> Query<Look, C> for Lookup {
    fn query(&self, Look: Look, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(self.0))
    }
}

/// A runtime may run any request as a write turn: queries answer there
/// too.
#[test]
fn write_turns_answer_queries_too() {
    let (mut cx, mut slot) = ((), Slot::default());
    let mut counter = Counter {
        total: 7,
        ..Counter::default()
    };
    let local = runtime::LocalDispatch::dispatch(&mut counter, mail(Get), &mut cx, &mut slot);
    assert_eq!(pollster::block_on(local), Ok(()));
    assert_eq!(slot.take::<u32>(), Some(7));
    let mut lookup = Lookup(8);
    let shared = assert_send(runtime::Dispatch::dispatch(
        &mut lookup,
        Look.into(),
        &mut cx,
        &mut slot,
    ));
    assert_eq!(pollster::block_on(shared), Ok(()));
    assert_eq!(slot.take::<u32>(), Some(8));
}

#[test]
fn query_only_interfaces_serve_shared_grains() {
    Stage::with(Lookup(8), ())
        .on(Look)
        .replies(8)
        .only_reads()
        .run();
}

#[teatro::interface(name = "test.silent", version = 1, key = (), placement = Anywhere)]
trait SilentApi {}

#[derive(Default, Dispatch, LocalDispatch)]
struct Silent;

impl Grain for Silent {
    type Interface = SilentApi;
    type Error = NoReply;
}

#[test]
fn interfaces_without_messages_serve_their_grains() {
    assert_eq!(SilentApi::NAME, "test.silent");
    assert!(<Silent as runtime::LocalDispatch<(), Slot>>::activated().is_none());
}

#[teatro::interface(name = "test.pinger", version = 1, key = (), placement = Anywhere)]
trait PingerApi {
    fn ping() -> u32;
    #[query]
    fn pings() -> u32;
    /// Tick once, and tock every two seconds.
    #[silo_only]
    fn arm();
    /// Be reminded to tock every day.
    #[silo_only]
    fn remind();
}

#[teatro::interface(private)]
trait PingerOwnReminders {
    #[message(name = "test.pinger.tick")]
    fn tick();
    #[message(name = "test.pinger.tock", ttl = Duration::from_mins(5))]
    fn tock();
    fn drift();
}

/// A grain for work-stealing executors with its interface, the lifecycle
/// and a private interface.
#[derive(Default, Dispatch, Interfaces)]
#[interfaces(LifecycleApi, PingerOwnReminders)]
struct Pinger {
    pings: u32,
    ticks: u32,
    activations: u32,
}

impl Grain for Pinger {
    type Interface = PingerApi;
    type Error = NoReply;
}

impl<C: Send> Handle<Ping, C> for Pinger {
    fn handle(
        &mut self,
        Ping: Ping,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> + Send {
        self.pings += 1;
        ready(Ok(self.pings))
    }
}

impl<C: Send> Query<Pings, C> for Pinger {
    fn query(&self, Pings: Pings, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(self.pings))
    }
}

impl<C: Send> Handle<Tick, C> for Pinger {
    fn handle(
        &mut self,
        Tick: Tick,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.ticks += 1;
        ready(Ok(()))
    }
}

impl<C: Send> Handle<Drift, C> for Pinger {
    fn handle(
        &mut self,
        Drift: Drift,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.ticks += 100;
        ready(Ok(()))
    }
}

impl<C: Send> Handle<Tock, C> for Pinger {
    fn handle(
        &mut self,
        Tock: Tock,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.ticks += 10;
        ready(Ok(()))
    }
}

impl<C: Send> Handle<Activated, C> for Pinger {
    fn handle(
        &mut self,
        _: Activated,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.activations += 1;
        ready(Ok(()))
    }
}

const TICK: ReminderName = ReminderName::new("tick");
const TOCK: ReminderName = ReminderName::new("tock");

/// Being reminded to tick, a message no name keeps, does not compile.
impl<C: SetReminder<Self> + Send> Handle<Remind, C> for Pinger {
    async fn handle(&mut self, Remind: Remind, cx: &mut C) -> Result<(), NoReply> {
        let daily = Schedule::every(Duration::from_hours(24));
        Ok(cx.remind(ReminderName::new("tock"), daily, Tock).await?)
    }
}

impl<C: SetReminder<Self> + Send> Handle<Arm, C> for Pinger {
    async fn handle(&mut self, Arm: Arm, cx: &mut C) -> Result<(), NoReply> {
        let soon = Schedule::once(Duration::from_secs(1));
        cx.remind(TICK, soon, Tick).await?;
        let often = Schedule::every(Duration::from_secs(2)).starting_after(Duration::ZERO);
        cx.remind(TOCK, often, Tock).await?;
        cx.forget(ReminderName::new("never")).await?;
        Ok(())
    }
}

#[test]
fn shared_grains_serve_every_interface_they_implement() {
    let mut stage = Stage::<Pinger>::new(());
    stage.deliver(runtime::activated()).replies(()).run();
    stage.on(Ping).replies(1).run();
    stage
        .deliver(Tick)
        .replies(())
        .persists(Persistence::Save)
        .run();
    stage.on(Pings).replies(1).only_reads().run();
    stage.deliver(Tick).hands_back();

    let grain = stage.grain();
    assert_eq!((grain.pings, grain.ticks, grain.activations), (1, 1, 1));
}

/// A generic grain with the lifecycle besides its interface.
#[derive(LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi)]
struct Crate<F>(u32, PhantomData<F>);

impl<F: Fruit> Grain for Crate<F> {
    type Interface = BasketApi<F>;
    type Error = NoReply;
}

impl<F: Fruit, C> LocalHandle<Add, C> for Crate<F> {
    fn handle(&mut self, Add { n }: Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += n;
        ready(Ok(self.0))
    }
}

impl<F: Fruit, C> LocalHandle<Put<F>, C> for Crate<F> {
    fn handle(&mut self, _: Put<F>, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.0))
    }
}

impl<F: Fruit, C> LocalHandle<Activated, C> for Crate<F> {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.0 = 100;
        ready(Ok(()))
    }
}

#[test]
fn interfaces_have_a_lane_when_they_ask_for_one() {
    const {
        assert!(<SpawnApi<Ready<()>> as GrainInterface>::LANE);
        assert!(!<PingerApi as GrainInterface>::LANE);
    }
}

#[test]
fn private_interfaces_are_named_after_their_module() {
    assert_eq!(PingerOwnReminders::NAME, "interface::PingerOwnReminders");
    assert_eq!(Drift::NAME, "interface::PingerOwnReminders.drift");
    assert_eq!(Tick::NAME, "test.pinger.tick");
    assert_eq!(Tock::NAME, "test.pinger.tock");
}

#[test]
fn shared_grains_set_reminders_for_their_private_messages() {
    let mut stage = Stage::<Pinger>::new(());
    stage
        .on(Arm)
        .sets_reminder(TICK, Schedule::once(Duration::from_secs(1)))
        .sets_reminder(
            TOCK,
            Schedule::every(Duration::from_secs(2)).starting_after(Duration::ZERO),
        )
        .forgets(ReminderName::new("never"))
        .replies(())
        .run();

    stage.fire(TICK).run();
    stage.fire(TOCK).run();

    assert_eq!(stage.grain().ticks, 11);
}

type PingerMail = <Pinger as Interfaces>::Mailbox;
type PingerReminders = SetReminderApi<PingerApi, PingerMail>;

/// The schedule a reminder was asked for with, and the time to live of its
/// message.
type Timing = (Schedule, Option<Duration>);

/// A context written by hand for one grain type, which keeps what it is
/// asked for.
struct Desk {
    id: GrainId<PingerApi>,
    asked: Vec<(ReminderName, Option<Timing>)>,
}

impl Activation for Desk {
    type Interface = PingerApi;

    fn id(&self) -> &GrainId<PingerApi> {
        &self.id
    }
}

impl OnSilo<PingerReminders, Start<PingerApi, PingerMail>> for Desk {
    fn call_on_silo(
        &mut self,
        (_, name): &(GrainId<PingerApi>, ReminderName),
        start: Start<PingerApi, PingerMail>,
    ) -> impl Future<Output = Result<(), CallError>> + Send {
        self.asked.push((*name, Some((start.schedule, start.ttl))));
        ready(Ok(()))
    }
}

impl OnSilo<PingerReminders, Stop> for Desk {
    fn call_on_silo(
        &mut self,
        (_, name): &(GrainId<PingerApi>, ReminderName),
        Stop: Stop,
    ) -> impl Future<Output = Result<(), CallError>> + Send {
        self.asked.push((*name, None));
        ready(Ok(()))
    }
}

#[test]
fn contexts_written_for_one_grain_type_remind_and_forget() {
    let mut desk = Desk {
        id: GrainId::new(()),
        asked: Vec::new(),
    };
    let daily = Schedule::every(Duration::from_hours(24));
    let reminded = SetReminder::<Pinger>::remind(&mut desk, TOCK, daily, Tock);
    assert_eq!(pollster::block_on(reminded), Ok(()));
    let forgotten = SetReminder::<Pinger>::forget(&mut desk, TOCK);
    assert_eq!(pollster::block_on(forgotten), Ok(()));
    let set = Some((daily, Some(Duration::from_mins(5))));
    assert_eq!(desk.asked, [(TOCK, set), (TOCK, None)]);
}

#[test]
fn generic_grains_serve_the_lifecycle_too() {
    let mut stage = Stage::with(Crate::<Apple>(0, PhantomData), ());
    stage.deliver(runtime::activated()).replies(()).run();
    stage.on(Add { n: 1 }).replies(101).run();
}

#[test]
fn outcomes_reach_the_mailbox_but_callers_cannot_send_them() {
    fn accepts<I: teatro::Accepts<M>, M: Message>() {}
    fn receives<I: teatro::Receives<M>, M: Message>() {}
    accepts::<CounterApi, Add>();
    receives::<CounterApi, Add>();
    receives::<CounterApi, Got>();
}

impl Encode<Tick> for Bytes {
    fn encode(&self, Tick: &Tick, _: &mut [u8]) -> Result<usize, ()> {
        Ok(0)
    }
}

impl Decode<Tick> for Bytes {
    fn decode(&self, bytes: &[u8]) -> Result<Tick, ()> {
        bytes.is_empty().then_some(Tick).ok_or(())
    }
}

impl Encode<Tock> for Bytes {
    fn encode(&self, Tock: &Tock, _: &mut [u8]) -> Result<usize, ()> {
        Ok(0)
    }
}

impl Decode<Tock> for Bytes {
    fn decode(&self, bytes: &[u8]) -> Result<Tock, ()> {
        bytes.is_empty().then_some(Tock).ok_or(())
    }
}

impl Encode<Ping> for Bytes {
    fn encode(&self, Ping: &Ping, _: &mut [u8]) -> Result<usize, ()> {
        Ok(0)
    }
}

impl Decode<Ping> for Bytes {
    fn decode(&self, bytes: &[u8]) -> Result<Ping, ()> {
        bytes.is_empty().then_some(Ping).ok_or(())
    }
}

impl Encode<Pings> for Bytes {
    fn encode(&self, Pings: &Pings, _: &mut [u8]) -> Result<usize, ()> {
        Ok(0)
    }
}

impl Decode<Pings> for Bytes {
    fn decode(&self, bytes: &[u8]) -> Result<Pings, ()> {
        bytes.is_empty().then_some(Pings).ok_or(())
    }
}

type PingerImplements = <Pinger as Interfaces>::Implements;

/// A named private message is stored like any request, and found again in
/// the grain's mailbox.
#[test]
fn named_private_messages_cross_silos_in_the_grains_mailbox() {
    let (message, written) =
        PingerImplements::encode_mail(&Bytes, &Pinger::mail(Tock), &mut []).unwrap();
    assert_eq!((message, written), (Fingerprint::message::<Tock>(), Ok(0)));
    let decoded = PingerImplements::decode_mail(&Bytes, message, &[]);
    assert!(matches!(
        decoded,
        Ok(Also::There(Also::There(Also::Here(
            PingerOwnRemindersRequest::Tock(Tock)
        ))))
    ));
    let name = <PingerImplements as DecodeMail<Bytes>>::message_name;
    assert_eq!(name(message), Some(Tock::NAME));
    let ping = PingerImplements::decode_mail(&Bytes, Fingerprint::message::<Ping>(), &[]);
    assert!(matches!(ping, Ok(Also::Here(PingerApiRequest::Ping(Ping)))));
}

/// A private message named after its module would be lost when the module
/// moves: it never leaves its silo.
#[test]
fn unnamed_private_messages_stay_on_their_silo() {
    let drift = Pinger::mail(Drift);
    assert_eq!(
        PingerImplements::encode_mail(&Bytes, &drift, &mut []).map(|(message, _)| message),
        None
    );
    let decoded = PingerImplements::decode_mail(&Bytes, Fingerprint::message::<Drift>(), &[]);
    assert!(matches!(decoded, Err(DecodeError::UnknownMessage)));
    let name = <PingerImplements as DecodeMail<Bytes>>::message_name;
    assert_eq!(name(Fingerprint::message::<Drift>()), None);
}

#[test]
fn grains_set_reminders_of_their_named_private_messages() {
    let mut stage = Stage::<Pinger>::new(());
    stage
        .on(Remind)
        .sets_reminder(TOCK, Schedule::every(Duration::from_hours(24)))
        .replies(())
        .run();

    stage.fire(TOCK).run();

    assert_eq!(stage.grain().ticks, 10);
}

/// Neither `Debug` nor `Default`: the interface over it needs neither.
struct Plain;

#[teatro::interface(name = "test.shelf", version = 1, key = (), placement = Anywhere)]
trait ShelfApi<T: 'static, U: 'static = T> {
    fn stock(count: u32);
}

#[test]
fn generic_interfaces_are_debug_and_take_defaults() {
    let shelf: Option<ShelfApi<Plain>> = None;
    assert_eq!(format!("{shelf:?}"), "None");
    let marker: ShelfApi<Plain, u8> = ShelfApi(PhantomData);
    assert_eq!(format!("{marker:?}"), "ShelfApi");
    assert_eq!(<ShelfApi<Plain> as GrainInterface>::NAME, "test.shelf");
    assert_eq!(Stock::NAME, "test.shelf.stock");
}

#[teatro::interface(
    name = "test.relay",
    version = 1,
    key = (),
    placement = Worker,
    mailbox(derive(Debug, PartialEq)),
)]
trait RelayApi {
    #[accepts]
    #[query]
    fn add(_: Add);
}

/// Stateless: what it accepts from another interface it takes as a read.
#[derive(Default, Dispatch)]
struct Relay;

impl Grain for Relay {
    type Interface = RelayApi;
    type Error = NoReply;
}

impl<C: Send> Query<Add, C> for Relay {
    fn query(
        &self,
        Add { n }: Add,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(n * 2))
    }
}

#[test]
fn accepted_messages_can_be_queries() {
    Stage::<Relay>::new(())
        .on(Add { n: 4 })
        .replies(8)
        .only_reads()
        .run();
}

/// Takes the writes of its interface side by side, as a store over a remote
/// database does.
#[derive(Default, Dispatch, LocalDispatch)]
#[dispatch(reads)]
struct Remote;

impl Grain for Remote {
    type Interface = BasketApi<Apple>;
    type Error = NoReply;
}

impl<C: Send> Query<Add, C> for Remote {
    fn query(
        &self,
        Add { n }: Add,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(n + 10))
    }
}

impl<C> LocalQuery<Add, C> for Remote {
    fn query(&self, Add { n }: Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(n + 20))
    }
}

impl<C: Send> Query<Put<Apple>, C> for Remote {
    fn query(&self, _: Put<Apple>, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(0))
    }
}

impl<C> LocalQuery<Put<Apple>, C> for Remote {
    fn query(&self, _: Put<Apple>, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(0))
    }
}

/// Takes the queries of its interface in write turns.
#[derive(Default, LocalDispatch)]
#[dispatch(writes)]
struct Tallied(u32);

impl Grain for Tallied {
    type Interface = LookupApi;
    type Error = NoReply;
}

impl<C> LocalHandle<Look, C> for Tallied {
    fn handle(&mut self, Look: Look, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += 1;
        ready(Ok(self.0))
    }
}

#[test]
fn grains_can_take_every_message_as_a_read_or_a_write() {
    let mut remote = Stage::with(Remote, ());
    remote
        .on(Add { n: 1 })
        .replies(11)
        .only_reads()
        .run::<teatro_test::Shared>();
    remote
        .on(Add { n: 1 })
        .replies(21)
        .only_reads()
        .run::<Local>();

    Stage::with(Tallied(0), ())
        .on(Look)
        .replies(1)
        .persists(Persistence::Save)
        .run();
}

/// Counts what is added in write turns, and answers what it holds side by
/// side, whatever its interface says.
#[derive(Dispatch, LocalDispatch)]
#[dispatch(reads(Put<F>))]
struct Shelf<F>(u32, PhantomData<fn() -> F>);

impl<F: Fruit> Grain for Shelf<F> {
    type Interface = BasketApi<F>;
    type Error = NoReply;
}

impl<F: Fruit, C: Send> Handle<Add, C> for Shelf<F> {
    fn handle(
        &mut self,
        Add { n }: Add,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> + Send {
        self.0 += n;
        ready(Ok(self.0))
    }
}

impl<F: Fruit, C> LocalHandle<Add, C> for Shelf<F> {
    fn handle(&mut self, Add { n }: Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += n * 2;
        ready(Ok(self.0))
    }
}

impl<F: Fruit, C: Send> Query<Put<F>, C> for Shelf<F> {
    fn query(&self, _: Put<F>, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(self.0))
    }
}

impl<F: Fruit, C> LocalQuery<Put<F>, C> for Shelf<F> {
    fn query(&self, _: Put<F>, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.0 + 100))
    }
}

#[test]
fn grains_can_take_single_messages_as_reads() {
    let mut shelf = Stage::with(Shelf::<Apple>(1, PhantomData), ());
    shelf
        .on(Put(PhantomData))
        .replies(1)
        .only_reads()
        .run::<teatro_test::Shared>();
    shelf
        .on(Put(PhantomData))
        .replies(101)
        .only_reads()
        .run::<Local>();
    shelf
        .on(Add { n: 1 })
        .replies(2)
        .persists(Persistence::Save)
        .run::<teatro_test::Shared>();
    shelf
        .on(Add { n: 1 })
        .replies(4)
        .persists(Persistence::Save)
        .run::<Local>();
}

#[test]
fn messages_taken_as_reads_are_answered_in_write_turns_too() {
    let mut shelf = Shelf::<Apple>(7, PhantomData);
    let put = || Put::<Apple>(PhantomData);
    let mut waker = Context::from_waker(Waker::noop());
    let shared = pin!(Handle::handle(&mut shelf, put(), &mut ())).poll(&mut waker);
    assert_eq!(shared, Poll::Ready(Ok(7)));
    let local = pin!(LocalHandle::handle(&mut shelf, put(), &mut ())).poll(&mut waker);
    assert_eq!(local, Poll::Ready(Ok(107)));
}

/// Takes its interface as writes, but for the one message it lists.
#[derive(Default, LocalDispatch)]
#[dispatch(writes, reads(Get))]
struct Gauge(u32);

impl Grain for Gauge {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl<C> LocalHandle<Add, C> for Gauge {
    fn handle(&mut self, Add { n }: Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += n;
        ready(Ok(self.0))
    }
}

impl<C> LocalQuery<Get, C> for Gauge {
    fn query(&self, Get: Get, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.0))
    }
}

impl<C> LocalHandle<Got, C> for Gauge {
    fn handle(&mut self, _: Got, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Poke, C> for Gauge {
    fn handle(&mut self, Poke: Poke, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.0 = 0;
        ready(Ok(()))
    }
}

/// Answers its only message as a read, though it takes its interface as
/// writes.
#[derive(Default, Dispatch)]
#[dispatch(writes, reads(Look))]
struct Glance(u32);

impl Grain for Glance {
    type Interface = LookupApi;
    type Error = NoReply;
}

impl<C: Send> Query<Look, C> for Glance {
    fn query(&self, Look: Look, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(self.0))
    }
}

#[test]
fn messages_listed_as_reads_are_reads_among_writes() {
    let mut gauge = Stage::with(Gauge(0), 0);
    gauge
        .on(Add { n: 3 })
        .replies(3)
        .persists(Persistence::Save)
        .run();
    gauge.on(Get).replies(3).only_reads().run();
    gauge.on(Poke).replies(()).persists(Persistence::Save).run();
    gauge.on(Get).replies(0).only_reads().run();

    Stage::with(Glance(5), ())
        .on(Look)
        .replies(5)
        .only_reads()
        .run();
}

/// A grain with the lifecycle besides its interface, one message of which
/// it takes as a read.
#[derive(LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi)]
#[dispatch(reads(Add))]
struct Stall<F>(u32, PhantomData<F>);

impl<F: Fruit> Grain for Stall<F> {
    type Interface = BasketApi<F>;
    type Error = NoReply;
}

impl<F: Fruit, C> LocalQuery<Add, C> for Stall<F> {
    fn query(&self, Add { n }: Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.0 + n))
    }
}

impl<F: Fruit, C> LocalHandle<Put<F>, C> for Stall<F> {
    fn handle(&mut self, _: Put<F>, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += 1;
        ready(Ok(self.0))
    }
}

impl<F: Fruit, C> LocalHandle<Activated, C> for Stall<F> {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.0 = 10;
        ready(Ok(()))
    }
}

#[test]
fn grains_with_several_interfaces_take_single_messages_as_reads() {
    let mut stall = Stage::with(Stall::<Apple>(0, PhantomData), ());
    stall
        .deliver(runtime::activated())
        .replies(())
        .persists(Persistence::Save)
        .run();
    stall.on(Add { n: 1 }).replies(11).only_reads().run();
    stall
        .on(Put(PhantomData))
        .replies(11)
        .persists(Persistence::Save)
        .run();
}

#[teatro::interface(name = "test.handoff", version = 1, key = (), placement = Anywhere)]
trait HandoffApi {
    #[silo_only]
    fn hand(token: Rc<u32>) -> u32;
}

/// A local grain whose message is not `Send`, so that only its local
/// dispatch exists.
#[derive(Default, LocalDispatch)]
struct Holder;

impl Grain for Holder {
    type Interface = HandoffApi;
    type Error = NoReply;
}

impl<C> LocalHandle<Hand, C> for Holder {
    fn handle(
        &mut self,
        Hand { token }: Hand,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(*token))
    }
}

#[test]
fn interfaces_may_take_messages_that_are_not_send() {
    Stage::with(Holder, ())
        .on(Hand { token: Rc::new(5) })
        .replies(5)
        .run();
}

/// Bound by its `Grain` impl only, as `Basket` is, on work-stealing
/// executors.
#[derive(Dispatch)]
struct SharedBasket<F>(u32, PhantomData<fn() -> F>);

impl<F: Fruit> Grain for SharedBasket<F> {
    type Interface = BasketApi<F>;
    type Error = NoReply;
}

impl<F: Fruit, C: Send> Handle<Add, C> for SharedBasket<F> {
    fn handle(
        &mut self,
        Add { n }: Add,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> + Send {
        self.0 += n;
        ready(Ok(self.0))
    }
}

impl<F: Fruit, C: Send> Handle<Put<F>, C> for SharedBasket<F> {
    fn handle(
        &mut self,
        _: Put<F>,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> + Send {
        self.0 += 1;
        ready(Ok(self.0))
    }
}

#[test]
fn generic_grains_serve_shared_executors() {
    Stage::with(SharedBasket::<Apple>(1, PhantomData), ())
        .on(Add { n: 2 })
        .replies(3)
        .run();
}

/// Shared only when what it holds is, as grains over a silo's channels are.
#[derive(Dispatch, LocalDispatch)]
struct Holding<T>(T);

impl<T: 'static> Grain for Holding<T> {
    type Interface = LookupApi;
    type Error = NoReply;
}

impl<T: Send + Sync + 'static, C: Send> Query<Look, C> for Holding<T> {
    fn query(&self, Look: Look, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(1))
    }
}

impl<T: 'static, C> LocalQuery<Look, C> for Holding<T> {
    fn query(&self, Look: Look, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(2))
    }
}

#[test]
fn grains_are_shared_only_when_what_they_hold_is() {
    Stage::with(Holding(0_u8), ())
        .on(Look)
        .replies(1)
        .run::<teatro_test::Shared>();
    Stage::with(Holding(Rc::new(0_u8)), ())
        .on(Look)
        .replies(2)
        .run();
}

#[teatro::interface(name = "test.hollow", version = 1, key = (), placement = Anywhere)]
trait HollowApi<T: 'static> {}

#[derive(Default, Dispatch, LocalDispatch)]
struct Hollow;

impl Grain for Hollow {
    type Interface = HollowApi<u8>;
    type Error = NoReply;
}

#[test]
fn generic_interfaces_without_messages_serve_their_grains() {
    assert_eq!(<HollowApi<u8> as GrainInterface>::NAME, "test.hollow");
    assert!(<Hollow as runtime::Dispatch<(), Slot>>::activated().is_none());
}

/// Implements only its own interface, yet has a grain's mailbox, so that
/// capabilities over `Interfaces`, such as reminders, take its messages.
#[derive(Default, LocalDispatch, Interfaces)]
#[interfaces]
struct Alone(u32);

impl Grain for Alone {
    type Interface = LookupApi;
    type Error = NoReply;
}

impl<C> LocalQuery<Look, C> for Alone {
    fn query(&self, Look: Look, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.0))
    }
}

#[test]
fn grains_may_implement_their_own_interface_alone() {
    let mail: Also<LookupApiRequest, core::convert::Infallible> = Alone::mail(Look);
    assert!(matches!(mail, Also::Here(LookupApiRequest::Look(Look))));
    Stage::with(Alone(4), ()).deliver(Look).replies(4).run();
}

/// References to grains, called as clients and grains do.
mod references {
    use core::fmt::Debug;
    use core::future::Future;
    use core::future::Ready;
    use core::future::ready;

    use teatro::Accepts;
    use teatro::Anywhere;
    use teatro::CallError;
    use teatro::Capability;
    use teatro::GrainId;
    use teatro::GrainInterface;
    use teatro::LocalCaller;
    use teatro::LocalMessenger;
    use teatro::LocalOnSilo;
    use teatro::Message;
    use teatro::Refusal;
    use teatro::Remote;
    use teatro::SiloOnly;
    use teatro::Undelivered;
    use teatro::messaging::GrainContext as _;
    use teatro::messaging::Reference;

    #[teatro::interface(
        name = "test.greeter",
        version = 1,
        key = String,
        placement = Anywhere,
        derive(Debug, PartialEq, Eq),
    )]
    trait GreeterApi {
        fn greet() -> u32;
        /// Rename the greeter, `times` over.
        fn rename(name: String, times: u8) -> String;
        /// Also a method of every reference.
        fn request(post: u8);
        /// Also a method of every type.
        fn into(clone: u8);
        #[accepts]
        fn wave(_: Wave);
        #[outcome(Greet)]
        fn greeted(from: u8);
        #[callback]
        fn heard(item: u8);
    }

    #[derive(Debug, PartialEq, Eq, teatro::Message)]
    #[message(name = "test.wave", reply = u32)]
    struct Wave(u8);

    impl teatro::Outcome<Greet> for Greeted {
        type Context = u8;
    }

    impl From<(u8, Result<u32, CallError>)> for Greeted {
        fn from((from, _): (u8, Result<u32, CallError>)) -> Self {
            Self { from }
        }
    }

    /// Two type parameters named as the macro would name the context.
    #[teatro::interface(name = "test.box", version = 1, key = u8, placement = Anywhere, derive(Debug))]
    trait BoxApi<C: 'static, Context: 'static = C> {
        fn open(lid: u8) -> u32;
        fn cx() -> u32;
    }

    type Here = SiloOnly;

    #[teatro::interface(name = "test.bus", version = 1, key = u8, placement = SiloOnly, derive(Debug))]
    trait BusApi {
        fn write(byte: u8) -> u32;
    }

    #[teatro::interface(name = "test.pin", version = 1, key = u8, placement = Here, derive(Debug))]
    trait PinApi {
        #[silo_only]
        fn raise() -> u32;
    }

    #[teatro::interface(
        name = "test.named",
        version = 1,
        key = u8,
        placement = Anywhere,
        reference = Handyman,
        derive(Debug),
    )]
    trait NamedApi {
        fn mend() -> u32;
        fn paint(a: u8, b: u8, c: u8, d: u8, e: u8, f: u8, g: u8) -> u32;
    }

    #[teatro::interface(name = "test.plain", version = 1, key = u8, placement = Anywhere, derive(Debug))]
    trait Plain {
        fn look() -> u32;
    }

    /// How a message left, for which grain, and the message.
    type Left = (&'static str, String, String);

    /// A context written by hand. It tells what left through it, and answers
    /// with the default reply, or hands every message back with an error.
    #[derive(Default)]
    struct Line {
        left: Vec<Left>,
        refuses: Option<CallError>,
        fails: Option<CallError>,
    }

    impl Line {
        fn leave<K: Debug, M: Debug>(&mut self, how: &'static str, key: &K, msg: &M) {
            self.left
                .push((how, format!("{key:?}"), format!("{msg:?}")));
        }
    }

    impl<I, M> LocalMessenger<I, M> for Line
    where
        I: Accepts<M> + GrainInterface<Placement: Remote, Key: Debug>,
        M: Message + Debug,
    {
        fn send(
            &mut self,
            to: &GrainId<I>,
            msg: M,
        ) -> impl Future<Output = Result<(), Undelivered<M>>> {
            self.leave("send", to.key(), &msg);
            ready(
                self.refuses
                    .map_or(Ok(()), |error| Err(Undelivered::new(msg, error))),
            )
        }
    }

    impl<I, M> LocalCaller<I, M> for Line
    where
        I: Accepts<M> + GrainInterface<Placement: Remote, Key: Debug>,
        M: Message<Reply: Default> + Debug,
    {
        type Pending = Ready<Result<M::Reply, CallError>>;

        fn call(
            &mut self,
            to: &GrainId<I>,
            msg: M,
        ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> {
            self.leave("call", to.key(), &msg);
            ready(match self.refuses {
                Some(error) => Err(Undelivered::new(msg, error)),
                None => Ok(ready(
                    self.fails.map_or_else(|| Ok(M::Reply::default()), Err),
                )),
            })
        }
    }

    impl<I, M> LocalOnSilo<I, M> for Line
    where
        I: Capability<Key: Debug> + Accepts<M>,
        M: Message<Reply: Default> + Debug,
    {
        fn call_on_silo(
            &mut self,
            key: &I::Key,
            msg: M,
        ) -> impl Future<Output = Result<M::Reply, CallError>> {
            self.leave("on silo", key, &msg);
            ready(self.fails.map_or_else(|| Ok(M::Reply::default()), Err))
        }
    }

    fn left(how: &'static str, key: &str, msg: &str) -> Left {
        (how, key.into(), msg.into())
    }

    #[test]
    fn each_message_a_caller_may_send_is_a_method() {
        let mut line = Line::default();
        pollster::block_on(async {
            let mut alice = line.grain::<GreeterApi>("Alice");
            assert_eq!(alice.id(), &GrainId::new("Alice".into()));
            assert_eq!(alice.greet().await, Ok(0));
            assert_eq!(alice.rename("Bob".into(), 2).await, Ok(String::new()));
            assert_eq!(alice.wave(Wave(3)).await, Ok(0));
        });
        assert_eq!(
            line.left,
            [
                left("call", "\"Alice\"", "Greet"),
                left("call", "\"Alice\"", "Rename { name: \"Bob\", times: 2 }"),
                left("call", "\"Alice\"", "Wave(3)"),
            ]
        );
    }

    #[test]
    fn requests_are_handed_over_and_posts_go_one_way() {
        let mut line = Line::default();
        pollster::block_on(async {
            let mut plain = line.grain::<Plain>(1_u8);
            let reply = plain.request(Look).await.unwrap();
            plain.post(Look).await.unwrap();
            assert_eq!(reply.await, Ok(0));
        });
        assert_eq!(
            line.left,
            [left("call", "1", "Look"), left("send", "1", "Look")]
        );
    }

    #[test]
    fn a_message_wins_over_a_method_of_every_reference() {
        let mut line = Line::default();
        pollster::block_on(async {
            let mut alice = line.grain::<GreeterApi>("Alice");
            assert_eq!(alice.request(7).await, Ok(()));
            assert_eq!(GreeterRef::into(&mut alice, 8).await, Ok(()));
            let reply = Reference::request(&mut alice, Greet).await.unwrap();
            assert_eq!(reply.await, Ok(0));
        });
        assert_eq!(
            line.left,
            [
                left("call", "\"Alice\"", "Request { post: 7 }"),
                left("call", "\"Alice\"", "Into { clone: 8 }"),
                left("call", "\"Alice\"", "Greet"),
            ]
        );
    }

    #[test]
    fn a_call_ends_with_the_very_error_it_got() {
        for error in [
            CallError::Refused(Refusal::Full),
            CallError::Refused(Refusal::Other),
            CallError::NoReply,
        ] {
            let mut line = Line {
                refuses: Some(error),
                ..Line::default()
            };
            pollster::block_on(async {
                let mut plain = line.grain::<Plain>(1_u8);
                assert_eq!(plain.look().await, Err(error));
                assert_eq!(plain.request(Look).await.unwrap_err().error(), error);
                assert_eq!(plain.post(Look).await.unwrap_err().error(), error);
            });
            let mut line = Line {
                fails: Some(error),
                ..Line::default()
            };
            let looked = pollster::block_on(line.grain::<Plain>(1_u8).look());
            assert_eq!(looked, Err(error), "the reply");
            let wrote = pollster::block_on(line.grain::<BusApi>(1_u8).write(2));
            assert_eq!(wrote, Err(error), "the grain of this silo");
        }
    }

    #[test]
    fn grains_of_this_silo_are_called_on_it() {
        let mut line = Line::default();
        pollster::block_on(async {
            assert_eq!(line.grain::<BusApi>(1_u8).write(2).await, Ok(0));
            assert_eq!(line.grain::<PinApi>(3_u8).raise().await, Ok(0));
        });
        assert_eq!(
            line.left,
            [
                left("on silo", "1", "Write { byte: 2 }"),
                left("on silo", "3", "Raise"),
            ]
        );
    }

    #[test]
    fn generic_interfaces_have_references() {
        let mut line = Line::default();
        let mut open: BoxRef<u8, u16, &mut Line> = line.grain::<BoxApi<u8, u16>>(1_u8);
        assert_eq!(pollster::block_on(open.open(2)), Ok(0));
        assert_eq!(pollster::block_on(open.cx()), Ok(0));
        assert_eq!(
            line.left,
            [
                left("call", "1", "Open { lid: 2 }"),
                left("call", "1", "Cx"),
            ]
        );
    }

    #[test]
    fn references_are_named_after_their_interface() {
        let mut line = Line::default();
        let _: PlainRef<&mut Line> = line.grain::<Plain>(1_u8);
        let mut handyman: Handyman<&mut Line> = line.grain::<NamedApi>(1_u8);
        assert_eq!(pollster::block_on(handyman.mend()), Ok(0));
    }

    /// A handler's context: grains are called without an import of the trait
    /// that has `grain`, and a reference can be kept between calls.
    mod handler {
        use teatro::LocalCaller;
        use teatro::LocalOnSilo;

        use super::BusApi;
        use super::Greet;
        use super::GreeterApi;
        use super::Rename;
        use super::Write;

        pub(super) async fn meet<C>(cx: &mut C) -> Result<u32, teatro::NoReply>
        where
            C: LocalCaller<GreeterApi, Greet>
                + LocalCaller<GreeterApi, Rename>
                + LocalOnSilo<BusApi, Write>,
        {
            let mut alice = cx.grain::<GreeterApi>("Alice");
            alice.rename("Bob".into(), 1).await?;
            let greeted = alice.greet().await?;
            Ok(greeted + cx.grain::<BusApi>(1_u8).write(2).await?)
        }
    }

    #[test]
    fn handlers_refer_to_grains_through_the_bounds_they_have() {
        let mut line = Line::default();
        assert_eq!(pollster::block_on(handler::meet(&mut line)), Ok(0));
        assert_eq!(line.left.len(), 3);
    }
}
