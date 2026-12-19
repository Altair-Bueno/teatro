//! The derives, used through `teatro` as grain authors do.

use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;

use teatro::Activated;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Mailbox;
use teatro::Message;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Query;
use teatro::runtime;
use teatro::runtime::Access;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Fingerprint;
use teatro::runtime::Respond;

#[derive(Debug, PartialEq, Eq, Message)]
#[message(name = "test.counter.add", reply = u32)]
struct Add(u32);

#[derive(Debug, PartialEq, Eq, Message)]
#[message(name = "test.counter.get", reply = u32, ttl = Duration::from_secs(3))]
struct Get;

#[derive(Debug, PartialEq, Eq, Message)]
#[message(name = "test.counter.got", reply = ())]
struct Got(u8, Result<u32, NoReply>);

impl Outcome<Get> for Got {
    type Context = u8;
}

impl From<(u8, Result<u32, NoReply>)> for Got {
    fn from((from, count): (u8, Result<u32, NoReply>)) -> Self {
        Self(from, count)
    }
}

#[derive(GrainInterface)]
#[interface(
    name = "test.counter",
    version = 2,
    key = u8,
    request = CounterRequest,
    placement = Anywhere,
)]
enum CounterApi {}

#[derive(Debug, PartialEq, Eq, Mailbox)]
#[mailbox(interface = CounterApi)]
enum CounterRequest {
    Add(Add),
    Get(Get),
    #[mailbox(outcome = Get)]
    Got(Got),
    #[mailbox(local)]
    Activated(Activated),
}

/// Numbers as one little-endian byte, and `Get` as nothing. It cannot
/// decode `Activated`, which never crosses silos.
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
        Decode::<u32>::decode(self, bytes).map(Add)
    }
}

impl Decode<Get> for Bytes {
    fn decode(&self, bytes: &[u8]) -> Result<Get, ()> {
        bytes.is_empty().then_some(Get).ok_or(())
    }
}

#[derive(Default, LocalDispatch)]
#[dispatch(request = CounterRequest, handle(Add, Got, Activated), query(Get))]
struct Counter {
    total: u32,
    activations: u32,
    heard: Vec<Got>,
}

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl<C> LocalHandle<Add, C> for Counter {
    fn handle(&mut self, Add(n): Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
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

/// The replies a turn sent, in order.
#[derive(Debug, Default, PartialEq, Eq)]
struct Replies(Vec<Option<u32>>);

impl Respond<Add> for Replies {
    fn respond(&mut self, reply: u32) {
        self.0.push(Some(reply));
    }
}

impl Respond<Get> for Replies {
    fn respond(&mut self, reply: u32) {
        self.0.push(Some(reply));
    }
}

impl Respond<Got> for Replies {
    fn respond(&mut self, (): ()) {
        self.0.push(None);
    }
}

impl Respond<Activated> for Replies {
    fn respond(&mut self, (): ()) {
        self.0.push(None);
    }
}

#[test]
fn messages_have_their_name_reply_and_ttl() {
    assert_eq!(Add::NAME, "test.counter.add");
    assert_eq!(Add::TTL, None);
    assert_eq!(Get::TTL, Some(Duration::from_secs(3)));
}

#[test]
fn interfaces_have_their_name_and_version() {
    assert_eq!(CounterApi::NAME, "test.counter");
    assert_eq!(CounterApi::VERSION, 2);
}

#[test]
fn requests_are_decoded_by_fingerprint() {
    let decode = |message, payload| CounterApi::decode_request(&Bytes, message, payload);
    assert_eq!(
        decode(Fingerprint::message::<Add>(), &[5]),
        Ok(CounterRequest::Add(Add(5)))
    );
    assert_eq!(
        decode(Fingerprint::message::<Get>(), &[]),
        Ok(CounterRequest::Get(Get))
    );
    assert_eq!(
        decode(Fingerprint::message::<Add>(), &[]),
        Err(DecodeError::Codec(()))
    );
}

#[test]
fn local_and_outcome_messages_are_not_requests() {
    let decode = |message| CounterApi::decode_request(&Bytes, message, &[]);
    assert_eq!(
        decode(Fingerprint::message::<Activated>()),
        Err(DecodeError::UnknownMessage)
    );
    assert_eq!(
        decode(Fingerprint::message::<Got>()),
        Err(DecodeError::UnknownMessage)
    );
    assert_eq!(
        decode(Fingerprint::from(0)),
        Err(DecodeError::UnknownMessage)
    );
}

#[test]
fn outcomes_are_decoded_from_their_context_and_reply() {
    let decode = |message, reply| CounterApi::decode_outcome(&Bytes, message, &[7], reply);
    let got = Fingerprint::message::<Got>();
    assert_eq!(
        decode(got, Some(&[3])),
        Ok(CounterRequest::Got(Got(7, Ok(3))))
    );
    assert_eq!(
        decode(got, None),
        Ok(CounterRequest::Got(Got(7, Err(NoReply))))
    );
    assert_eq!(
        decode(Fingerprint::message::<Add>(), None),
        Err(DecodeError::UnknownMessage)
    );
}

#[test]
fn messages_that_cross_silos_are_named() {
    let name = <CounterApi as DecodeRequest<Bytes>>::message_name;
    assert_eq!(name(Fingerprint::message::<Add>()), Some(Add::NAME));
    assert_eq!(name(Fingerprint::message::<Got>()), Some(Got::NAME));
    assert_eq!(name(Fingerprint::message::<Activated>()), None);
}

#[test]
fn queries_are_reads_and_handled_messages_writes() {
    let access = <Counter as runtime::LocalDispatch<(), Replies>>::access;
    assert_eq!(access(&CounterRequest::Get(Get)), Access::Read);
    assert_eq!(access(&CounterRequest::Add(Add(1))), Access::Write);
    assert_eq!(
        access(&CounterRequest::Got(Got(1, Err(NoReply)))),
        Access::Write
    );
}

#[test]
fn listing_activated_makes_it_the_first_turn() {
    assert_eq!(
        <Counter as runtime::LocalDispatch<(), Replies>>::activated(),
        Some(CounterRequest::Activated(runtime::activated()))
    );
}

#[test]
fn write_turns_run_every_handler_and_reply() {
    let mut counter = Counter::default();
    let mut replies = Replies::default();
    let mut cx = ();
    let requests = [
        CounterRequest::Activated(runtime::activated()),
        CounterRequest::Add(Add(2)),
        CounterRequest::Add(Add(3)),
        CounterRequest::Get(Get),
        CounterRequest::Got(Got(1, Ok(9))),
    ];
    for request in requests {
        let turn = runtime::LocalDispatch::dispatch(&mut counter, request, &mut cx, &mut replies);
        assert_eq!(pollster::block_on(turn), Ok(()));
    }
    assert_eq!(
        replies,
        Replies(vec![None, Some(2), Some(5), Some(5), None])
    );
    assert_eq!(counter.activations, 1);
    assert_eq!(counter.heard, [Got(1, Ok(9))]);
}

#[test]
fn failed_handlers_send_no_reply() {
    let mut counter = Counter {
        total: u32::MAX,
        ..Counter::default()
    };
    let mut replies = Replies::default();
    let mut cx = ();
    let turn = runtime::LocalDispatch::dispatch(
        &mut counter,
        CounterRequest::Add(Add(1)),
        &mut cx,
        &mut replies,
    );
    assert_eq!(pollster::block_on(turn), Err(NoReply));
    assert_eq!(replies, Replies::default());
}

#[test]
fn read_turns_answer_queries_and_hand_writes_back() {
    let counter = Counter {
        total: 4,
        ..Counter::default()
    };
    let mut replies = Replies::default();
    let mut cx = ();
    let mut query = |request| {
        pollster::block_on(runtime::LocalDispatch::query(
            &counter,
            request,
            &mut cx,
            &mut replies,
        ))
    };
    assert_eq!(query(CounterRequest::Get(Get)), Ok(Ok(())));
    assert_eq!(
        query(CounterRequest::Add(Add(1))),
        Err(CounterRequest::Add(Add(1)))
    );
    assert_eq!(replies, Replies(vec![Some(4)]));
}

/// A grain for work-stealing executors, answering only queries.
#[derive(Default, Dispatch)]
#[dispatch(request = CounterRequest, handle(Add, Got, Activated), query(Get))]
struct Shared(u32);

impl Grain for Shared {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl<M: Message<Reply: Send>, C: Send> Handle<M, C> for Shared
where
    CounterApi: teatro::Accepts<M>,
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
    let mut grain = Shared(6);
    let mut replies = Replies::default();
    let mut cx = ();
    let turn = assert_send(runtime::Dispatch::dispatch(
        &mut grain,
        CounterRequest::Get(Get),
        &mut cx,
        &mut replies,
    ));
    assert_eq!(pollster::block_on(turn), Ok(()));
    let turn = assert_send(runtime::Dispatch::dispatch(
        &mut grain,
        CounterRequest::Add(Add(1)),
        &mut cx,
        &mut replies,
    ));
    assert_eq!(pollster::block_on(turn), Err(NoReply));
    assert_eq!(replies, Replies(vec![Some(6)]));
}

trait Fruit: 'static {}

enum Apple {}

impl Fruit for Apple {}

#[derive(GrainInterface)]
#[interface(
    name = "test.basket",
    version = 1,
    key = (),
    request = BasketRequest,
    placement = Anywhere,
)]
struct BasketApi<F: Fruit>(PhantomData<F>);

#[derive(Debug, Mailbox)]
#[mailbox(interface = BasketApi<F>, params(F: Fruit))]
enum BasketRequest {
    Add(Add),
}

/// Bound by its `Grain` impl only, as grains over a bus or a pin are.
#[derive(LocalDispatch)]
#[dispatch(request = BasketRequest, handle(Add))]
struct Basket<F>(u32, PhantomData<F>);

impl<F: Fruit> Grain for Basket<F> {
    type Interface = BasketApi<F>;
    type Error = NoReply;
}

impl<F: Fruit, C> LocalHandle<Add, C> for Basket<F> {
    fn handle(&mut self, Add(n): Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += n;
        ready(Ok(self.0))
    }
}

#[test]
fn generic_grains_dispatch_where_their_grain_holds() {
    let mut basket = Basket::<Apple>(1, PhantomData);
    let mut replies = Replies::default();
    let mut cx = ();
    let turn = runtime::LocalDispatch::dispatch(
        &mut basket,
        BasketRequest::Add(Add(2)),
        &mut cx,
        &mut replies,
    );
    assert_eq!(pollster::block_on(turn), Ok(()));
    assert_eq!(replies, Replies(vec![Some(3)]));
}

/// Bound by its `Message` impl only.
#[derive(Message)]
#[message(name = "test.wrapped", reply = (), bounds(T: 'static))]
struct Wrapped<T>(T);

#[test]
fn bounds_apply_to_the_impl_only() {
    assert_eq!(<Wrapped<u8> as Message>::NAME, "test.wrapped");
    let Wrapped(inner) = Wrapped(1_u8);
    assert_eq!(inner, 1);
}

use teatro as renamed;

/// Named through a path other than `::teatro`.
#[derive(Message)]
#[message(name = "test.renamed", reply = (), crate = renamed)]
struct Renamed;

#[test]
fn the_crate_path_can_be_renamed() {
    assert_eq!(Renamed::NAME, "test.renamed");
}
