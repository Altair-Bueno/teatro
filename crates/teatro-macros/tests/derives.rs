//! The derives, used through `teatro` as grain authors do.

use core::marker::PhantomData;
use core::time::Duration;

use teatro::Activated;
use teatro::Anywhere;
use teatro::GrainInterface;
use teatro::Mailbox;
use teatro::Message;
use teatro::NoReply;
use teatro::Outcome;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Fingerprint;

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

#[test]
fn mailboxes_take_the_interfaces_parameters() {
    fn accepts<I: teatro::Accepts<M>, M: Message>() {}
    accepts::<BasketApi<Apple>, Add>();
    assert!(matches!(
        BasketRequest::from(Add(2)),
        BasketRequest::Add(Add(2))
    ));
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
