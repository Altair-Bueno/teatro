//! Who a silo takes a reply or a continuation from.

use alloc::vec::Vec;
use core::time::Duration;

use futures_util::future::join;
use teatro::GrainInterface as _;
use teatro::runtime::Fingerprint;
use teatro::system::Continuation;
#[cfg(doc)]
use teatro::system::Frame;
use teatro::system::Kind;
use teatro::system::Wanted;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;

use crate::Add;
use crate::CounterApi;
use crate::Get;
use crate::HOSTILE;
use crate::Harness;
use crate::LastReport;
use crate::RIGHT;
use crate::Reported;
use crate::ask;
use crate::claim_as;
use crate::count;
use crate::counter_key;
use crate::kit::wire::KitWire as _;
use crate::next_call;
use crate::raw;
use crate::reply_to;
use crate::watched;

/// A call from a peer naming a third silo in [`Frame::peer`] is answered
/// to that peer, not to the third silo, which never called.
pub async fn calls_are_answered_only_to_their_sender<H: Harness>(binding: H::Binding) {
    let (left, mut right, _third) = watched::<H>(binding.clone());
    let mut call = raw::<CounterApi>(70, Fingerprint::message::<Get>(), Kind::Call(7), Vec::new());
    call.peer = Some(RIGHT);
    let received = Client::new(&left).receive_local(HOSTILE, call).await;
    assert!(received.is_ok());
    let mut nowhere = <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::ONE).1;
    let seen = next_call(&binding, &mut right, &mut nowhere).await;
    assert_eq!(
        seen.map(|(peer, frame)| (peer, frame.header.kind)),
        None,
        "a reply reached RIGHT, which never called"
    );
}

/// A reply from a peer that was never called, under the id of a pending
/// call, does not complete it: the reply of the peer called does.
pub async fn replies_come_only_from_the_peer_called<H: Harness>(binding: H::Binding) {
    let (left, mut right, _third) = watched::<H>(binding.clone());
    let client = &Client::new(&left);
    claim_as(client, RIGHT, 71).await;
    let asked = ask::<_, CounterApi, _>(client, 71, Add(1));
    let answered = async {
        let mut nowhere = <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::ONE).1;
        let (_, call) = next_call(&binding, &mut right, &mut nowhere).await?;
        let forged = reply_to(&call, 0, 99)?;
        Client::new(&left)
            .receive_local(HOSTILE, forged)
            .await
            .ok()?;
        binding.sleep(Duration::from_millis(20)).await;
        let reply = reply_to(&call, 0, 7)?;
        Client::new(&left).receive_local(RIGHT, reply).await.ok()
    };
    assert_eq!(
        join(asked, answered).await,
        (Ok(7), Some(())),
        "a forged reply completed the call"
    );
}

/// The continuation naming counter `key`'s `Reported`, with `context`.
pub(crate) fn reported_to(key: u32, context: u32) -> Continuation<Vec<u8>> {
    Continuation {
        interface: Fingerprint::interface::<CounterApi>(),
        version: CounterApi::VERSION,
        key: counter_key(key),
        message: Fingerprint::message::<Reported>(),
        context: counter_key(context),
        wanted: Wanted::Reply,
    }
}

/// An outcome frame from a peer reaches no grain that made no call.
pub async fn outcomes_nobody_awaits_are_dropped<H: Harness>(binding: H::Binding) {
    let (left, _right, _third) = watched::<H>(binding.clone());
    let client = &Client::new(&left);
    assert_eq!(count(client, 72).await, Ok(0));
    let mut payload = alloc::vec![0; 4];
    assert_eq!(42_u32.write(&mut payload), Some(4));
    let mut frame = raw::<CounterApi>(
        72,
        Fingerprint::message::<Reported>(),
        Kind::Outcome,
        payload,
    );
    frame.continuation = Some(reported_to(72, 73));
    let received = client.receive_local(HOSTILE, frame).await;
    assert!(received.is_ok());
    binding.sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ask::<_, CounterApi, _>(client, 72, LastReport).await,
        Ok(None),
        "a forged outcome reached counter 72"
    );
}

/// A one-way frame from a peer with a continuation does not make the silo
/// deliver one grain's reply to another grain as an outcome.
pub async fn continuations_of_strangers_are_not_followed<H: Harness>(binding: H::Binding) {
    let (left, _right, _third) = watched::<H>(binding.clone());
    let client = &Client::new(&left);
    assert_eq!(ask::<_, CounterApi, _>(client, 74, Add(3)).await, Ok(3));
    assert_eq!(count(client, 75).await, Ok(0));
    let mut frame = raw::<CounterApi>(74, Fingerprint::message::<Get>(), Kind::Send, Vec::new());
    frame.continuation = Some(reported_to(75, 74));
    let received = client.receive_local(HOSTILE, frame).await;
    assert!(received.is_ok());
    binding.sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ask::<_, CounterApi, _>(client, 75, LastReport).await,
        Ok(None),
        "counter 74's count reached counter 75"
    );
}

/// A frame a peer sends twice runs once: a one-way message, and a call.
pub async fn replayed_frames_run_once<H: Harness>(binding: H::Binding) {
    let (left, _right, _third) = watched::<H>(binding.clone());
    let client = &Client::new(&left);
    let mut payload = alloc::vec![0; 4];
    assert_eq!(Add(1).write(&mut payload), Some(4));
    let add = Fingerprint::message::<Add>();
    let send = raw::<CounterApi>(76, add, Kind::Send, payload.clone());
    let call = raw::<CounterApi>(77, add, Kind::Call(9), payload);
    for frame in [send.clone(), send, call.clone(), call] {
        assert!(client.receive_local(HOSTILE, frame).await.is_ok());
    }
    binding.sleep(Duration::from_millis(50)).await;
    assert_eq!(
        (count(client, 76).await, count(client, 77).await),
        (Ok(1), Ok(1)),
        "frames sent twice ran twice"
    );
}
