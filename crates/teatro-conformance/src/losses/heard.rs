//! What a silo is told of when it gives a message up.

use teatro::CallError;
use teatro::CallInto;
use teatro::GrainId;
use teatro::Outcome;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Kind;
use teatro::system::Publish;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Loss;
use teatro_silo::Silo as _;
use teatro_silo::SpawnLocal;
use teatro_silo::Undeliverable;

use crate::Add;
use crate::Busy;
use crate::CounterApi;
use crate::Ear;
use crate::Expiring;
use crate::Get;
use crate::HELD;
use crate::Harness;
use crate::Kit;
#[cfg(doc)]
use crate::KitCodec;
use crate::KitPeer;
use crate::Listen;
use crate::Mutate;
use crate::RESPONSE_TIMEOUT;
use crate::Reported;
use crate::Role;
use crate::Ticks;
use crate::Tight;
use crate::Tuning;
use crate::UNWRITABLE;
use crate::WorkerApi;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::fill_up;
use crate::lone_hearing;
use crate::tick;
use crate::told;
use crate::wired_cluster;

/// A silo without a network tells of a topic item it gave up, as the
/// mailbox of the subscriber stayed full.
pub async fn lone_silos_hear_of_items_they_give_up<B: Binding + SpawnLocal>(binding: B) {
    let (silo, mut hearing) = lone_hearing(binding);
    let client = &Client::new(&silo);
    let listen = Listen { stream: 30 };
    assert_eq!(
        ask::<B, CounterApi, _>(client, HELD, listen).await,
        Ok(true)
    );
    fill_up(client).await;
    tick(client, 30, 3).await;
    let lost = told(silo.binding(), &mut hearing).await;
    assert_eq!(
        lost.header.interface,
        Fingerprint::interface::<CounterApi>()
    );
    assert_eq!(lost.header.kind, Kind::Send);
    assert_eq!(lost.loss, Loss::Full);
}

/// Have `client`'s counter `other` call counter [`HELD`] for its outcome,
/// while [`HELD`] is too busy to take it.
pub(crate) async fn call_for_a_busy_counter<B: Binding + SpawnLocal>(client: &Client<Kit<B>>) {
    let other = 7;
    assert_eq!(count(client, other).await, Ok(0));
    fill_up(client).await;
    let mut from = client.clone();
    let called = CallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut from,
        &GrainId::new(other),
        Get,
        &GrainId::new(HELD),
        other,
    )
    .await;
    assert!(called.is_ok(), "the call was refused");
}

/// Assert that `lost` is the outcome a [`call_for_a_busy_counter`] made.
pub(crate) fn assert_outcome_dropped(lost: &Undeliverable<KitPeer>) {
    assert_eq!(
        lost.header.interface,
        Fingerprint::interface::<CounterApi>()
    );
    assert_eq!(lost.header.message, Fingerprint::message::<Reported>());
    assert_eq!(lost.header.kind, Kind::Outcome);
    assert_eq!(lost.loss, Loss::Full);
}

/// A silo without a network tells of the outcome of a call that the grain
/// waiting for it did not take in time.
pub async fn lone_silos_hear_of_outcomes_a_full_grain_did_not_take<B: Binding + SpawnLocal>(
    binding: B,
) {
    let (silo, mut hearing) = lone_hearing(binding);
    call_for_a_busy_counter(&Client::new(&silo)).await;
    assert_outcome_dropped(&told(silo.binding(), &mut hearing).await);
}

/// A silo in a cluster tells of the outcome of a call on it that the grain
/// waiting for it, on it too, did not take in time.
pub async fn silos_hear_of_outcomes_a_full_grain_did_not_take<H: Harness>(binding: H::Binding) {
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let ((_left, right, _running), _wires) = wired_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        (None, (None, None), None, None, None),
        (None, Some(Ear::Told(ear)), |_| {}),
    );
    let client = &Client::new(&right);
    advertised(&binding, client).await;
    call_for_a_busy_counter(client).await;
    assert_outcome_dropped(&told::<H::Binding>(&binding, &mut hearing).await);
}

/// A silo tells of a one-way message that expired behind a long turn.
pub async fn lone_silos_hear_of_messages_that_expired<B: Binding + SpawnLocal>(binding: B) {
    let (silo, mut hearing) = lone_hearing(binding);
    let client = &Client::new(&silo);
    let counter = GrainId::<CounterApi>::new(3);
    let busy = Busy {
        duration: RESPONSE_TIMEOUT,
    };
    assert!(client.post_local(&counter, busy).await.is_ok());
    assert!(client.post_local(&counter, Expiring).await.is_ok());
    let lost = told(silo.binding(), &mut hearing).await;
    assert_eq!(
        lost.header.interface,
        Fingerprint::interface::<CounterApi>()
    );
    assert_eq!(lost.header.kind, Kind::Send);
    assert_eq!(lost.loss, Loss::Refused);
    assert_eq!(count(client, 3).await, Ok(0));
}

/// A silo tells of a one-way write to a stateless grain, which takes none,
/// and not of one whose caller hears it was refused.
pub async fn lone_silos_hear_of_writes_to_stateless_grains<B: Binding + SpawnLocal>(binding: B) {
    let (silo, mut hearing) = lone_hearing(binding);
    let client = &Client::new(&silo);
    let called = ask::<B, WorkerApi, _>(client, 1, Mutate).await;
    assert_eq!(called, Err(CallError::Refused(Refusal::Other)));
    assert!(<B::Channels as Channels>::try_recv(&mut hearing).is_none());
    let worker = GrainId::<WorkerApi>::new(1);
    assert!(client.post_local(&worker, Mutate).await.is_ok());
    let lost = told(silo.binding(), &mut hearing).await;
    assert_eq!(lost.header.interface, Fingerprint::interface::<WorkerApi>());
    assert_eq!(lost.header.kind, Kind::Send);
    assert_eq!(lost.loss, Loss::Refused);
}

impl Outcome<Add> for Reported {
    /// An item to publish, which [`KitCodec`] cannot write when it is
    /// [`UNWRITABLE`].
    type Context = Publish<Ticks>;
}

impl From<(Publish<Ticks>, Result<u32, CallError>)> for Reported {
    fn from((item, count): (Publish<Ticks>, Result<u32, CallError>)) -> Self {
        Self {
            from: item.0,
            count,
        }
    }
}

/// A silo tells of the outcome of a call that it cannot encode for the silo
/// of the grain waiting for it.
pub async fn silos_hear_of_outcomes_they_cannot_encode<H: Harness>(binding: H::Binding) {
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let ((left, right, _running), _wires) = wired_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        (None, (None, None), None, None, None),
        (None, Some(Ear::Told(ear)), |_| {}),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let (asker, adder) = (8, 9);
    assert_eq!(count(left, asker).await, Ok(0));
    assert_eq!(count(right, adder).await, Ok(0));
    let mut from = right.clone();
    let called = CallInto::<CounterApi, Add, CounterApi, Reported>::call_into(
        &mut from,
        &GrainId::new(adder),
        Add(1),
        &GrainId::new(asker),
        Publish(UNWRITABLE),
    )
    .await;
    assert!(called.is_ok(), "the call was refused");
    let lost = told::<H::Binding>(&binding, &mut hearing).await;
    assert_eq!(
        lost.header.interface,
        Fingerprint::interface::<CounterApi>()
    );
    assert_eq!(lost.header.message, Fingerprint::message::<Reported>());
    assert_eq!(lost.header.kind, Kind::Outcome);
    assert_eq!(lost.loss, Loss::Undecodable);
}
