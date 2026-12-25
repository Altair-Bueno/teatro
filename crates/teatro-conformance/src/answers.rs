//! Scenarios for what whoever made a call hears once a silo gives it up:
//! that it was refused when it certainly never ran, that there is no reply
//! when nobody can tell, and either of them once.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::time::Duration;

pub use brought::*;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::Anywhere;
use teatro::CallError;
use teatro::CallInto;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Refusal;
use teatro::Stateless;
use teatro::Worker;
use teatro::runtime::Fingerprint;
use teatro::system::Fate;
use teatro::system::Kind;
use teatro::system::SpawnApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::PoolConfig;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SpawnLocal;
use teatro_silo::Standalone;
use teatro_silo::local;

use super::Add;
use super::CounterApi;
use super::FENCE_MARGIN;
use super::FENCED;
use super::Get;
use super::HELD;
use super::Harness;
use super::KitInbox;
use super::KitWire as _;
use super::LEFT;
use super::Lapse;
use super::LastReport;
use super::Leases;
use super::NEAR;
use super::NEVER_RECEIVED;
use super::Plod;
use super::RESPONSE_TIMEOUT;
use super::RIGHT;
use super::Reported;
use super::Role;
use super::SETTLE;
use super::SaveGate;
use super::THIRD;
use super::Tallied;
use super::TallyApi;
use super::Tight;
use super::Tuning;
use super::add_one;
use super::advertised;
use super::ask;
use super::claim_as;
use super::count;
use super::directory;
use super::eventually;
use super::fenced_config;
use super::meet_call;
use super::raw;
use super::reported_to;
use super::steered_cluster;
use super::watched;
use super::watched_draining;
use super::watched_with;

mod brought;
pub(crate) mod senders;

/// The counter of [`THIRD`] that waits for the outcomes of the scenarios.
const ASKER: u32 = 88;

/// Every fate of a frame whose time ran out as its silo learnt it, and what
/// its caller hears.
const GIVEN_UP: [(Fate, CallError); 6] = [
    (Fate::Unreachable, CallError::Refused(Refusal::Other)),
    (Fate::Gone, CallError::Refused(Refusal::Other)),
    (
        Fate::Fenced(Duration::from_secs(1)),
        CallError::Refused(Refusal::Other),
    ),
    (Fate::Declined, CallError::Refused(Refusal::Other)),
    (Fate::Full, CallError::Refused(Refusal::Full)),
    (Fate::Unknown, CallError::NoReply),
];

/// What the frames that went down `wire` say of calls without a reply, once
/// the first one came and [`SETTLE`] passed.
async fn answers<B: Binding>(binding: &B, wire: &mut KitInbox<B>) -> Vec<Kind> {
    let mut answers = Vec::new();
    let mut read = || {
        while let Some((received, receipt)) = B::Channels::try_recv(wire) {
            let _sender_gone = B::Channels::try_send(&receipt, Ok(None));
            let kind = received.frame.header.kind;
            if matches!(kind, Kind::NoReply(..) | Kind::NoOutcome(_)) {
                answers.push(kind);
            }
        }
        !answers.is_empty()
    };
    let _answered = eventually(binding, || ready(read())).await;
    binding.sleep(SETTLE).await;
    let _more = read();
    answers
}

/// A call one silo sent on for another, and gave up as it learnt how the
/// call fared, is answered to the silo that made it: refused, unless it may
/// have run.
pub async fn calls_given_up_tell_their_first_sender_whether_they_ran<H: Harness>(
    binding: H::Binding,
) {
    let (left, _right, mut third) = watched::<H>(binding.clone());
    for (fate, error) in GIVEN_UP {
        let mut call = add_one(89, Kind::Call(7));
        call.peer = Some(THIRD);
        call.header.ttl = Some(Duration::from_millis(1));
        let client = Client::new(left);
        let settling = client.settle_local(RIGHT, call, fate, RESPONSE_TIMEOUT);
        settling.await;
        let told = answers(&binding, &mut third).await;
        assert_eq!(told, [Kind::NoReply(7, error)], "{fate:?}");
    }
}

/// The outcome of a call that its silo gave up as it learnt how the call
/// fared comes once to the grain that waits for it, on another silo here.
pub async fn outcomes_of_calls_given_up_come_once<H: Harness>(binding: H::Binding) {
    let (left, _right, mut third) = watched::<H>(binding.clone());
    let client = &Client::new(left);
    claim_as(client, THIRD, ASKER).await;
    for (fate, error) in GIVEN_UP {
        let mut asked = add_one(90, Kind::Send);
        asked.continuation = Some(reported_to(ASKER, 90));
        asked.header.ttl = Some(Duration::from_millis(1));
        let settling = client.settle_local(RIGHT, asked, fate, RESPONSE_TIMEOUT);
        settling.await;
        let told = answers(&binding, &mut third).await;
        assert_eq!(told, [Kind::NoOutcome(error)], "{fate:?}");
    }
}

/// A grain hears that the call it made with `call_into` was refused when
/// the peer had no room for it, and that there is no reply when the peer
/// never told whether it took it. The outcome may still come after that,
/// and reaches the grain too.
pub async fn grains_hear_what_became_of_calls_their_peer_did_not_take<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut right, _third) = watched::<H>(binding.clone());
    let client = &Client::new(left);
    let (waiting, other) = (91, 92);
    assert_eq!(count(client, waiting).await, Ok(0));
    claim_as(client, RIGHT, other).await;
    let heard = |outcome| async move {
        ask::<_, CounterApi, _>(client, waiting, LastReport).await == Ok(Some(outcome))
    };
    let mut frame = None;
    for (taken, error) in [
        (
            Some(Err(Declined::Busy)),
            CallError::Refused(Refusal::Other),
        ),
        (Some(Err(Declined::Full)), CallError::Refused(Refusal::Full)),
        (None, CallError::NoReply),
    ] {
        let mut from = client.clone();
        let (to, reply_to) = (GrainId::new(other), GrainId::new(waiting));
        let called = CallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
            &mut from, &to, Get, &reply_to, other,
        );
        let met = meet_call(&binding, &mut right, taken);
        let (called, met) = join(called, met).await;
        assert!(called.is_ok(), "the call was handed back");
        assert!(met.is_some(), "the call never left");
        frame = met;
        // A full grain is asked again.
        let declining = pin!(async {
            loop {
                meet_call(&binding, &mut right, taken).await;
            }
        });
        // The call may be given up a response timeout after it was made.
        let hearing = pin!(async {
            eventually(&binding, || heard(Err(error))).await
                || eventually(&binding, || heard(Err(error))).await
        });
        let Either::Left((heard, _)) = select(hearing, declining).await;
        assert!(
            heard,
            "the grain never heard that its call failed with {error:?}"
        );
    }
    let mut payload = alloc::vec![0; 4];
    assert_eq!(5_u32.write(&mut payload), Some(4));
    let reported = Fingerprint::message::<Reported>();
    let mut outcome = raw::<CounterApi>(waiting, reported, Kind::Outcome, payload);
    outcome.continuation = frame.and_then(|frame| frame.continuation);
    assert_eq!(client.receive_local(RIGHT, outcome).await, Ok(()));
    assert!(
        eventually(&binding, || heard(Ok(5))).await,
        "the outcome that came late was dropped"
    );
}

/// A silo that declines a call made with `call_into`, as its grain is
/// full, leaves it to the silo that sent it to tell the grain that waits.
pub async fn silos_that_decline_a_call_give_no_outcome<H: Harness>(binding: H::Binding) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (_release, released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let gates = (Some(saves), None, None, None, None);
    let (left, _right, mut third) = watched_with::<H>(binding.clone(), tuning, gates);
    let client = &Client::new(left);
    claim_as(client, THIRD, ASKER).await;
    let full = GrainId::<CounterApi>::new(HELD);
    assert!(client.post_local(&full, Add(1)).await.is_ok());
    let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(saving, Some(HELD), "the turn never saved");
    assert!(client.post_local(&full, Add(1)).await.is_ok());
    let mut asked = add_one(HELD, Kind::Send);
    asked.continuation = Some(reported_to(ASKER, HELD));
    let declined = client.receive_local(RIGHT, asked).await;
    assert_eq!(declined, Err(Declined::Full));
    let mut told = Vec::new();
    binding.sleep(SETTLE).await;
    while let Some((received, _)) = <H::Binding as Binding>::Channels::try_recv(&mut third) {
        told.push(received.frame.header.kind);
    }
    assert_eq!(told, [], "the silo that declined the call answered it too");
}

/// A drain waits for the call made with `call_into` that a link carries, and
/// once its peer declines it, until the silo of the grain that waits took the
/// word that it was refused.
pub async fn drains_wait_for_the_outcome_of_a_call_a_peer_declines<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::default();
    let gates = (None, None, None, None, None);
    let ((left, mut right, mut third), running) =
        watched_draining::<H>(binding.clone(), Role::Host, config, Tuning::LOOSE, gates);
    let client = &Client::new(left);
    let other = 93;
    claim_as(client, RIGHT, other).await;
    claim_as(client, THIRD, ASKER).await;
    let mut from = client.clone();
    let sent = CallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut from,
        &GrainId::new(other),
        Get,
        &GrainId::new(ASKER),
        other,
    )
    .await;
    assert!(sent.is_ok(), "the call was handed back");
    let Some((_, receipt)) = <H::Binding as Binding>::Channels::recv(&mut right).await else {
        unreachable!("the silo outlives the scenario");
    };
    let mut drain = pin!(running.drain(DrainConfig::default()));
    let soon = pin!(binding.sleep(SETTLE));
    let waits = matches!(select(drain.as_mut(), soon).await, Either::Right(_));
    assert!(waits, "the drain did not wait for the call");
    let declined = Err(Declined::Busy);
    let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, declined);
    let word = pin!(<H::Binding as Binding>::Channels::recv(&mut third));
    let Either::Right((Some((received, taking)), drain)) = select(drain, word).await else {
        unreachable!("the drain returned before the word left");
    };
    let _sender_gone = <H::Binding as Binding>::Channels::try_send(&taking, Ok(None));
    assert_eq!(drain.await, Drained::default());
    let mut told = alloc::vec![received.frame.header.kind];
    while let Some((received, _)) = <H::Binding as Binding>::Channels::try_recv(&mut third) {
        told.push(received.frame.header.kind);
    }
    assert_eq!(
        told,
        [Kind::NoOutcome(CallError::Refused(Refusal::Other))],
        "what had left as the drain returned"
    );
}

/// What a fenced silo hands on to the silo that took the grain over, over a
/// link that never tells whether it took it, may have arrived: the silo's
/// undelivered hooks hear that it is lost, not that a fence held it back,
/// and the outcome of a call is no reply.
pub async fn leftovers_their_link_never_confirmed_are_lost<H: Harness>(binding: H::Binding) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let (links, _undecided) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let gates = (Some(saves), (None, Some(links)), None, None, None);
    let roles = (Role::Host, Role::Host);
    let config = fenced_config(FENCE_MARGIN);
    let (left, right, _running) =
        steered_cluster::<H>(binding.clone(), roles, None, config, tuning, gates);
    let (left, right) = (&Client::new(left), &Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(count(right, NEAR).await, Ok(0));
    let plodded = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    assert!(right.post_local(&plodded, plod).await.is_ok());
    let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(saving, Some(HELD), "the plodding turn never saved");
    let mut from = right.clone();
    let called = CallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut from,
        &plodded,
        Get,
        &GrainId::new(NEAR),
        HELD,
    )
    .await;
    assert!(called.is_ok(), "the call was handed back");
    assert!(right.post_local(&plodded, Add(10)).await.is_ok());
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    claim_as(left, LEFT, HELD).await;
    let renewed = eventually(&binding, || async {
        directory(left, Leases).await == Ok(2)
    });
    assert!(renewed.await, "the silo never renewed its lease");
    drop(release);
    binding.sleep(RESPONSE_TIMEOUT).await;
    let lost = eventually(&binding, || async {
        count(right, NEVER_RECEIVED).await == Ok(1)
    });
    assert!(lost.await, "nobody heard that the message may be lost");
    let fenced = ask::<_, TallyApi, _>(right, FENCED, Tallied).await;
    assert_eq!(fenced, Ok(0), "a message that may have arrived was fenced");
    let heard = eventually(&binding, || async {
        ask::<_, CounterApi, _>(right, NEAR, LastReport).await == Ok(Some(Err(CallError::NoReply)))
    });
    assert!(heard.await, "the outcome was not that there is no reply");
}

/// Suite message `kit.stale`, which expires as it is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.stale", reply = (), ttl = Duration::ZERO)]
pub struct Stale;

/// Grains pinned per key.
#[teatro::interface(name = "kit.stale.pinned", version = 1, key = u32, placement = Anywhere)]
pub trait PinnedApi {
    #[accepts]
    fn stale(_: Stale);
}

/// Pools of one member.
#[teatro::interface(name = "kit.stale.pooled", version = 1, key = u32, placement = Anywhere)]
pub trait PooledApi {
    #[accepts]
    fn stale(_: Stale);
}

/// Stateless grains.
#[teatro::interface(name = "kit.stale.stateless", version = 1, key = u32, placement = Worker)]
pub trait StatelessApi {
    #[accepts]
    #[query]
    fn stale(_: Stale);
}

/// A pinned grain.
#[derive(Debug, teatro::Dispatch)]
pub struct Fixture;

impl Grain for Fixture {
    type Interface = PinnedApi;
    type Error = NoReply;
}

impl Pinned for Fixture {}

impl<C> Handle<Stale, C> for Fixture {
    fn handle(&mut self, Stale: Stale, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

/// The member of a pool.
#[derive(Debug, Default, teatro::Dispatch)]
pub struct Spare;

impl Grain for Spare {
    type Interface = PooledApi;
    type Error = NoReply;
}

impl Pinned for Spare {}

impl<C> Handle<Stale, C> for Spare {
    fn handle(&mut self, Stale: Stale, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

/// A stateless grain.
#[derive(Debug, Default, teatro::Dispatch)]
pub struct Passing;

impl Grain for Passing {
    type Interface = StatelessApi;
    type Error = NoReply;
}

impl Stateless for Passing {}

impl<C> Query<Stale, C> for Passing {
    fn query(&self, Stale: Stale, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

/// A silo without a network that hosts them.
struct Pantry<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    pinned: Host<PinnedApi, Self>,
    pooled: Host<PooledApi, Self>,
    stateless: Host<StatelessApi, Self>,
}

impl<B: Binding> fmt::Debug for Pantry<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Pantry")
    }
}

impl<B: Binding> Silo for Pantry<B> {
    type Binding = B;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(impl<B: Binding> Pantry<B> {
    SpawnApi<LocalTask> => spawner,
    PinnedApi => pinned,
    PooledApi => pooled,
    StatelessApi => stateless,
});

/// What a call of [`Stale`] to a grain of `J` comes to.
async fn stale<B, J>(client: &Client<Pantry<B>>) -> Result<(), CallError>
where
    B: Binding + SpawnLocal,
    J: teatro::Receives<Stale>
        + teatro::GrainInterface<
            Key = u32,
            Placement: teatro_silo::Sends<Pantry<B>, J, Stale>
                           + teatro_silo::Awaits<Pantry<B>, J, Stale>,
        >,
    Pantry<B>: teatro_silo::Route<J>,
{
    match client.request_local(&GrainId::<J>::new(1), Stale).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(undelivered) => Err(undelivered.error()),
    }
}

/// A call that expired before its turn was refused, whichever kind of
/// grain it is for: none of its turns started.
pub async fn expired_calls_are_refused_by_every_kind_of_grain<H: Harness>(binding: H::Binding) {
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let pool = PoolConfig::builder().members(NonZeroUsize::MIN).build();
    let silo: &'static Pantry<H::Binding> = Box::leak(Box::new(Pantry {
        binding,
        config: SiloConfig::default(),
        spawner: local::spawner(&mut boot, config()),
        pinned: local::pin(&mut boot, config(), [(1, Fixture)]),
        pooled: local::pool::<Spare, _>(&mut boot, pool, [1]),
        stateless: local::host_stateless::<Passing, _>(&mut boot, config()),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    let client = &Client::new(silo);
    let refused = Err(CallError::Refused(Refusal::Other));
    assert_eq!(stale::<_, PinnedApi>(client).await, refused);
    assert_eq!(stale::<_, PooledApi>(client).await, refused);
    assert_eq!(stale::<_, StatelessApi>(client).await, refused);
}
