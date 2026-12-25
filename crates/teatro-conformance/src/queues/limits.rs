//! Scenarios for a silo whose ingress holds as many requests of its peers as
//! it may: it refuses their calls, has their one-way messages and outcomes
//! wait, and lets every reply pass.

use alloc::boxed::Box;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::SpawnLocal;

use super::Full;
use super::IDLE;
use super::Sender;
use super::comes;
use super::decided;
use super::offering;
use super::outcome;
use super::reaches_link;
use super::read;
use super::sends::sends;
use super::told;
use crate::CLAIMED;
use crate::CounterApi;
use crate::HELD;
use crate::Harness;
use crate::Holding;
use crate::Kind;
use crate::Kit;
use crate::KitFrame;
use crate::KitPeer;
use crate::LEFT;
use crate::LastReport;
use crate::NEVER_RECEIVED;
use crate::REFUSED;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Role;
use crate::SETTLE;
use crate::SaveGate;
use crate::THIRD;
use crate::Tuning;
use crate::add_one;
use crate::advertised;
use crate::ask;
use crate::claim_as;
use crate::count;
use crate::drains::SAVING_LATER;
use crate::drains::cut_short;
use crate::drains::drained_while_held_retires;
use crate::drains::firing;
use crate::ended_within;
use crate::eventually;
use crate::once;
use crate::refusals::in_time;
use crate::save_gate;
use crate::steered_cluster;
use crate::watched_holding;

/// How silos join whose ingress holds one request of their peers and one
/// outcome at most, and that offer `offers` at a time to a full grain.
fn holding_one(offers: usize) -> ClusterConfig {
    ClusterConfig {
        ingress_requests: Capacity::ONE,
        ..offering(offers)
    }
}

/// A frame telling counter `key` to add one, sent as `kind` and offered with
/// `leave` to wait for room.
fn offer(key: u32, kind: Kind, leave: Duration) -> KitFrame {
    let mut offer = add_one(key, kind);
    offer.header.leave = Some(leave);
    offer
}

/// Whether `handed` is still without an answer after a while.
async fn waits<B: Binding, F: Future + Unpin>(binding: &B, handed: &mut F) -> bool {
    ended_within(binding, SETTLE, handed).await.is_none()
}

/// While the ingress of `silo` holds as many requests as it may, `peer` hands
/// it one of each kind for counter [`IDLE`]. Returns the one-way message, which
/// waits.
async fn at_the_limit<B: Binding + SpawnLocal>(
    binding: &B,
    silo: &Client<Kit<B>>,
    peer: KitPeer,
) -> impl Future<Output = Result<(), Declined>> + Unpin {
    let call = silo.receive_local(peer, add_one(IDLE, Kind::Call(901)));
    assert_eq!(
        in_time(binding, "the call", call).await,
        Err(Declined::Busy)
    );
    let mut sent = Box::pin(silo.receive_local(peer, add_one(IDLE, Kind::Send)));
    let late = silo.receive_local(peer, offer(IDLE, Kind::Call(902), RESPONSE_TIMEOUT));
    assert_eq!(
        in_time(binding, "the offered call", late).await,
        Err(Declined::Busy)
    );
    let reported = silo.receive_local(peer, outcome(IDLE));
    assert_eq!(in_time(binding, "the outcome", reported).await, Ok(()));
    let reply = silo.receive_local(peer, add_one(IDLE, Kind::Reply(999)));
    assert_eq!(in_time(binding, "the reply", reply).await, Ok(()));
    assert!(waits(binding, &mut sent).await, "the message had no place");
    sent
}

/// A silo that holds as many requests of its peers as it may, whether they are
/// offered to a full grain or wait for the claim of one that starts, refuses
/// another call at once, takes another one-way message once it holds fewer, and
/// lets outcomes and replies pass.
pub async fn requests_past_the_limit_of_an_ingress_wait_or_are_refused<H: Harness>(
    binding: H::Binding,
) {
    for kind in [Kind::Call(900), Kind::Send] {
        let full = Full::new::<H>(&binding, Role::Remote, holding_one(1)).await;
        let holder = offer(HELD, kind, RESPONSE_TIMEOUT);
        holds_the_only_place(&binding, &full.right, holder, full.release).await;
    }
    let (entered, _entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let claims = SaveGate {
        entered,
        release: released,
    };
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        holding_one(1),
        Tuning::LOOSE,
        (None, (None, None), None, Some(claims), None),
    );
    let right = &Client::new(&right);
    advertised(&binding, &Client::new(&left)).await;
    assert_eq!(count(right, IDLE).await, Ok(0));
    let holder = add_one(CLAIMED, Kind::Call(900));
    holds_the_only_place(&binding, right, holder, release).await;
}

/// `silo` takes nothing more while `holder`, which [`LEFT`] hands it, waits for
/// `release` to be dropped, and takes what waited then.
async fn holds_the_only_place<B: Binding + SpawnLocal>(
    binding: &B,
    silo: &Client<Kit<B>>,
    holder: KitFrame,
    release: Sender<B, ()>,
) {
    let mut holds = Box::pin(silo.receive_local(LEFT, holder));
    assert!(once(&mut holds).await.is_pending());
    let sent = at_the_limit(binding, silo, LEFT).await;
    assert!(once(&mut holds).await.is_pending(), "it held no place");
    drop(release);
    assert_eq!(in_time(binding, "the first one", holds).await, Ok(()));
    assert_eq!(in_time(binding, "the message", sent).await, Ok(()));
    assert_eq!(count(silo, IDLE).await, Ok(1), "a refused call ran");
}

/// A request that a silo sends on to another counts among those its ingress
/// holds until its link took it, although its sender heard before that the silo
/// answers for it.
pub async fn requests_sent_on_count_until_they_left<H: Harness>(binding: H::Binding) {
    let key = 172;
    let (gate, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let ((left, _right, _third), _running) = watched_holding::<H>(
        binding.clone(),
        Role::Host,
        holding_one(1),
        Tuning::LOOSE,
        (None, None, None, None, None),
        Some(Holding::Abreast(gate)),
    );
    let left = &Client::new(&left);
    claim_as(left, RIGHT, key).await;
    assert_eq!(count(left, IDLE).await, Ok(0));
    let sent_on = left.receive_local(THIRD, add_one(key, Kind::Send));
    assert_eq!(in_time(&binding, "sending on", sent_on).await, Ok(()));
    let leaving = reaches_link(&binding, &mut held).await;
    let sent = at_the_limit(&binding, left, THIRD).await;
    decided(&leaving, true);
    assert_eq!(in_time(&binding, "the message", sent).await, Ok(()));
    assert_eq!(count(left, IDLE).await, Ok(1), "a refused call ran");
}

/// A silo that holds as many outcomes from its peers as it may takes another
/// once it holds fewer, and takes their requests and replies meanwhile.
pub async fn outcomes_past_the_limit_of_an_ingress_hold_up_no_request<H: Harness>(
    binding: H::Binding,
) {
    let full = Full::new::<H>(&binding, Role::Remote, holding_one(1)).await;
    let right = &full.right;
    let mut holds = Box::pin(right.receive_local(LEFT, outcome(HELD)));
    assert!(once(&mut holds).await.is_pending());
    let mut second = Box::pin(right.receive_local(LEFT, outcome(IDLE)));
    assert!(once(&mut second).await.is_pending());
    for kind in [Kind::Call(901), Kind::Send, Kind::Reply(999)] {
        // The mailbox may still hold the one before.
        let handed = right.receive_local(LEFT, offer(IDLE, kind, RESPONSE_TIMEOUT));
        assert_eq!(in_time(&binding, "a frame", handed).await, Ok(()));
    }
    assert!(waits(&binding, &mut second).await, "it had no place");
    assert!(once(&mut holds).await.is_pending(), "it held no place");
    drop(full.release);
    assert_eq!(in_time(&binding, "the first one", holds).await, Ok(()));
    assert_eq!(in_time(&binding, "the second one", second).await, Ok(()));
    assert_eq!(count(right, IDLE).await, Ok(2));
    let reported = ask::<_, CounterApi, _>(right, IDLE, LastReport).await;
    assert_eq!(reported, Ok(Some(Ok(1))));
}

/// A one-way message that waits for an ingress to hold fewer requests comes
/// back as full once its leave ends, for its sender to offer it again, and is
/// refused once it expired. Neither arrives, and what is offered again does.
pub async fn sends_past_the_limit_of_an_ingress_end_with_their_time<H: Harness>(
    binding: H::Binding,
) {
    let full = Full::new::<H>(&binding, Role::Remote, holding_one(1)).await;
    let right = &full.right;
    let holder = offer(HELD, Kind::Send, RESPONSE_TIMEOUT);
    let mut holds = Box::pin(right.receive_local(LEFT, holder));
    assert!(once(&mut holds).await.is_pending());
    let leaving = right.receive_local(LEFT, offer(IDLE, Kind::Send, SETTLE));
    let mut expiring = add_one(IDLE, Kind::Send);
    expiring.header.ttl = Some(SETTLE / 2);
    let expiring = right.receive_local(LEFT, expiring);
    let gone = offer(IDLE, Kind::Send, Duration::ZERO);
    let gone = right.receive_local(LEFT, gone);
    let started = binding.now();
    let leaving = async { (leaving.await, binding.now().saturating_sub(started)) };
    let ended = in_time(&binding, "their time", join(leaving, join(expiring, gone)));
    let ((left, waited), (expired, gone)) = ended.await;
    assert_eq!(left, Err(Declined::Full));
    assert!(waited >= SETTLE, "it came back after {waited:?}");
    assert_eq!(expired, Err(Declined::Busy));
    assert_eq!(gone, Err(Declined::Full));
    assert!(once(&mut holds).await.is_pending(), "it held no place");
    let again = right.receive_local(LEFT, offer(IDLE, Kind::Send, RESPONSE_TIMEOUT));
    drop(full.release);
    assert_eq!(in_time(&binding, "the last one", again).await, Ok(()));
    assert_eq!(count(right, IDLE).await, Ok(1), "one that ended arrived");
}

/// A message set aside while the ingress of its silo holds as many as it may
/// waits no longer than one that is not: what is left of the response timeout
/// is all it has once it is let through, to a full grain or to one that waits
/// for its claim.
pub async fn messages_let_through_by_an_ingress_wait_one_response_timeout_in_all<H: Harness>(
    binding: H::Binding,
) {
    let full = Full::new::<H>(&binding, Role::Remote, holding_one(1)).await;
    waits_out_the_timeout(&binding, &full.right, || outcome(HELD)).await;
    let (entered, _entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (_release, released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let claims = SaveGate {
        entered,
        release: released,
    };
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        holding_one(1),
        Tuning::LOOSE,
        (None, (None, None), None, Some(claims), None),
    );
    let right = &Client::new(&right);
    advertised(&binding, &Client::new(&left)).await;
    assert_eq!(count(right, IDLE).await, Ok(0));
    waits_out_the_timeout(&binding, right, || add_one(CLAIMED, Kind::Send)).await;
}

/// Hand `silo` two frames for a grain that takes none, the second of which
/// waits until the first expires, and is let through then. It is declined one
/// response timeout after it came.
async fn waits_out_the_timeout<B: Binding + SpawnLocal>(
    binding: &B,
    silo: &Client<Kit<B>>,
    frame: impl Fn() -> KitFrame,
) {
    let mut expiring = frame();
    expiring.header.ttl = Some(RESPONSE_TIMEOUT * 3 / 4);
    let mut holds = Box::pin(silo.receive_local(LEFT, expiring));
    assert!(once(&mut holds).await.is_pending());
    let started = binding.now();
    let second = async {
        let told = silo.receive_local(LEFT, frame()).await;
        (told, binding.now().saturating_sub(started))
    };
    let (first, (second, waited)) = in_time(binding, "their time", join(holds, second)).await;
    assert_eq!(first, Err(Declined::Busy));
    assert_eq!(second, Err(Declined::Busy));
    assert!(
        waited >= RESPONSE_TIMEOUT && waited < RESPONSE_TIMEOUT * 3 / 2,
        "it was declined after {waited:?}"
    );
}

/// A message set aside by the ingress of a silo that sends it on, whether the
/// silo hosts such grains or not, is given up one response timeout after it
/// came when it cannot leave.
pub async fn messages_let_through_to_another_silo_leave_within_one_response_timeout<H: Harness>(
    binding: H::Binding,
) {
    let (own, sent_on) = (172, 173);
    for role in [Role::Host, Role::Remote] {
        let (gate, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
        let config = ClusterConfig {
            in_flight: Capacity::ONE,
            ..holding_one(1)
        };
        let ((left, mut right, _third), _running) = watched_holding::<H>(
            binding.clone(),
            role,
            config,
            Tuning::LOOSE,
            (None, None, None, None, None),
            Some(Holding::Abreast(gate)),
        );
        let left = &Client::new(&left);
        claim_as(left, RIGHT, own).await;
        claim_as(left, RIGHT, sent_on).await;
        let mut first = pin!(sends(left, own, 1));
        let reaching = Box::pin(reaches_link(&binding, &mut held));
        let Either::Right((leaving, _)) = select(first.as_mut(), reaching).await else {
            unreachable!("the message left before its link took it");
        };
        let mut expiring = add_one(sent_on, Kind::Send);
        expiring.header.ttl = Some(RESPONSE_TIMEOUT * 3 / 4);
        let expiring = left.receive_local(THIRD, expiring);
        assert_eq!(in_time(&binding, "sending on", expiring).await, Ok(()));
        let mut aside = Box::pin(left.receive_local(THIRD, add_one(sent_on, Kind::Send)));
        assert!(waits(&binding, &mut aside).await, "it had a place");
        binding.sleep(RESPONSE_TIMEOUT * 3 / 2).await;
        assert_eq!(in_time(&binding, "the message", aside).await, Ok(()));
        decided(&leaving, true);
        told::<H::Binding>(comes(&binding, &mut right).await, Ok(()));
        let late = <H::Binding as Binding>::Channels::recv(&mut held);
        let late = ended_within(&binding, SETTLE, late).await;
        assert!(late.is_none(), "it left late from a silo that is {role:?}");
    }
}

/// The messages that a silo offers to a full grain, more at a time than the
/// ingress of its silo holds, arrive once each when the grain has room, those
/// too that were set aside until their leave ended, and offered again.
pub async fn offers_past_the_limit_of_an_ingress_arrive_once<H: Harness>(binding: H::Binding) {
    const SENT: u32 = 5;
    let mut full = Full::new::<H>(&binding, Role::Remote, holding_one(3)).await;
    let (ref left, ref right) = (full.left, full.right);
    let sending = join_all((0..SENT).map(|_| sends(left, HELD, 1)));
    let releasing = async {
        // One comes first, and three are offered.
        read(&binding, &mut full.seen, 4).await;
        let one_holds_the_place = eventually(&binding, || async {
            let call = add_one(IDLE, Kind::Call(901));
            right.receive_local(LEFT, call).await == Err(Declined::Busy)
        });
        assert!(one_holds_the_place.await, "they took no place");
        // Each is offered again.
        read(&binding, &mut full.seen, 3).await;
        drop(full.release);
    };
    let (sent, ()) = join(sending, releasing).await;
    assert!(sent.iter().all(|sent| *sent), "{sent:?}");
    let arrived = eventually(&binding, || async {
        count(right, HELD).await == Ok(SENT + 2)
    });
    assert!(arrived.await, "{:?} arrived", count(right, HELD).await);
    binding.sleep(SETTLE).await;
    assert_eq!(count(right, HELD).await, Ok(SENT + 2), "one came twice");
}

/// A drain of a silo whose ingress holds as many requests and outcomes as it
/// may ends once those that wait went on, and each arrives, at home, or is
/// reported.
pub async fn drains_lose_nothing_past_the_limit_of_an_ingress<H: Harness>(binding: H::Binding) {
    const SENT: u32 = 4;
    let mut full = Full::new::<H>(&binding, Role::Host, holding_one(1)).await;
    let (ref left, ref right) = (full.left, full.right);
    assert!(sends(left, HELD, 1).await);
    // It came back, and holds the only place now that it is offered.
    read(&binding, &mut full.seen, 2).await;
    let mut first = Box::pin(right.receive_local(LEFT, outcome(HELD)));
    assert!(once(&mut first).await.is_pending());
    let mut second = Box::pin(right.receive_local(LEFT, outcome(IDLE)));
    for _ in 0..SENT {
        assert!(sends(left, IDLE, 1).await);
    }
    read(&binding, &mut full.seen, 4).await;
    assert!(waits(&binding, &mut second).await, "it had no place");
    assert_eq!(count(right, IDLE).await, Ok(0), "they had a place");
    let drained = full.running.drain(DrainConfig::default());
    let releasing = async { drop(full.release) };
    let draining = in_time(&binding, "the drain", join(drained, releasing));
    let ((drained, ()), outcomes) = join(draining, join(first, second)).await;
    assert!(drained.is_clean(), "{drained:?}");
    for told in [outcomes.0, outcomes.1] {
        assert_ne!(told, Err(Declined::Unknown));
    }
    let settled = eventually(&binding, || async {
        let arrived = count(left, IDLE).await.unwrap_or_default();
        let refused = count(left, REFUSED).await.unwrap_or_default();
        let lost = count(left, NEVER_RECEIVED).await.unwrap_or_default();
        arrived + refused + lost == SENT
    });
    assert!(settled.await, "{:?} arrived", count(left, IDLE).await);
    let held = eventually(&binding, || async { count(left, HELD).await == Ok(3) });
    assert!(held.await, "{:?} arrived", count(left, HELD).await);
}

/// Once a drain ran out of time and has the silo take no more messages, one
/// that waits for its ingress to hold fewer requests waits no longer: its
/// sender hears to look for the grain elsewhere.
pub async fn messages_past_the_limit_of_an_ingress_leave_with_its_drain<H: Harness>(
    binding: H::Binding,
) {
    let key = 172;
    let (gate, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let ((left, _right, _third), running) = watched_holding::<H>(
        binding.clone(),
        Role::Host,
        holding_one(1),
        Tuning::LOOSE,
        (None, None, None, None, None),
        Some(Holding::Abreast(gate)),
    );
    let left = &Client::new(&left);
    claim_as(left, RIGHT, key).await;
    let sent_on = left.receive_local(THIRD, add_one(key, Kind::Send));
    assert_eq!(in_time(&binding, "sending on", sent_on).await, Ok(()));
    let leaving = reaches_link(&binding, &mut held).await;
    let mut sent = Box::pin(left.receive_local(THIRD, add_one(IDLE, Kind::Send)));
    assert!(waits(&binding, &mut sent).await, "it had a place");
    let config = DrainConfig::builder().window(Some(SETTLE)).build();
    let telling = async {
        // The one sent on still holds the only place.
        let told = in_time(&binding, "the message", sent).await;
        decided(&leaving, true);
        told
    };
    let draining = join(running.drain(config), telling);
    let (drained, told) = in_time(&binding, "the drain", draining).await;
    assert!(drained.cut_short, "{drained:?}");
    assert_eq!(told, Err(Declined::Fenced(Duration::ZERO)));
}

/// A firing that waits for the ingress of its draining silo to hold fewer
/// requests, and is taken in then for a retiring grain that no other silo
/// hosts, is no loss of the drain either, and does not make it wait for a
/// host. Any other message in its place is one, and does.
pub async fn drains_give_up_firings_past_the_limit_of_their_ingress<H: Harness>(
    binding: H::Binding,
) {
    let (drained, took) = set_aside_by_the_last_host::<H>(&binding, firing(HELD)).await;
    assert_eq!(drained, Drained::default());
    assert!(took < RESPONSE_TIMEOUT / 2, "the drain waited {took:?}");
    let message = add_one(HELD, Kind::Send);
    let (drained, took) = set_aside_by_the_last_host::<H>(&binding, message).await;
    assert_eq!(drained, cut_short(0));
    assert!(took >= RESPONSE_TIMEOUT * 3 / 4, "it waited only {took:?}");
}

/// Drain the only silo that hosts counters while its counter [`HELD`] retires,
/// having its ingress set `frame` aside meanwhile, until the link of the
/// message that holds the only place takes that one. Returns how the drain
/// ended, and how long it took once the counter retired.
async fn set_aside_by_the_last_host<H: Harness>(
    binding: &H::Binding,
    frame: KitFrame,
) -> (Drained, Duration) {
    let key = 172;
    let (saves, gated) = save_gate::<H::Binding>();
    let (gate, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let ((left, mut right, _third), running) = watched_holding::<H>(
        binding.clone(),
        Role::Host,
        holding_one(1),
        SAVING_LATER,
        (Some(saves), None, None, None, None),
        Some(Holding::Abreast(gate)),
    );
    let left = &Client::new(&left);
    claim_as(left, RIGHT, key).await;
    let sent_on = left.receive_local(THIRD, add_one(key, Kind::Send));
    assert_eq!(in_time(binding, "sending on", sent_on).await, Ok(()));
    let leaving = reaches_link(binding, &mut held).await;
    let send = async || {
        let mut aside = Box::pin(left.receive_local(THIRD, frame));
        assert!(waits(binding, &mut aside).await, "it had a place");
        decided(&leaving, true);
        told::<H::Binding>(comes(binding, &mut right).await, Ok(()));
        assert_eq!(in_time(binding, "the message", aside).await, Ok(()));
    };
    drained_while_held_retires(binding, left, &running, gated, send).await
}
