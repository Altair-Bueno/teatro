//! Scenarios for the one-way messages to a full grain on another silo: they
//! wait on the silo that sent them, in the same queue as the calls to that
//! grain, and each arrives or is reported once.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::CallError;
use teatro::CallInto;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Fate;
use teatro::system::OneWayId;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::Loss;
use teatro_silo::SpawnLocal;

use super::AGAIN;
use super::Came;
use super::Full;
use super::IDLE;
use super::MARGIN;
use super::SentOn;
use super::TIGHT;
use super::answered;
use super::comes;
use super::decided;
use super::fill_at_home;
use super::full;
use super::offering;
use super::outcome;
use super::reaches_link;
use super::read;
use super::stays_quiet;
use super::told;
use super::wired;
use crate::Add;
use crate::CounterApi;
use crate::Ear;
use crate::Get;
use crate::HELD;
use crate::Harness;
use crate::Holding;
use crate::Kind;
use crate::Kit;
use crate::LEFT;
use crate::Lapse;
use crate::LastReport;
use crate::Lasting;
use crate::NEVER_RECEIVED;
use crate::Plod;
use crate::REFUSED;
use crate::REMINDER_PERIOD;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Reported;
use crate::Role;
use crate::SETTLE;
use crate::SaveGate;
use crate::THIRD;
use crate::Tuning;
use crate::add_one;
use crate::adding;
use crate::ask;
use crate::claim_as;
use crate::count;
use crate::counter_key;
use crate::directory;
use crate::disarm;
use crate::drains::lets_go;
use crate::eventually;
use crate::executor::Shuttable;
use crate::executor::Shutting;
use crate::executor::expiring;
use crate::hosted;
use crate::once;
use crate::refusals::in_time;
use crate::reminders_gone;
use crate::reminders_held;
use crate::reminders_stored;
use crate::time;
use crate::tuned_cluster;
use crate::watched_as;
use crate::watched_draining;
use crate::watched_holding;

/// The counter that hears of the calls made with `call_into`.
const ASKER: u32 = 162;

/// Whether a one-way message adding `n` to counter `key` left `client`.
pub(super) async fn sends<B: Binding + SpawnLocal>(
    client: &Client<Kit<B>>,
    key: u32,
    n: u32,
) -> bool {
    let counter = GrainId::<CounterApi>::new(key);
    client.post_local(&counter, Add(n)).await.is_ok()
}

/// What the frame of `came` adds, which is offered with leave to wait.
fn offered<B: Binding>(came: &Came<B>) -> &[u8] {
    let (frame, _) = came;
    assert!(frame.header.leave.is_some(), "it left without a turn");
    &frame.payload
}

/// One-way messages to a full grain take none of the places of those to an
/// idle grain on the same silo, and each arrives once there is room.
pub async fn sends_to_a_full_grain_hold_up_no_idle_grain<H: Harness>(binding: H::Binding) {
    const SENT: u32 = 4;
    let config = ClusterConfig {
        in_flight: Capacity::ONE,
        ..offering(1)
    };
    let mut full = Full::new::<H>(&binding, Role::Remote, config).await;
    let (ref left, ref right) = (full.left, full.right);
    let sending = pin!(join_all((0..SENT).map(|_| sends(left, HELD, 1))));
    let passing = pin!(async {
        // The first came once, and again with a turn.
        read(&binding, &mut full.seen, 2).await;
        for _ in 0..2 {
            let sent = in_time(&binding, "sending to the idle grain", sends(left, IDLE, 1));
            assert!(sent.await, "the message to the idle grain came back");
        }
    });
    let (sent, ()) = join(sending, async {
        passing.await;
        drop(full.release);
    })
    .await;
    assert!(sent.iter().all(|sent| *sent), "{sent:?}");
    let arrived = eventually(&binding, || async {
        count(right, HELD).await == Ok(SENT + 2)
    });
    assert!(arrived.await, "{:?} arrived", count(right, HELD).await);
    assert_eq!(count(right, IDLE).await, Ok(2));
}

/// A one-way message that a full grain gave back is offered before the calls
/// and the one-way messages that came after it, whose senders wait until it is
/// their turn.
pub async fn sends_to_a_full_grain_take_turns_with_calls<H: Harness>(binding: H::Binding) {
    let key = 163;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Remote, offering(1), key).await;
    assert!(sends(left, key, 1).await);
    let first = told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
    assert_eq!(first.header.leave, None, "it had leave at first");
    let offer = comes(&binding, &mut right).await;
    // Now the queue exists, and the others wait.
    let mut second = Box::pin(sends(left, key, 2));
    let mut third = Box::pin(ask::<_, CounterApi, _>(left, key, Add(3)));
    let mut fourth = Box::pin(sends(left, key, 4));
    assert!(once(&mut second).await.is_pending());
    assert!(once(&mut third).await.is_pending());
    assert!(once(&mut fourth).await.is_pending());
    assert!(stays_quiet(&binding, &mut right).await, "one had no turn");
    let playing = async {
        let mut offer = offer;
        let mut came = Vec::new();
        loop {
            came.push(offered::<H::Binding>(&offer).to_vec());
            assert!(stays_quiet(&binding, &mut right).await, "two had a turn");
            let frame = told::<H::Binding>(offer, Ok(()));
            if matches!(frame.header.kind, Kind::Call(_)) {
                answered(left, RIGHT, &frame, 3).await;
            }
            if came.len() == 4 {
                break;
            }
            offer = comes(&binding, &mut right).await;
        }
        assert_eq!(came[0], 1_u32.to_le_bytes(), "the first had to wait");
        came.sort_unstable();
        assert_eq!(came, [1_u32, 2, 3, 4].map(|n| n.to_le_bytes().to_vec()));
    };
    let senders = join(join(second, fourth), third);
    let (((second, fourth), third), ()) = join(senders, playing).await;
    assert_eq!((second, third, fourth), (true, Ok(3), true));
    assert!(stays_quiet(&binding, &mut right).await, "one came twice");
}

/// The sender of a one-way message that goes away while it waits for its turn
/// takes the message with it, and leaves the turn to the next.
pub async fn senders_that_leave_the_queue_take_no_turn<H: Harness>(binding: H::Binding) {
    let key = 164;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Remote, offering(1), key).await;
    assert!(sends(left, key, 1).await);
    told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
    let offer = comes(&binding, &mut right).await;
    let mut leaving = Box::pin(sends(left, key, 2));
    let mut last = Box::pin(sends(left, key, 3));
    for _ in 0..2 {
        assert!(once(&mut leaving).await.is_pending());
        assert!(once(&mut last).await.is_pending());
        binding.sleep(SETTLE).await;
    }
    drop(leaving);
    told::<H::Binding>(offer, Ok(()));
    let (sent, offer) = join(last, comes(&binding, &mut right)).await;
    assert!(sent, "the last message came back");
    assert_eq!(offered::<H::Binding>(&offer), 3_u32.to_le_bytes());
    told::<H::Binding>(offer, Ok(()));
    assert!(stays_quiet(&binding, &mut right).await, "one left late");
}

/// One-way messages waiting for a full grain follow it to the silo that took it
/// over from a fenced one, a few at a time.
pub async fn waiting_sends_follow_a_grain_a_fenced_silo_lost<H: Harness>(binding: H::Binding) {
    let key = 165;
    let (ref left, mut right, mut third) =
        wired::<H>(&binding, Role::Remote, offering(1), key).await;
    for n in 1..=3 {
        assert!(sends(left, key, n).await);
    }
    for _ in 0..3 {
        told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
    }
    let offer = comes(&binding, &mut right).await;
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    claim_as(left, THIRD, key).await;
    told::<H::Binding>(offer, Err(Declined::Fenced(Duration::from_millis(1))));
    let mut came = Vec::new();
    for _ in 1..=3 {
        let offer = comes(&binding, &mut third).await;
        came.push(offered::<H::Binding>(&offer).to_vec());
        assert!(stays_quiet(&binding, &mut third).await, "two had a turn");
        told::<H::Binding>(offer, Ok(()));
    }
    came.sort_unstable();
    assert_eq!(came, [1_u32, 2, 3].map(|n| n.to_le_bytes().to_vec()));
    assert!(stays_quiet(&binding, &mut right).await, "one went back");
    assert!(stays_quiet(&binding, &mut third).await, "one came twice");
}

/// One-way messages waiting for a full grain arrive once each although the silo
/// of that grain drains, at the grain's next activation at home.
pub async fn sends_waiting_for_a_full_grain_follow_it_home_from_a_drained_silo<H: Harness>(
    binding: H::Binding,
) {
    const SENT: u32 = 5;
    let mut full = Full::new::<H>(&binding, Role::Host, offering(2)).await;
    let left = &full.left;
    assert!(sends(left, HELD, 1).await);
    // It came back, and has a turn, so the others wait.
    read(&binding, &mut full.seen, 2).await;
    let sent = join_all((1..SENT).map(|_| sends(left, HELD, 1)));
    let draining = async {
        let drained = full.running.drain(DrainConfig::default());
        let releasing = async { drop(full.release) };
        in_time(&binding, "the drain", join(drained, releasing))
            .await
            .0
    };
    let (sent, drained) = join(sent, draining).await;
    assert!(drained.is_clean(), "{drained:?}");
    assert!(sent.iter().all(|sent| *sent), "{sent:?}");
    let arrived = eventually(&binding, || async {
        count(left, HELD).await == Ok(SENT + 2)
    });
    assert!(arrived.await, "{:?} arrived", count(left, HELD).await);
    binding.sleep(SETTLE).await;
    assert_eq!(count(left, HELD).await, Ok(SENT + 2), "one came twice");
}

/// A one-way message waiting for a full grain that moved to its sender's silo
/// arrives there once it has room, and is reported refused, without arriving,
/// when it stays full.
pub async fn waiting_sends_wait_for_room_at_home_too<H: Harness>(binding: H::Binding) {
    for served in [true, false] {
        let (entered, mut entering) =
            <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
        let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
        let saves = SaveGate {
            entered,
            release: released,
        };
        let gates = (Some(saves), None, None, None, None);
        let (left, mut right, _third) =
            watched_as::<H>(binding.clone(), Role::Host, offering(1), TIGHT, gates);
        let left = &Client::new(&left);
        claim_as(left, RIGHT, HELD).await;
        assert!(sends(left, HELD, 1).await);
        told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        let offer = comes(&binding, &mut right).await;
        assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
        fill_at_home(left, &mut entering).await;
        told::<H::Binding>(offer, Err(Declined::Fenced(Duration::from_millis(1))));
        let full = if served {
            SETTLE
        } else {
            RESPONSE_TIMEOUT * 3 / 2
        };
        binding.sleep(full).await;
        drop(release);
        let expected = Ok(if served { 3 } else { 2 });
        let ended = eventually(&binding, || async { count(left, HELD).await == expected });
        assert!(ended.await, "served: {served}");
        binding.sleep(SETTLE).await;
        assert_eq!(count(left, HELD).await, expected, "served: {served}");
        // The fence came before the full grain.
        let given_up = Ok(u32::from(!served));
        assert_eq!(count(left, REFUSED).await, given_up, "served: {served}");
        assert_eq!(super::full(left).await, given_up, "served: {served}");
    }
}

/// A silo that drains waits for the one-way messages of its own that a full
/// grain gave back, whether they wait or are offered, and says that it was cut
/// short when its window passed first.
pub async fn drains_wait_for_sends_to_a_full_grain<H: Harness>(binding: H::Binding) {
    for window in [None, Some(SETTLE)] {
        let key = 166;
        let gates = (None, None, None, None, None);
        let ((left, mut right, _third), running) = watched_draining::<H>(
            binding.clone(),
            Role::Remote,
            offering(1),
            Tuning::LOOSE,
            gates,
        );
        let left = &Client::new(&left);
        claim_as(left, RIGHT, key).await;
        for n in 1..=2 {
            assert!(sends(left, key, n).await);
        }
        for _ in 0..2 {
            told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        }
        let offer = comes(&binding, &mut right).await;
        let mut draining = Box::pin(running.drain(DrainConfig { window }));
        if window.is_some() {
            let drained = in_time(&binding, "the drain", draining).await;
            assert!(drained.cut_short, "{drained:?}");
            continue;
        }
        let waits = pin!(binding.sleep(SETTLE));
        let waits = matches!(select(&mut draining, waits).await, Either::Right(_));
        assert!(waits, "the drain did not wait for the one that waits");
        told::<H::Binding>(offer, Ok(()));
        let coming = pin!(comes(&binding, &mut right));
        let Either::Right((offer, _)) = select(&mut draining, coming).await else {
            unreachable!("the drain did not wait for the one it let go");
        };
        // The ingress keeps nothing now: only the offer is left.
        let waits = pin!(binding.sleep(SETTLE));
        let waits = matches!(select(&mut draining, waits).await, Either::Right(_));
        assert!(waits, "the drain did not wait for the one that is offered");
        told::<H::Binding>(offer, Ok(()));
        let drained = in_time(&binding, "the drain", draining).await;
        assert!(drained.is_clean(), "{drained:?}");
    }
}

/// A firing that waits in line behind a one-way message to a full grain as the
/// drain begins is no loss, once that message arrived and the silo of the
/// grain, the last that hosted it, drains too: nor does the drain wait for a
/// host.
pub async fn drains_give_up_firings_that_wait_for_a_full_grain<H: Harness>(binding: H::Binding) {
    let gates = (None, None, None, None, None);
    let ((left, mut right, _third), running) = watched_draining::<H>(
        binding.clone(),
        Role::Host,
        offering(1),
        Tuning::LOOSE,
        gates,
    );
    let left = &Client::new(&left);
    claim_as(left, RIGHT, HELD).await;
    assert!(sends(left, HELD, 1).await);
    told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
    let offer = comes(&binding, &mut right).await;
    time(left, HELD, "once", adding(REMINDER_PERIOD, None, 2)).await;
    let (firing, receipt) = comes(&binding, &mut right).await;
    assert!(firing.continuation.is_some(), "it is no firing");
    disarm(&binding, left, HELD, "once").await;
    told::<H::Binding>((firing, receipt), Err(Declined::Full));
    let interface = Fingerprint::interface::<CounterApi>();
    let leaving = async {
        let withdrawn = eventually(&binding, || async { !hosted(left, interface, 0).await });
        assert!(withdrawn.await, "the draining silo still hosts counters");
        lets_go(left, interface, counter_key(HELD)).await;
        told::<H::Binding>(offer, Ok(()));
        binding.now()
    };
    let (drained, started) = join(running.drain(DrainConfig::default()), leaving).await;
    let took = binding.now().saturating_sub(started);
    assert!(drained.is_clean(), "{drained:?}");
    assert!(took < RESPONSE_TIMEOUT / 2, "the drain waited {took:?}");
}

/// A drain waits for a one-way message that was offered to a full grain
/// although its receipt is late, past the end of its leave. One that comes back
/// so late is offered no more, and is reported once, refused.
pub async fn sends_whose_receipt_is_late_are_reported_once<H: Harness>(binding: H::Binding) {
    for arrives in [true, false] {
        let key = 167;
        let mut config = offering(1);
        config.refusal_margin = RESPONSE_TIMEOUT / 2;
        let gates = (None, None, None, None, None);
        let ((left, mut right, _third), running) =
            watched_draining::<H>(binding.clone(), Role::Host, config, Tuning::LOOSE, gates);
        let left = &Client::new(&left);
        claim_as(left, RIGHT, key).await;
        assert!(sends(left, key, 1).await);
        told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        let offer = comes(&binding, &mut right).await;
        let leave = offer.0.header.leave.unwrap_or_default();
        assert!(!leave.is_zero(), "it has no leave");
        binding.sleep(leave + AGAIN).await;
        if arrives {
            let mut draining = Box::pin(running.drain(DrainConfig::default()));
            let waits = pin!(binding.sleep(AGAIN));
            let waits = matches!(select(&mut draining, waits).await, Either::Right(_));
            assert!(waits, "the drain did not wait for the receipt");
            told::<H::Binding>(offer, Ok(()));
            let drained = in_time(&binding, "the drain", draining).await;
            assert!(drained.is_clean(), "{drained:?}");
            continue;
        }
        told::<H::Binding>(offer, Err(Declined::Full));
        let reported = eventually(&binding, || async { count(left, REFUSED).await == Ok(1) });
        assert!(reported.await, "nobody heard that it was refused");
        assert!(stays_quiet(&binding, &mut right).await, "it left again");
        assert_eq!(count(left, REFUSED).await, Ok(1));
        assert_eq!(full(left).await, Ok(1), "not for its full grain");
        assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
        let drained = in_time(&binding, "the drain", running.drain(DrainConfig::default())).await;
        assert!(!drained.cut_short, "{drained:?}");
    }
}

/// A one-way message that waited in line, was offered, and comes back as its
/// leave ends is given up one response timeout after it was sent: coming back
/// gives it no more time.
pub async fn offered_sends_that_come_back_keep_their_end<H: Harness>(binding: H::Binding) {
    let key = 171;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Host, offering(1), key).await;
    assert!(sends(left, key, 1).await);
    told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
    let first = comes(&binding, &mut right).await;
    let started = binding.now();
    let arrives = async {
        binding.sleep(RESPONSE_TIMEOUT / 2).await;
        told::<H::Binding>(first, Ok(()));
        comes(&binding, &mut right).await
    };
    let (sent, offer) = join(sends(left, key, 2), arrives).await;
    assert!(sent, "the message came back");
    assert_eq!(offered::<H::Binding>(&offer), 2_u32.to_le_bytes());
    let leave = offer.0.header.leave.unwrap_or_default();
    binding.sleep(leave).await;
    told::<H::Binding>(offer, Err(Declined::Full));
    let reported = eventually(&binding, || async { count(left, REFUSED).await == Ok(1) });
    assert!(reported.await, "nobody heard that it was refused");
    let waited = binding.now().saturating_sub(started);
    assert!(
        waited < RESPONSE_TIMEOUT * 5 / 4,
        "it was given up after {waited:?}"
    );
    assert!(stays_quiet(&binding, &mut right).await, "it left again");
    assert_eq!(count(left, REFUSED).await, Ok(1));
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
}

/// A one-way message that is offered to a full grain, and whose task gets to
/// run only once the message expired, does not leave and is reported once. It
/// gives its turn back: another that the grain gives back later is offered, and
/// no drain waits for it.
pub async fn offers_overdue_in_the_spawner_give_their_turn_back<H: Harness>(binding: H::Binding) {
    let key = 172;
    let (binding, mut open, mut turned_away) = Shutting::new(binding);
    let ((left, mut right, _third), running) = watched_draining::<Shuttable<H>>(
        binding.clone(),
        Role::Host,
        offering(1),
        Tuning::LOOSE,
        (None, None, None, None, None),
    );
    let left = &Client::new(&left);
    claim_as(left, RIGHT, key).await;
    let mut first = expiring(add_one(key, Kind::Send));
    first.id = Some(OneWayId {
        id: u64::MAX,
        until: Duration::MAX,
    });
    binding.shut();
    left.settle_local(RIGHT, first, Fate::Full, Duration::ZERO)
        .await;
    binding.reopen_late(&mut open, &mut turned_away).await;
    let reported = eventually(&binding, || async { count(left, REFUSED).await == Ok(1) });
    assert!(reported.await, "nobody heard that it expired");
    assert!(stays_quiet(&binding, &mut right).await, "it left");

    assert!(sends(left, key, 2).await);
    told::<Shutting<H::Binding>>(comes(&binding, &mut right).await, Err(Declined::Full));
    let offer = comes(&binding, &mut right).await;
    assert_eq!(offered::<Shutting<H::Binding>>(&offer), 2_u32.to_le_bytes());
    told::<Shutting<H::Binding>>(offer, Ok(()));
    assert_eq!(count(left, REFUSED).await, Ok(1), "it was reported twice");
    let drained = in_time(&binding, "the drain", running.drain(DrainConfig::default())).await;
    assert!(!drained.cut_short, "the drain waited for it: {drained:?}");
}

/// A one-way message that waited for a place, left, and comes back from a full
/// grain waits for its turn no longer than one response timeout after it was
/// sent, also when it may arrive for a minute.
pub async fn sends_that_waited_for_a_place_keep_their_end<H: Harness>(binding: H::Binding) {
    let mut config = offering(1);
    config.in_flight = Capacity::ONE;
    for lasts in [false, true] {
        let key = 173;
        let (ref left, mut right, _third) =
            wired::<H>(&binding, Role::Host, config.clone(), key).await;
        assert!(sends(left, key, 1).await);
        let first = comes(&binding, &mut right).await;
        let arrives = async {
            binding.sleep(RESPONSE_TIMEOUT / 2).await;
            told::<H::Binding>(first, Ok(()));
            comes(&binding, &mut right).await
        };
        let sending = async {
            if lasts {
                let counter = GrainId::<CounterApi>::new(key);
                left.post_local(&counter, Lasting { n: 2 }).await.is_ok()
            } else {
                sends(left, key, 2).await
            }
        };
        let (sent, came) = join(sending, arrives).await;
        assert!(sent, "the message came back");
        told::<H::Binding>(came, Err(Declined::Full));
        let offer = comes(&binding, &mut right).await;
        assert_eq!(offered::<H::Binding>(&offer), 2_u32.to_le_bytes());
        let leave = offer.0.header.leave.unwrap_or_default();
        assert!(leave < RESPONSE_TIMEOUT / 2, "it may wait for {leave:?}");
        told::<H::Binding>(offer, Ok(()));
        assert!(stays_quiet(&binding, &mut right).await, "it came twice");
    }
}

/// A one-way message that may arrive for a minute keeps that time although it
/// waited for a full grain: when the silo of the grain is fenced, it rests
/// until the claims lapsed, also for longer than a response timeout, and then
/// arrives.
pub async fn sends_with_time_left_outlast_a_fence_after_a_full_grain<H: Harness>(
    binding: H::Binding,
) {
    let key = 174;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Host, offering(1), key).await;
    let counter = GrainId::<CounterApi>::new(key);
    assert!(left.post_local(&counter, Lasting { n: 1 }).await.is_ok());
    told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
    let offer = comes(&binding, &mut right).await;
    assert_eq!(offered::<H::Binding>(&offer), 1_u32.to_le_bytes());
    let lapse = RESPONSE_TIMEOUT * 3 / 2;
    told::<H::Binding>(offer, Err(Declined::Fenced(lapse)));
    let came = comes(&binding, &mut right).await;
    assert_eq!(came.0.payload, 1_u32.to_le_bytes());
    let left_of_it = came.0.header.ttl.unwrap_or_default();
    assert!(
        left_of_it > RESPONSE_TIMEOUT * 2,
        "it has {left_of_it:?} left"
    );
    told::<H::Binding>(came, Ok(()));
    assert!(stays_quiet(&binding, &mut right).await, "it came twice");
    for lost in [REFUSED, NEVER_RECEIVED] {
        assert_eq!(count(left, lost).await, Ok(0));
    }
}

/// A drain that begins once the time of an offered one-way message is over
/// waits for it as long as its link has not said how it fared. One that did
/// not arrive is reported once.
pub async fn drains_wait_for_sends_their_links_still_have<H: Harness>(binding: H::Binding) {
    let fates = [
        (Ok(()), None),
        (Err(Declined::Full), Some(Loss::Full)),
        (Err(Declined::Unknown), Some(Loss::Lost)),
    ];
    for (fate, loss) in fates {
        let key = 172;
        let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
        let gates = (None, None, None, Some(Ear::Told(ear)), None);
        let ((left, mut right, _third), running) = watched_draining::<H>(
            binding.clone(),
            Role::Host,
            offering(1),
            Tuning::LOOSE,
            gates,
        );
        let left = &Client::new(&left);
        claim_as(left, RIGHT, key).await;
        assert!(sends(left, key, 1).await);
        told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        let offer = comes(&binding, &mut right).await;
        binding.sleep(RESPONSE_TIMEOUT + AGAIN).await;
        let mut draining = Box::pin(running.drain(DrainConfig::default()));
        let waits = pin!(binding.sleep(SETTLE));
        let waits = matches!(select(&mut draining, waits).await, Either::Right(_));
        assert!(waits, "the drain did not wait for the link: {fate:?}");
        told::<H::Binding>(offer, fate);
        let drained = in_time(&binding, "the drain", draining).await;
        assert!(!drained.cut_short, "{fate:?}: {drained:?}");
        assert!(stays_quiet(&binding, &mut right).await, "it left again");
        let lost = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
        assert_eq!(lost.map(|lost| lost.loss), loss, "{fate:?}");
        let again = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
        assert!(again.is_none(), "{fate:?}: heard of {again:?} too");
    }
}

/// The outcome of a call for a full grain on another silo waits there, and
/// arrives once it has room. It never comes back to the silo that sent it.
pub async fn outcomes_for_a_full_grain_wait_there<H: Harness>(binding: H::Binding) {
    let full = Full::new::<H>(&binding, Role::Remote, offering(1)).await;
    let right = &full.right;
    let mut handed = Box::pin(right.receive_local(LEFT, outcome(HELD)));
    let waits = pin!(binding.sleep(SETTLE));
    let waits = matches!(select(&mut handed, waits).await, Either::Right(_));
    assert!(waits, "the full grain gave the outcome back");
    drop(full.release);
    assert_eq!(in_time(&binding, "the outcome", handed).await, Ok(()));
    let reported = ask::<_, CounterApi, _>(right, HELD, LastReport).await;
    assert_eq!(reported, Ok(Some(Ok(1))));
}

/// A call made with `call_into` to a grain that stays full is given up while it
/// waits for its turn: the grain that waits hears that there was no room, and
/// so does the silo.
pub async fn calls_into_a_grain_that_stays_full_end_refused<H: Harness>(binding: H::Binding) {
    let key = 168;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Host, offering(1), key).await;
    let mut from = left.clone();
    let started = binding.now();
    let called = CallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut from,
        &GrainId::new(key),
        Get,
        &GrainId::new(ASKER),
        key,
    )
    .await;
    assert!(called.is_ok(), "the call was handed back");
    let refusing = pin!(async {
        loop {
            let came = comes(&binding, &mut right).await;
            told::<H::Binding>(came, Err(Declined::Full));
        }
    });
    let hearing = pin!(in_time(&binding, "the outcome", async {
        loop {
            let report = ask::<_, CounterApi, _>(left, ASKER, LastReport).await;
            if let Ok(Some(report)) = report {
                return report;
            }
            binding.sleep(AGAIN).await;
        }
    }));
    let Either::Left((report, _)) = select(hearing, refusing).await;
    assert_eq!(report, Err(CallError::Refused(Refusal::Full)));
    let waited = binding.now().saturating_sub(started);
    assert!(waited >= RESPONSE_TIMEOUT, "it ended after {waited:?}");
    let reported = eventually(&binding, || async { count(left, REFUSED).await == Ok(1) });
    assert!(reported.await, "the silo never heard of it");
    assert_eq!(full(left).await, Ok(1), "not for its full grain");
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
}

/// The turn of a call made with `call_into`, which was offered to a full grain,
/// goes to the next message once its outcome came with the answer to its
/// request, and no drain waits for it after that.
pub async fn offers_answered_with_an_outcome_give_their_turn_back<H: Harness>(binding: H::Binding) {
    let key = 175;
    let gates = (None, None, None, None, None);
    let ((left, mut right, _third), running) = watched_draining::<H>(
        binding.clone(),
        Role::Host,
        offering(1),
        Tuning::LOOSE,
        gates,
    );
    let left = &Client::new(&left);
    claim_as(left, RIGHT, key).await;
    let mut from = left.clone();
    let (to, reply_to) = (GrainId::new(key), GrainId::new(ASKER));
    let called = CallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut from, &to, Get, &reply_to, key,
    );
    assert!(called.await.is_ok(), "the call was handed back");
    told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
    let offer = comes(&binding, &mut right).await;
    offered::<H::Binding>(&offer);
    // Its own link never hears more, as the test answers in its place.
    let (request, _receipt) = offer;
    let mut outcome = add_one(ASKER, Kind::Outcome);
    outcome.header.message = Fingerprint::message::<Reported>();
    outcome.continuation = request.continuation.clone();
    let playing = async {
        assert!(stays_quiet(&binding, &mut right).await, "it had no turn");
        let settling = left.settle_answered_local(RIGHT, request, outcome);
        in_time(&binding, "the outcome", settling).await;
        let next = comes(&binding, &mut right).await;
        assert_eq!(offered::<H::Binding>(&next), 2_u32.to_le_bytes());
        told::<H::Binding>(next, Ok(()));
    };
    let (sent, ()) = join(sends(left, key, 2), playing).await;
    assert!(sent, "the next message came back");
    let reported = ask::<_, CounterApi, _>(left, ASKER, LastReport).await;
    assert_eq!(reported, Ok(Some(Ok(1))));
    let drained = in_time(&binding, "the drain", running.drain(DrainConfig::default())).await;
    assert!(drained.is_clean(), "{drained:?}");
}

/// A one-way message without a time to live that waits for a place, and then
/// for its link, comes back one response timeout after it was sent.
pub async fn sends_wait_one_response_timeout_in_all<H: Harness>(binding: H::Binding) {
    let key = 169;
    let config = ClusterConfig::builder().in_flight(Capacity::ONE).build();
    let (gate, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, None, None, None, None);
    let links = Some(Holding::Abreast(gate));
    let ((left, mut right, _third), _running) = watched_holding::<H>(
        binding.clone(),
        Role::Remote,
        config,
        Tuning::LOOSE,
        gates,
        links,
    );
    let left = &Client::new(&left);
    claim_as(left, RIGHT, key).await;
    let mut first = Box::pin(sends(left, key, 1));
    let reaching = Box::pin(reaches_link(&binding, &mut held));
    let Either::Right((offer, _)) = select(&mut first, reaching).await else {
        unreachable!("the message left before its link took it");
    };
    let started = binding.now();
    let mut second = Box::pin(sends(left, key, 2));
    let half = pin!(binding.sleep(RESPONSE_TIMEOUT * 3 / 4));
    assert!(
        matches!(select(&mut second, half).await, Either::Right(_)),
        "it did not wait for the place"
    );
    decided(&offer, true);
    assert!(first.await, "the first message came back");
    told::<H::Binding>(comes(&binding, &mut right).await, Ok(()));
    // The link never says whether it took the second one.
    let (sent, _undecided) = join(second, reaches_link(&binding, &mut held)).await;
    let waited = binding.now().saturating_sub(started);
    assert!(!sent, "nobody said that the link took it");
    assert!(
        waited >= RESPONSE_TIMEOUT && waited < RESPONSE_TIMEOUT * 5 / 4,
        "it came back after {waited:?}"
    );
}

/// One-way messages that a second silo sent on to a full grain wait on that
/// silo, in line with the calls it sent on, and a drain of it waits for them.
pub async fn sends_sent_on_to_a_full_grain_wait_on_the_silo_that_sent_them<H: Harness>(
    binding: H::Binding,
) {
    let key = 170;
    let mut on = SentOn::new::<H>(&binding, key, offering(1)).await;
    let left = &on.left;
    assert!(sends(left, key, 1).await);
    told::<H::Binding>(comes(&binding, &mut on.third).await, Err(Declined::Full));
    let offer = comes(&binding, &mut on.third).await;
    assert_eq!(offered::<H::Binding>(&offer), 1_u32.to_le_bytes());
    assert_eq!(offer.0.peer, Some(LEFT));
    let mut draining = Box::pin(on.running.drain(DrainConfig::default()));
    let waits = pin!(binding.sleep(SETTLE));
    let waits = matches!(select(&mut draining, waits).await, Either::Right(_));
    assert!(waits, "the drain did not wait for the message");
    told::<H::Binding>(offer, Ok(()));
    let drained = in_time(&binding, "the drain", draining).await;
    assert!(drained.is_clean(), "{drained:?}");
    assert!(stays_quiet(&binding, &mut on.third).await, "it came twice");
}

/// Whenever room appears as the time of waiting one-way messages runs out, each
/// arrives or is reported refused, never both.
pub async fn sends_given_up_as_room_appears_never_arrive<H: Harness>(binding: H::Binding) {
    const SENT: u32 = 4;
    for before in [MARGIN * 3 / 2, MARGIN, MARGIN / 2, Duration::ZERO] {
        let full = Full::new::<H>(&binding, Role::Host, offering(2)).await;
        let (ref left, ref right, release) = (full.left, full.right, full.release);
        let sent = join_all((0..SENT).map(|_| sends(left, HELD, 1)));
        let releasing = async {
            binding.sleep(RESPONSE_TIMEOUT.saturating_sub(before)).await;
            drop(release);
        };
        let (sent, ()) = join(sent, releasing).await;
        binding.sleep(RESPONSE_TIMEOUT).await;
        let sent = sent.iter().filter(|sent| **sent).count();
        let sent = u32::try_from(sent).unwrap_or(u32::MAX);
        let arrived = count(right, HELD).await.unwrap_or_default();
        let refused = count(left, REFUSED).await.unwrap_or_default();
        let lost = count(left, NEVER_RECEIVED).await.unwrap_or_default();
        let certain = arrived + refused;
        assert!(
            (certain..=certain + lost).contains(&(sent + 2)),
            "{sent} sent, {arrived} arrived, {refused} refused, {lost} lost, released \
             {before:?} before the end"
        );
    }
}

/// A one-shot reminder whose grain on another silo has no room for any of its
/// firings is reported once over both silos, as the reminder is given up, and
/// not as each firing is. A one-way message in the same place is reported too.
pub async fn firings_a_full_grain_elsewhere_refuses_are_reported_once<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        firing_attempts: Capacity::from_const(2),
        ..TIGHT
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        offering(1),
        tuning,
        None,
        None,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let held = GrainId::<CounterApi>::new(HELD);
    let duration = RESPONSE_TIMEOUT * 10;
    for duration in [duration, Duration::ZERO] {
        assert!(right.post_local(&held, Plod { duration }).await.is_ok());
    }
    let reports = async || {
        let refused = count(left, REFUSED).await.unwrap_or_default();
        let lost = count(left, NEVER_RECEIVED).await.unwrap_or_default();
        (refused, lost)
    };
    time(left, HELD, "once", adding(REMINDER_PERIOD, None, 1)).await;
    assert_eq!(reminders_held(left, HELD).await, Some(LEFT));
    let until = binding.now() + RESPONSE_TIMEOUT * 6;
    while binding.now() < until && reminders_stored(left, HELD).await {
        binding.sleep(REMINDER_PERIOD).await;
    }
    reminders_gone(&binding, left, HELD).await;
    binding.sleep(SETTLE).await;
    assert_eq!(reports().await, (1, 0), "as the reminder was given up");
    assert!(sends(left, HELD, 1).await);
    binding.sleep(RESPONSE_TIMEOUT).await;
    let told = eventually(&binding, async || reports().await == (2, 0)).await;
    assert!(told, "the one-way message: {:?}", reports().await);
    assert_eq!(full(left).await, Ok(1), "not for its full grain");
}
