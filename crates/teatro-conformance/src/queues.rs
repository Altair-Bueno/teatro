//! Scenarios for the calls to a full grain on another silo: they wait in a
//! queue on the caller's silo, which offers a few of them at a time, are
//! served once the grain has room, and are refused at their deadline
//! otherwise, without ever running then. Those for one-way messages, which wait
//! in the same queue, are in a module of their own, and so are those for what a
//! silo's ingress holds at most.
//!
//! [`fair_tests!`](crate::fair_tests) runs the one that only some bindings
//! can pass.

mod limits;
mod sends;

use alloc::vec::Vec;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
pub use limits::*;
pub use sends::*;
use teatro::CallError;
use teatro::ChannelId;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::ATTEMPT;
use teatro::system::Attempt;
use teatro::system::Entry;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::Running;
use teatro_silo::SpawnLocal;

use super::Add;
use super::Busy;
use super::CounterApi;
use super::FULL;
use super::HELD;
use super::Harness;
use super::HeldSend;
use super::Holding;
use super::Kind;
use super::Kit;
use super::KitFrame;
use super::KitInbox;
use super::KitPeer;
use super::KitReceipt;
use super::LEFT;
use super::Lapse;
use super::LastReport;
use super::Plod;
use super::RESPONSE_TIMEOUT;
use super::RIGHT;
use super::Reported;
use super::Ring;
use super::Role;
use super::SETTLE;
use super::SaveGate;
use super::Stash;
use super::Steer;
use super::THIRD;
use super::Tallied;
use super::TallyApi;
use super::Tight;
use super::Tuning;
use super::add_one;
use super::advertised;
use super::ask;
use super::claim_as;
use super::claims_as;
use super::count;
use super::directory;
use super::eventually;
use super::linked_cluster;
use super::once;
use super::refusals::in_time;
use super::reply;
use super::reply_to;
use super::reported_to;
use super::steered_cluster;
use super::watched_as;

/// How long a silo waits before it looks for a grain again.
const AGAIN: Duration = Duration::from_millis(10);

/// How long before a call is given up its leave to wait at a full grain ends.
const MARGIN: Duration = Duration::from_millis(100);

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;

type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// A counter that has nothing to do.
const IDLE: u32 = 140;

/// How silos that offer `offers` calls at a time to a full grain join.
pub(super) fn offering(offers: usize) -> ClusterConfig {
    let mut config = ClusterConfig::builder()
        .fenced_retry(AGAIN)
        .refusal_margin(MARGIN)
        .build();
    if let Some(offers) = core::num::NonZeroUsize::new(offers) {
        config.offers = offers;
    }
    config
}

/// A frame telling counter `key` the outcome of a call it made.
fn outcome(key: u32) -> KitFrame {
    let mut outcome = add_one(key, Kind::Outcome);
    outcome.continuation = Some(reported_to(key, 5));
    outcome.header.message = Fingerprint::message::<Reported>();
    outcome
}

/// Counters whose mailboxes hold one request.
const TIGHT: Tuning = Tuning {
    tight: Tight {
        mailbox: Capacity::ONE,
        ..Tight::LOOSE
    },
    ..Tuning::LOOSE
};

/// The suite's two silos, counter [`HELD`] on [`RIGHT`] being full: its turn
/// ends once a test lets it, and a request fills its mailbox behind it. Both
/// add one to its count. Counter [`IDLE`] is active there too.
struct Full<B: Binding> {
    left: Client<Kit<B>>,
    right: Client<Kit<B>>,
    running: Running<Kit<B>>,
    /// Told of each request to a counter that [`RIGHT`] reads from [`LEFT`].
    seen: Receiver<B, Kind>,
    /// Dropped to let the turn end.
    release: Sender<B, ()>,
    entering: Receiver<B, u32>,
    _plans: Sender<B, super::Mishap>,
}

impl<B: Binding + SpawnLocal + Clone> Full<B> {
    async fn new<H: Harness<Binding = B>>(
        binding: &B,
        left_role: Role,
        config: ClusterConfig,
    ) -> Self {
        let (entered, entering) = B::Channels::channel(Capacity::Unbounded);
        let (release, released) = B::Channels::channel(Capacity::ONE);
        let (telling, seen) = B::Channels::channel(Capacity::Unbounded);
        let (planning, plans) = B::Channels::channel(Capacity::Unbounded);
        let saves = SaveGate {
            entered,
            release: released,
        };
        let steer = Steer {
            interface: Fingerprint::interface::<CounterApi>(),
            unfollowed: true,
            plans,
            seen: telling,
        };
        let (left, right, running) = steered_cluster::<H>(
            binding.clone(),
            (left_role, Role::Host),
            None,
            config,
            TIGHT,
            (Some(saves), (None, None), Some(steer), None, None),
        );
        let mut full = Self {
            left: Client::new(&left),
            right: Client::new(&right),
            running,
            seen,
            release,
            entering,
            _plans: planning,
        };
        advertised(binding, &full.left).await;
        assert_eq!(count(&full.right, IDLE).await, Ok(0));
        fill(&full.right, &mut full.entering).await;
        full
    }
}

/// Wait until [`RIGHT`] read `requests` more from [`LEFT`], as `seen` tells.
async fn read<B: Binding>(binding: &B, seen: &mut Receiver<B, Kind>, requests: usize) {
    in_time(binding, "reading the requests", async {
        for _ in 0..requests {
            assert!(B::Channels::recv(seen).await.is_some());
        }
    })
    .await;
}

/// Keep counter [`HELD`] of `client` busy with a turn that ends once its save
/// is let through, and fill its mailbox behind it.
async fn fill<B: Binding + SpawnLocal>(client: &Client<Kit<B>>, entering: &mut Receiver<B, u32>) {
    let held = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    assert!(client.post_local(&held, plod).await.is_ok());
    let saving = B::Channels::recv(entering).await;
    assert_eq!(saving, Some(HELD), "the turn never saved");
    assert!(client.post_local(&held, Add(1)).await.is_ok());
}

/// As [`fill`], for a counter that moved to the silo of `client`, where a queue
/// of messages to it still waits for its former silo: a peer brings the first
/// request, which no queue holds up, and any later one finds the counter here.
async fn fill_at_home<B: Binding + SpawnLocal>(
    client: &Client<Kit<B>>,
    entering: &mut Receiver<B, u32>,
) {
    let first = client.receive_local(RIGHT, add_one(HELD, Kind::Send));
    assert_eq!(first.await, Ok(()));
    let saving = B::Channels::recv(entering).await;
    assert_eq!(saving, Some(HELD), "the turn never saved");
    let held = GrainId::<CounterApi>::new(HELD);
    assert!(client.post_local(&held, Add(1)).await.is_ok());
}

/// How many messages the silo of `client` gave up for their full grain.
async fn full<B: Binding + SpawnLocal>(client: &Client<Kit<B>>) -> Result<u32, CallError> {
    ask::<_, TallyApi, _>(client, FULL, Tallied).await
}

/// `calls` calls at once from `client` to counter `key`, each adding one.
async fn all_ask<B: Binding + SpawnLocal>(
    client: &Client<Kit<B>>,
    key: u32,
    calls: usize,
) -> Vec<Result<u32, CallError>> {
    join_all((0..calls).map(|_| ask::<_, CounterApi, _>(client, key, Add(1)))).await
}

/// Calls to a full grain on another silo wait and are served once it has
/// room, however many there are, each once.
pub async fn calls_to_a_full_grain_elsewhere_are_served_once_it_has_room<H: Harness>(
    binding: H::Binding,
) {
    const CALLS: u32 = 7;
    let mut full = Full::new::<H>(&binding, Role::Remote, offering(2)).await;
    let (ref left, ref right) = (full.left, full.right);
    let asked = all_ask(left, HELD, 7);
    let releasing = async {
        // Each call came once, and two came again.
        read(&binding, &mut full.seen, 9).await;
        drop(full.release);
        full.seen
    };
    let (mut asked, _seen) = join(asked, releasing).await;
    asked.sort_unstable_by_key(|asked| asked.unwrap_or_default());
    let served: Vec<_> = (3..CALLS + 3).map(Ok).collect();
    assert_eq!(asked, served);
    assert_eq!(count(right, HELD).await, Ok(CALLS + 2));
}

/// A call to a full grain elsewhere is served even though its caller waits for
/// less than the margin that offers keep.
pub async fn calls_shorter_than_the_margin_are_served_once_there_is_room<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig {
        refusal_margin: RESPONSE_TIMEOUT * 2,
        ..offering(1)
    };
    let mut full = Full::new::<H>(&binding, Role::Remote, config).await;
    let asked = all_ask(&full.left, HELD, 1);
    let releasing = async {
        read(&binding, &mut full.seen, 2).await;
        drop(full.release);
        full.seen
    };
    let (asked, _seen) = join(asked, releasing).await;
    assert_eq!(asked, [Ok(3)]);
}

/// Calls to a grain elsewhere that stays full are refused once their time ran
/// out, not before, and never run, whether they were offered or not.
pub async fn calls_to_a_grain_elsewhere_that_stays_full_are_refused_at_the_end<H: Harness>(
    binding: H::Binding,
) {
    let full = Full::new::<H>(&binding, Role::Remote, offering(1)).await;
    let started = binding.now();
    let asked = all_ask(&full.left, HELD, 3).await;
    let waited = binding.now().saturating_sub(started);
    assert_eq!(asked, [Err(CallError::Refused(Refusal::Full)); 3]);
    assert!(
        waited >= RESPONSE_TIMEOUT,
        "the calls were refused after {waited:?}"
    );
    drop(full.release);
    let right = &full.right;
    let served = eventually(&binding, || async { count(right, HELD).await == Ok(2) });
    assert!(served.await, "the grain never went on");
    binding.sleep(RESPONSE_TIMEOUT).await;
    assert_eq!(count(right, HELD).await, Ok(2), "a refused call ran");
}

/// Whenever room appears as the time of waiting calls runs out, none of them
/// is refused and then runs, and each that is served ran once.
pub async fn calls_refused_as_room_appears_never_run<H: Harness>(binding: H::Binding) {
    for before in [
        MARGIN * 3 / 2,
        MARGIN,
        MARGIN / 2,
        MARGIN / 10,
        Duration::ZERO,
    ] {
        let full = Full::new::<H>(&binding, Role::Remote, offering(2)).await;
        let (ref right, release) = (full.right, full.release);
        let asked = all_ask(&full.left, HELD, 6);
        let releasing = async {
            binding.sleep(RESPONSE_TIMEOUT.saturating_sub(before)).await;
            drop(release);
        };
        let (asked, ()) = join(asked, releasing).await;
        binding.sleep(RESPONSE_TIMEOUT).await;
        let ran = count(right, HELD).await.unwrap_or_default();
        let heard = |heard: fn(&Result<u32, CallError>) -> bool| {
            u32::try_from(asked.iter().filter(|asked| heard(asked)).count()).unwrap_or(u32::MAX)
        };
        let served = heard(Result::is_ok);
        let unknown = heard(|asked| *asked == Err(CallError::NoReply));
        assert!(
            (served + 2..=served + unknown + 2).contains(&ran),
            "{ran} ran, released {before:?} before the end: {asked:?}"
        );
    }
}

/// Calls and one-way messages to an idle grain pass while calls to a full one
/// on the same silo wait.
pub async fn full_grains_hold_up_no_idle_grain_of_their_silo<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig {
        in_flight: Capacity::ONE,
        ..offering(1)
    };
    let mut full = Full::new::<H>(&binding, Role::Remote, config).await;
    let (ref left, ref right) = (full.left, full.right);
    let (release, seen) = (full.release, &mut full.seen);
    let asked = pin!(all_ask(left, HELD, 4));
    let passing = pin!(async {
        read(&binding, seen, 5).await;
        // Nothing is saved, as the store waits for the turn of the full one.
        let stash = Stash { n: 1 };
        assert_eq!(ask::<_, CounterApi, _>(left, IDLE, stash).await, Ok(1));
        let idle = GrainId::<CounterApi>::new(IDLE);
        for _ in 0..2 {
            assert!(left.post_local(&idle, stash).await.is_ok());
        }
        let passed = eventually(&binding, || async { count(right, IDLE).await == Ok(3) });
        assert!(passed.await, "the messages to the idle grain never arrived");
    });
    let Either::Right(((), asked)) = select(asked, passing).await else {
        unreachable!("the calls to the full grain ended first");
    };
    drop(release);
    let asked = asked.await;
    assert!(asked.iter().all(Result::is_ok), "{asked:?}");
}

/// Two full grains on two silos that call each other, and a grain that calls
/// itself through one on another silo, wait until their calls run out of time,
/// and go on after that.
pub async fn grains_that_call_each_other_while_full_go_on_after_their_deadline<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, _running) = super::tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        offering(1),
        TIGHT,
        None,
        None,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    for (near, far, back) in [(131, 132, false), (133, 134, true)] {
        assert_eq!(count(left, near).await, Ok(0));
        assert_eq!(count(right, far).await, Ok(0));
        advertised(&binding, left).await;
        assert_eq!(count(left, far).await, Ok(0));
        assert_eq!(count(right, near).await, Ok(0));
        let started = binding.now();
        // Each mailbox is full from before the grain calls until it is done:
        // its own ring waits there first, and then a message behind it.
        let post = async |client: &Client<Kit<H::Binding>>, key, ring| {
            let grain = GrainId::<CounterApi>::new(key);
            let duration = SETTLE;
            assert!(client.post_local(&grain, Busy { duration }).await.is_ok());
            assert!(client.post_local(&grain, ring).await.is_ok());
            assert!(client.post_local(&grain, Add(1)).await.is_ok());
        };
        let rings = async {
            if !back {
                post(right, far, Ring { other: near, back }).await;
            }
        };
        join(post(left, near, Ring { other: far, back }), rings).await;
        let ended = async |client, key| {
            in_time(&binding, "the turn", async {
                loop {
                    if let Ok(Some(report)) = ask::<_, CounterApi, _>(client, key, LastReport).await
                    {
                        return report;
                    }
                }
            })
            .await
        };
        let reports = join(ended(left, near), ended(right, far)).await;
        let waited = binding.now().saturating_sub(started);
        assert!(waited >= RESPONSE_TIMEOUT / 2, "{reports:?} at {waited:?}");
        assert!(waited < RESPONSE_TIMEOUT * 3, "{reports:?} at {waited:?}");
        assert!(
            [reports.0, reports.1].iter().any(Result::is_err),
            "{reports:?}"
        );
        assert_eq!(count(left, near).await, Ok(1));
    }
}

/// Calls waiting for a full grain are each served once although the silo of
/// that grain drains, by the grain's next activation at home.
pub async fn calls_waiting_for_a_full_grain_follow_it_home_from_a_drained_silo<H: Harness>(
    binding: H::Binding,
) {
    const CALLS: u32 = 5;
    let mut full = Full::new::<H>(&binding, Role::Host, offering(2)).await;
    let left = &full.left;
    let asked = all_ask(left, HELD, 5);
    let draining = async {
        read(&binding, &mut full.seen, 7).await;
        let drained = full.running.drain(DrainConfig::default());
        let releasing = async { drop(full.release) };
        in_time(&binding, "the drain", join(drained, releasing))
            .await
            .0
    };
    let (mut asked, drained) = join(asked, draining).await;
    assert!(drained.is_clean(), "{drained:?}");
    asked.sort_unstable_by_key(|asked| asked.unwrap_or_default());
    let served: Vec<_> = (3..CALLS + 3).map(Ok).collect();
    assert_eq!(asked, served);
    assert_eq!(count(left, HELD).await, Ok(CALLS + 2));
}

/// Callers on the silo of a grain that always wait for room keep no call from
/// another silo waiting for good: it gets its turn in line with them. Only on
/// bindings whose channels serve those who wait in order.
pub async fn offered_calls_get_their_turn_among_callers_on_the_silo<H: Harness>(
    binding: H::Binding,
) {
    const CALLERS: usize = 8;
    let full = Full::new::<H>(&binding, Role::Remote, offering(1)).await;
    let (ref left, ref right) = (full.left, full.right);
    let mut callers: Vec<_> = (0..CALLERS)
        .map(|_| {
            alloc::boxed::Box::pin(async move {
                loop {
                    let asked = ask::<_, CounterApi, _>(right, HELD, Add(1)).await;
                    assert!(asked.is_ok(), "a caller on the silo heard {asked:?}");
                }
            })
        })
        .collect();
    for caller in &mut callers {
        assert!(once(caller).await.is_pending());
    }
    drop(full.release);
    let asked = pin!(all_ask(left, HELD, 3));
    let served = select(asked, join_all(callers)).await;
    let Either::Left((asked, _)) = served else {
        unreachable!("callers on the silo never stop");
    };
    assert!(asked.iter().all(Result::is_ok), "{asked:?}");
}

/// A frame that came down a wire, and where its sender's link hears whether
/// the peer took it.
pub(crate) type Came<B> = (KitFrame, KitReceipt<B>);

/// The next frame down `wire`.
pub(crate) async fn comes<B: Binding>(binding: &B, wire: &mut KitInbox<B>) -> Came<B> {
    let came = in_time(binding, "a frame", B::Channels::recv(wire)).await;
    let Some((received, receipt)) = came else {
        unreachable!("the silo outlives the scenario");
    };
    (received.frame, receipt)
}

/// Tell the link of the sender of `came` how its frame fared, and hand back
/// the frame.
pub(crate) fn told<B: Binding>((frame, receipt): Came<B>, taken: Result<(), Declined>) -> KitFrame {
    assert!(B::Channels::try_send(&receipt, taken.map(|()| None)).is_ok());
    frame
}

/// Whether no frame comes down `wire` for a while.
async fn stays_quiet<B: Binding>(binding: &B, wire: &mut KitInbox<B>) -> bool {
    binding.sleep(SETTLE).await;
    B::Channels::try_recv(wire).is_none()
}

/// Answer the call in `frame` with `value`, as `peer` would.
async fn answered<B: Binding>(
    client: &Client<Kit<B>>,
    peer: KitPeer,
    frame: &KitFrame,
    value: u32,
) {
    let Some(reply) = reply_to(frame, 0, value) else {
        unreachable!("the frame is no call");
    };
    assert_eq!(client.receive_local(peer, reply).await, Ok(()));
}

/// [`LEFT`] and the wires to [`RIGHT`], which holds counter `key`, and to
/// [`THIRD`], which the test plays.
async fn wired<H: Harness>(
    binding: &H::Binding,
    role: Role,
    config: ClusterConfig,
    key: u32,
) -> (
    Client<Kit<H::Binding>>,
    KitInbox<H::Binding>,
    KitInbox<H::Binding>,
) {
    let gates = (None, None, None, None, None);
    let (left, right, third) = watched_as::<H>(binding.clone(), role, config, Tuning::LOOSE, gates);
    let left = &Client::new(&left);
    claim_as(left, RIGHT, key).await;
    (left.clone(), right, third)
}

/// A call that a full grain gave back is offered with leave to wait, which
/// ends early enough for its receipt. Later calls wait before they leave until
/// one offered before them arrived, and leave in the order they were made.
pub async fn calls_to_a_full_grain_take_turns_in_order<H: Harness>(binding: H::Binding) {
    let key = 141;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Remote, offering(1), key).await;
    let counter = GrainId::<CounterApi>::new(key);
    let grain = &counter;
    let calling = |n| async move {
        let asked = left.request_local(grain, Add(n)).await.ok();
        reply(asked).await
    };
    let mut calls = [1, 2, 3].map(|n| alloc::boxed::Box::pin(calling(n)));
    let [first, ..] = &mut calls;
    let playing = async {
        let first_try = told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        assert_eq!(first_try.header.leave, None, "it had leave at first");
        comes(&binding, &mut right).await
    };
    let Either::Right((offer, _)) = select(first, pin!(playing)).await else {
        unreachable!("the first call was not offered");
    };
    // Now the queue exists, and the others wait.
    let playing = async {
        assert!(
            stays_quiet(&binding, &mut right).await,
            "a call left without a turn"
        );
        let mut offer = offer;
        for n in 1..=3_u32 {
            let frame = told::<H::Binding>(offer, Ok(()));
            assert_eq!(
                frame.payload,
                n.to_le_bytes(),
                "the calls left out of order"
            );
            let Some((leave, waits)) = frame.header.leave.zip(frame.header.waits) else {
                unreachable!("the offer does not say how long it may wait: {frame:?}");
            };
            assert!(
                leave <= waits.saturating_sub(MARGIN) && !leave.is_zero(),
                "{leave:?} of {waits:?}"
            );
            answered(left, RIGHT, &frame, n).await;
            if n == 3 {
                return;
            }
            offer = comes(&binding, &mut right).await;
        }
    };
    let (answers, ()) = join(join_all(calls), playing).await;
    assert_eq!(answers, [Ok(1), Ok(2), Ok(3)]);
}

/// An attempt takes no turn: while the only one of a full grain is out, it
/// leaves at once, ahead of the call that waits in the queue of the grain, to
/// wait for room on the silo of the grain.
pub async fn attempts_to_a_full_grain_elsewhere_take_no_turn<H: Harness>(binding: H::Binding) {
    let key = 150;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Remote, offering(1), key).await;
    let counter = GrainId::<CounterApi>::new(key);
    let asked = all_ask(left, key, 2);
    let playing = async {
        for _ in 0..2 {
            told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        }
        // The turn stays out until the link hears what became of this offer.
        let offer = comes(&binding, &mut right).await;
        assert!(offer.0.header.leave.is_some(), "it has no leave");
        let entry = Entry {
            position: 1,
            message: Fingerprint::message::<Add>(),
            payload: 1_u32.to_le_bytes().to_vec(),
            ttl: None,
        };
        let attempt = Attempt {
            channel: ChannelId::from_bytes([7; 16]),
            limit: Duration::MAX,
            entries: alloc::vec![entry],
        };
        let mut attempting = pin!(left.attempt_local(&counter, attempt));
        let came = {
            let next = pin!(comes(&binding, &mut right));
            let Either::Right((came, _)) = select(attempting.as_mut(), next).await else {
                unreachable!("the attempt waited for a turn");
            };
            came
        };
        let frame = told::<H::Binding>(came, Ok(()));
        assert_eq!(
            frame.header.message, ATTEMPT,
            "a call left before the attempt"
        );
        // The other call waited all along: it leaves once the turn is back.
        let frame = told::<H::Binding>(offer, Ok(()));
        answered(left, RIGHT, &frame, 1).await;
        let frame = told::<H::Binding>(comes(&binding, &mut right).await, Ok(()));
        assert!(frame.header.leave.is_some(), "it left without a turn");
        answered(left, RIGHT, &frame, 2).await;
    };
    let (mut asked, ()) = join(asked, playing).await;
    asked.sort_unstable_by_key(|asked| asked.unwrap_or_default());
    assert_eq!(asked, [Ok(1), Ok(2)]);
}

/// Of two calls whose time runs out, the one that waits is told that it was
/// refused, and the one offered that there is no reply. Neither is sent again
/// after that, although the grain's silo gives the offered one back.
pub async fn calls_that_time_out_hear_whether_they_were_away<H: Harness>(binding: H::Binding) {
    let key = 142;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Remote, offering(1), key).await;
    let asked = all_ask(left, key, 2);
    let offering = async {
        let first = [
            comes(&binding, &mut right).await,
            comes(&binding, &mut right).await,
        ];
        for came in first {
            told::<H::Binding>(came, Err(Declined::Full));
        }
        let offer = comes(&binding, &mut right).await;
        assert!(offer.0.header.leave.is_some(), "it has no leave");
        // The other one gets the turn of this once its leave ended.
        told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        (offer, right)
    };
    let (mut asked, (offer, mut right)) = join(asked, offering).await;
    asked.sort_unstable_by_key(|asked| *asked == Err(CallError::NoReply));
    let refused = CallError::Refused(Refusal::Full);
    assert_eq!(asked, [Err(refused), Err(CallError::NoReply)]);
    told::<H::Binding>(offer, Err(Declined::Full));
    binding.sleep(RESPONSE_TIMEOUT).await;
    assert!(
        stays_quiet(&binding, &mut right).await,
        "a call was sent after its caller heard how it ended"
    );
}

/// A call that a fenced silo gave back while it was offered, whose time runs
/// out before the fence is over, was refused, not as for a full grain, and is
/// not sent once it is.
pub async fn offered_calls_a_fence_holds_back_are_refused_and_never_sent<H: Harness>(
    binding: H::Binding,
) {
    let key = 143;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Remote, offering(1), key).await;
    let asked = all_ask(left, key, 1);
    let playing = async {
        told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        let fenced = Err(Declined::Fenced(RESPONSE_TIMEOUT * 2));
        told::<H::Binding>(comes(&binding, &mut right).await, fenced);
        right
    };
    let (asked, mut right) = join(asked, playing).await;
    assert_eq!(asked, [Err(CallError::Refused(Refusal::Other))]);
    binding.sleep(RESPONSE_TIMEOUT * 3).await;
    assert!(
        stays_quiet(&binding, &mut right).await,
        "the refused call was sent after the fence"
    );
}

/// Calls waiting for a full grain follow it to the silo that took it over from
/// a fenced one, again a few at a time.
pub async fn waiting_calls_follow_a_grain_a_fenced_silo_lost<H: Harness>(binding: H::Binding) {
    let key = 144;
    let (ref left, mut right, mut third) =
        wired::<H>(&binding, Role::Remote, offering(1), key).await;
    let asked = all_ask(left, key, 3);
    let playing = async {
        for _ in 0..3 {
            told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        }
        let offer = comes(&binding, &mut right).await;
        assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
        claim_as(left, THIRD, key).await;
        told::<H::Binding>(offer, Err(Declined::Fenced(Duration::from_millis(1))));
        for value in 1..=3 {
            let offer = comes(&binding, &mut third).await;
            assert!(offer.0.header.leave.is_some(), "it left without a turn");
            assert!(
                stays_quiet(&binding, &mut third).await,
                "two calls were offered at once"
            );
            let frame = told::<H::Binding>(offer, Ok(()));
            answered(left, THIRD, &frame, value).await;
        }
        assert!(stays_quiet(&binding, &mut right).await, "a call went back");
    };
    let (mut asked, ()) = join(asked, playing).await;
    asked.sort_unstable_by_key(|asked| asked.unwrap_or_default());
    assert_eq!(asked, [Ok(1), Ok(2), Ok(3)]);
}

/// A call waiting for a full grain that moved to its caller's silo is served
/// there once it has room, and refused without running when it stays full.
pub async fn waiting_calls_wait_for_room_at_home_too<H: Harness>(binding: H::Binding) {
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
        let asked = all_ask(left, HELD, 1);
        let playing = async {
            told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
            let offer = comes(&binding, &mut right).await;
            assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
            fill_at_home(left, &mut entering).await;
            told::<H::Binding>(offer, Err(Declined::Fenced(Duration::from_millis(1))));
            if served {
                drop(release);
                None
            } else {
                Some(release)
            }
        };
        let (asked, release) = join(asked, playing).await;
        drop(release);
        binding.sleep(RESPONSE_TIMEOUT / 2).await;
        if served {
            assert_eq!(asked, [Ok(3)]);
        } else {
            // The fence came before the full grain.
            assert_eq!(asked, [Err(CallError::Refused(Refusal::Full))]);
            assert_eq!(count(left, HELD).await, Ok(2), "the refused call ran");
        }
    }
}

/// Calls that a silo which crashed held for its full grain end without a
/// reply, and those that waited behind them as refused, none after its
/// deadline: not as for a full grain, since they got their turn and then found
/// nobody.
pub async fn calls_waiting_for_a_grain_whose_silo_crashed_end_in_time<H: Harness>(
    binding: H::Binding,
) {
    let key = 145;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Remote, offering(2), key).await;
    let started = binding.now();
    let asked = all_ask(left, key, 5);
    let crashing = async {
        for _ in 0..5 {
            told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        }
        let offers = [
            comes(&binding, &mut right).await,
            comes(&binding, &mut right).await,
        ];
        drop((offers, right));
    };
    let (asked, ()) = join(asked, crashing).await;
    let waited = binding.now().saturating_sub(started);
    let heard = |error| asked.iter().filter(|asked| **asked == Err(error)).count();
    assert_eq!(
        (
            heard(CallError::NoReply),
            heard(CallError::Refused(Refusal::Other))
        ),
        (2, 3),
        "{asked:?}"
    );
    assert!(waited < RESPONSE_TIMEOUT * 3 / 2, "they waited {waited:?}");
}

/// No more calls than allowed are offered to a full grain over a link that
/// loses receipts until the leaves of those lost ended, also when nothing
/// waited for the grain in between. The queue goes on after that.
pub async fn offers_whose_receipts_are_lost_keep_their_turns<H: Harness>(binding: H::Binding) {
    let key = 146;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Remote, offering(2), key).await;
    let asked = all_ask(left, key, 2);
    let losing = async {
        let mut ends = Duration::ZERO;
        for _ in 0..2 {
            told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
        }
        for _ in 0..2 {
            let (frame, _lost) = comes(&binding, &mut right).await;
            let leave = frame.header.leave.unwrap_or_default();
            ends = binding.now().saturating_add(leave);
        }
        (right, ends)
    };
    let (asked, (mut right, ends)) = join(asked, losing).await;
    assert_eq!(asked, [Err(CallError::NoReply); 2]);
    // Nothing waits any more, and the turns are still out.
    assert!(binding.now() < ends, "the leaves ended already");
    let asked = all_ask(left, key, 3);
    let served = async {
        for value in 1..=3 {
            let offer = comes(&binding, &mut right).await;
            // A link takes a moment, so the leaves counted from there on end
            // later than those of the turns.
            let early = ends.saturating_sub(binding.now());
            assert!(early <= AGAIN, "a call was offered {early:?} early");
            let frame = told::<H::Binding>(offer, Ok(()));
            assert!(frame.header.leave.is_some() || value > 1, "it has no leave");
            answered(left, RIGHT, &frame, value).await;
        }
    };
    let (mut asked, ()) = join(asked, served).await;
    asked.sort_unstable_by_key(|asked| asked.unwrap_or_default());
    assert_eq!(asked, [Ok(1), Ok(2), Ok(3)]);
}

/// A caller that stopped waiting gets no turn, whether its call came back
/// before or never left: the next one that waits has it.
pub async fn calls_nobody_waits_for_get_no_turn<H: Harness>(binding: H::Binding) {
    let key = 147;
    let (ref left, mut right, _third) = wired::<H>(&binding, Role::Remote, offering(1), key).await;
    let counter = GrainId::<CounterApi>::new(key);
    let mut asked = Vec::new();
    for n in 1..=2 {
        let requested = left.request_local(&counter, Add(n));
        let (awaiting, came) = join(requested, comes(&binding, &mut right)).await;
        asked.push((awaiting.ok(), came));
    }
    let mut awaiting = Vec::new();
    for (asked, came) in asked {
        told::<H::Binding>(came, Err(Declined::Full));
        awaiting.push(asked);
    }
    let offer = comes(&binding, &mut right).await;
    let mut never_left = alloc::boxed::Box::pin(left.request_local(&counter, Add(3)));
    let last = left.request_local(&counter, Add(4));
    let last = async move { reply(last.await.ok()).await };
    let mut last = alloc::boxed::Box::pin(last);
    for _ in 0..2 {
        assert!(once(&mut never_left).await.is_pending());
        assert!(once(&mut last).await.is_pending());
        binding.sleep(SETTLE).await;
    }
    drop((never_left, awaiting));
    let frame = told::<H::Binding>(offer, Ok(()));
    assert_eq!(frame.payload, 1_u32.to_le_bytes());
    let served = async {
        let frame = told::<H::Binding>(comes(&binding, &mut right).await, Ok(()));
        assert_eq!(frame.payload, 4_u32.to_le_bytes(), "nobody waits for it");
        answered(left, RIGHT, &frame, 4).await;
    };
    assert_eq!(join(last, served).await.0, Ok(4));
    assert!(stays_quiet(&binding, &mut right).await, "a call left late");
}

/// [`LEFT`], which believes counter `key` to live on [`RIGHT`], and [`RIGHT`],
/// which sends its calls on to [`THIRD`].
struct SentOn<B: Binding> {
    left: Client<Kit<B>>,
    right: Client<Kit<B>>,
    running: Running<Kit<B>>,
    third: KitInbox<B>,
}

impl<B: Binding + SpawnLocal + Clone> SentOn<B> {
    async fn new<H: Harness<Binding = B>>(binding: &B, key: u32, config: ClusterConfig) -> Self {
        Self::holding::<H>(binding, key, config, (Tuning::LOOSE, None)).await
    }

    /// One of silos as `tuning` says, whose [`RIGHT`] has links that hold
    /// requests as `hold` says.
    async fn holding<H: Harness<Binding = B>>(
        binding: &B,
        key: u32,
        config: ClusterConfig,
        (tuning, hold): (Tuning, Option<Holding<B>>),
    ) -> Self {
        let (to_third, third) = B::Channels::channel(Capacity::Unbounded);
        let ((left, right, running), _wires) = linked_cluster::<H>(
            binding.clone(),
            (Role::Remote, Role::Host),
            Some(AGAIN),
            config,
            tuning,
            (None, (None, hold), None, None, None),
            (Some(to_third), None, |_| {}),
        );
        let (left, right) = (&Client::new(&left), &Client::new(&right));
        advertised(binding, left).await;
        assert_eq!(count(left, key).await, Ok(0));
        let moved = eventually(binding, || async {
            claims_as(right, THIRD, key).await == Ok(Ok(()))
        });
        assert!(moved.await, "the counter never retired");
        Self {
            left: left.clone(),
            right: right.clone(),
            running,
            third,
        }
    }
}

/// A call that a second silo sent on to a full grain waits on that silo. It is
/// served once the grain has room, and refused while its caller still waits
/// when it has none.
pub async fn calls_sent_on_to_a_full_grain_wait_on_the_silo_that_sent_them<H: Harness>(
    binding: H::Binding,
) {
    let key = 148;
    let mut on = SentOn::new::<H>(&binding, key, offering(1)).await;
    let left = &on.left;
    let asked = all_ask(left, key, 1);
    let serving = async {
        told::<H::Binding>(comes(&binding, &mut on.third).await, Err(Declined::Full));
        let offer = comes(&binding, &mut on.third).await;
        let frame = told::<H::Binding>(offer, Ok(()));
        assert!(frame.header.leave.is_some(), "it has no leave");
        assert_eq!(frame.peer, Some(LEFT));
        answered(left, THIRD, &frame, 7).await;
    };
    assert_eq!(join(asked, serving).await.0, [Ok(7)]);

    // The caller's silo knows by now where that grain lives.
    let key = 150;
    let mut on = SentOn::new::<H>(&binding, key, offering(1)).await;
    let left = &on.left;
    let started = binding.now();
    let asked = pin!(all_ask(left, key, 2));
    let refusing = async {
        loop {
            let came = comes(&binding, &mut on.third).await;
            told::<H::Binding>(came, Err(Declined::Full));
        }
    };
    let Either::Left((asked, _)) = select(asked, pin!(refusing)).await;
    let waited = binding.now().saturating_sub(started);
    assert_eq!(asked, [Err(CallError::Refused(Refusal::Full)); 2]);
    assert!(
        waited >= RESPONSE_TIMEOUT / 2 && waited < RESPONSE_TIMEOUT.saturating_sub(MARGIN / 2),
        "the calls were refused after {waited:?}"
    );
}

/// A silo that drains waits for the calls of another silo that it keeps for a
/// full grain, whether they wait or are offered, and says that it was cut
/// short when its window passed first. Their caller is answered all the same.
pub async fn drains_wait_for_calls_kept_for_a_full_grain<H: Harness>(binding: H::Binding) {
    for window in [None, Some(SETTLE)] {
        let key = 149;
        let mut on = SentOn::new::<H>(&binding, key, offering(1)).await;
        let left = &on.left;
        let asked = all_ask(left, key, 2);
        let playing = async {
            for _ in 0..2 {
                told::<H::Binding>(comes(&binding, &mut on.third).await, Err(Declined::Full));
            }
            let offer = comes(&binding, &mut on.third).await;
            let mut draining = alloc::boxed::Box::pin(on.running.drain(DrainConfig { window }));
            if window.is_some() {
                let drained = in_time(&binding, "the drain", draining).await;
                assert!(drained.cut_short, "{drained:?}");
                let frame = told::<H::Binding>(offer, Ok(()));
                answered(left, THIRD, &frame, 1).await;
                let offer = comes(&binding, &mut on.third).await;
                let frame = told::<H::Binding>(offer, Ok(()));
                answered(left, THIRD, &frame, 2).await;
                return;
            }
            let waits = pin!(binding.sleep(SETTLE));
            let waits = matches!(select(&mut draining, waits).await, Either::Right(_));
            assert!(waits, "the drain did not wait for the call that waits");
            let frame = told::<H::Binding>(offer, Ok(()));
            answered(left, THIRD, &frame, 1).await;
            let coming = pin!(comes(&binding, &mut on.third));
            let Either::Right((offer, _)) = select(&mut draining, coming).await else {
                unreachable!("the drain did not wait for the call it let go");
            };
            // The ingress keeps no call now: only the offer is left.
            let waits = pin!(binding.sleep(SETTLE));
            let waits = matches!(select(&mut draining, waits).await, Either::Right(_));
            assert!(waits, "the drain did not wait for the call that is offered");
            let frame = told::<H::Binding>(offer, Ok(()));
            answered(left, THIRD, &frame, 2).await;
            let drained = in_time(&binding, "the drain", draining).await;
            assert!(drained.is_clean(), "{drained:?}");
        };
        let (mut asked, ()) = join(asked, playing).await;
        asked.sort_unstable_by_key(|asked| asked.unwrap_or_default());
        assert_eq!(asked, [Ok(1), Ok(2)], "the window is {window:?}");
    }
}

/// A silo that drains waits for a call of another silo that is offered to a
/// full grain also once its leave ended, until it hears how the call fared:
/// the call may come back only then, and its caller is answered in time. A
/// peer that never says so cuts the drain short.
pub async fn drains_wait_for_offers_whose_receipt_is_late<H: Harness>(binding: H::Binding) {
    for silent in [false, true] {
        let key = 151;
        // Time enough for a late answer to reach the caller.
        let mut config = offering(1);
        config.refusal_margin = RESPONSE_TIMEOUT / 2;
        let mut on = SentOn::new::<H>(&binding, key, config).await;
        let asked = all_ask(&on.left, key, 1);
        let playing = async {
            told::<H::Binding>(comes(&binding, &mut on.third).await, Err(Declined::Full));
            let offer = comes(&binding, &mut on.third).await;
            let leave = offer.0.header.leave.unwrap_or_default();
            assert!(!leave.is_zero(), "it has no leave");
            let mut draining = alloc::boxed::Box::pin(on.running.drain(DrainConfig::default()));
            let waits = pin!(binding.sleep(leave + SETTLE));
            let waits = matches!(select(&mut draining, waits).await, Either::Right(_));
            assert!(waits, "the drain did not wait for the receipt");
            let mut offer = Some(offer);
            let late = offer.take_if(|_| !silent);
            let late = late.map(|offer| told::<H::Binding>(offer, Err(Declined::Full)));
            let drained = in_time(&binding, "the drain", draining).await;
            assert_eq!(drained.cut_short, late.is_none(), "{drained:?}");
        };
        let (asked, ()) = join(asked, playing).await;
        let heard = if silent {
            CallError::NoReply
        } else {
            CallError::Refused(Refusal::Full)
        };
        assert_eq!(asked, [Err(heard)], "the peer is silent: {silent}");
    }
}

/// The next request that a link of a silo holds.
async fn reaches_link<B: Binding>(binding: &B, held: &mut Receiver<B, HeldSend<B>>) -> HeldSend<B> {
    let Some(held) = in_time(binding, "a request", B::Channels::recv(held)).await else {
        unreachable!("the silo outlives the scenario");
    };
    held
}

/// Whether the link that holds `held` takes it.
fn decided<B: Binding>(held: &HeldSend<B>, taken: bool) {
    assert!(B::Channels::try_send(&held.decide, taken).is_ok());
}

/// A call of another silo that is offered, and that its link refuses, keeps its
/// place before the calls that came after it. A drain waits for it meanwhile.
pub async fn offers_a_link_refuses_keep_their_place<H: Harness>(binding: H::Binding) {
    let (key, other) = (152, 153);
    let (gate, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let links = Some(Holding::Abreast(gate));
    let mut on = SentOn::holding::<H>(&binding, key, offering(1), (Tuning::LOOSE, links)).await;
    let (ref left, ref right) = (on.left, on.right);
    assert_eq!(claims_as(right, THIRD, other).await, Ok(Ok(())));
    let asked = join_all([1, 2, 3].map(|n| ask::<_, CounterApi, _>(left, key, Add(n))));
    let playing = async {
        let mut came = Vec::new();
        for _ in 0..3 {
            decided(&reaches_link(&binding, &mut held).await, true);
            came.push(comes(&binding, &mut on.third).await);
        }
        let mut came = came.into_iter();
        let oldest = came
            .next()
            .map(|came| told::<H::Binding>(came, Err(Declined::Full)));
        let oldest = oldest.map_or_else(Vec::new, |frame| frame.payload);
        let mut offer = reaches_link(&binding, &mut held).await;
        assert_eq!(offer.payload, oldest);
        for came in came {
            told::<H::Binding>(came, Err(Declined::Full));
        }
        // Another one has its turn while it rests, once that came back too.
        while offer.payload == oldest {
            decided(&offer, false);
            offer = reaches_link(&binding, &mut held).await;
        }
        binding.sleep(SETTLE).await;
        // The calls grain hears of this call, and by then of the end of the
        // rest.
        let asked = ask::<_, CounterApi, _>(right, other, Add(9));
        let answering = async {
            decided(&reaches_link(&binding, &mut held).await, true);
            let frame = told::<H::Binding>(comes(&binding, &mut on.third).await, Ok(()));
            answered(right, THIRD, &frame, 9).await;
        };
        assert_eq!(join(asked, answering).await.0, Ok(9));

        let mut draining = alloc::boxed::Box::pin(on.running.drain(DrainConfig::default()));
        let serve = async |offer, third: &mut KitInbox<H::Binding>| {
            decided(&offer, true);
            let frame = told::<H::Binding>(comes(&binding, third).await, Ok(()));
            answered(left, THIRD, &frame, 7).await;
        };
        let serving = async {
            serve(offer, &mut on.third).await;
            let offer = reaches_link(&binding, &mut held).await;
            assert_eq!(offer.payload, oldest, "the oldest call lost its place");
            decided(&offer, false);
            serve(reaches_link(&binding, &mut held).await, &mut on.third).await;
            decided(&reaches_link(&binding, &mut held).await, true);
            comes(&binding, &mut on.third).await
        };
        let Either::Right((last, _)) = select(&mut draining, pin!(serving)).await else {
            unreachable!("the drain did not wait for the calls");
        };
        let frame = told::<H::Binding>(last, Ok(()));
        answered(left, THIRD, &frame, 7).await;
        let drained = in_time(&binding, "the drain", draining).await;
        assert!(drained.is_clean(), "{drained:?}");
    };
    assert_eq!(join(asked, playing).await.0, [Ok(7); 3]);
}

/// Right with own calls to a counter that is full on [`THIRD`], each of which
/// its link holds, and counter `other` there, which has room.
struct Own<B: Binding> {
    binding: B,
    on: SentOn<B>,
    held: Receiver<B, HeldSend<B>>,
    key: u32,
    other: u32,
}

impl<B: Binding + SpawnLocal + Clone> Own<B> {
    async fn new<H: Harness<Binding = B>>(binding: B, (key, other): (u32, u32)) -> Self {
        let (gate, held) = B::Channels::channel(Capacity::Unbounded);
        let links = Some(Holding::Abreast(gate));
        // A turn that nobody gives back ends only after the test gave up.
        let tuning = Tuning {
            response_timeout: RESPONSE_TIMEOUT * 10,
            ..Tuning::LOOSE
        };
        let on = SentOn::holding::<H>(&binding, key, offering(1), (tuning, links)).await;
        assert_eq!(claims_as(&on.right, THIRD, other).await, Ok(Ok(())));
        Self {
            binding,
            on,
            held,
            key,
            other,
        }
    }

    /// Call the full counter, adding `n`.
    fn ask(&self, n: u32) -> impl Future<Output = Result<u32, CallError>> + use<B> {
        let (right, key) = (self.on.right.clone(), self.key);
        async move { ask::<_, CounterApi, _>(&right, key, Add(n)).await }
    }

    /// The next request the link is handed.
    async fn offer(&mut self) -> HeldSend<B> {
        reaches_link(&self.binding, &mut self.held).await
    }

    /// The link takes `offer`, and its grain answers `value`.
    async fn serve(&mut self, offer: &HeldSend<B>, value: u32) {
        decided(offer, true);
        let came = comes(&self.binding, &mut self.on.third).await;
        let frame = told::<B>(came, Ok(()));
        answered(&self.on.right, THIRD, &frame, value).await;
    }

    /// Another call is served, which its link refuses `refusals` times first.
    /// The calls grain heard by then of all that asked before it, and also of
    /// those that asked again because the link refused them before it.
    async fn catch_up(&mut self, refusals: usize) {
        let right = self.on.right.clone();
        let asked = ask::<_, CounterApi, _>(&right, self.other, Add(9));
        let serving = async {
            for _ in 0..refusals {
                decided(&self.offer().await, false);
            }
            let offer = self.offer().await;
            self.serve(&offer, 9).await;
        };
        assert_eq!(join(asked, serving).await.0, Ok(9));
    }

    /// The first call comes back from the full counter, and is offered again.
    async fn comes_back(&mut self) -> HeldSend<B> {
        decided(&self.offer().await, true);
        let came = comes(&self.binding, &mut self.on.third).await;
        told::<B>(came, Err(Declined::Full));
        self.offer().await
    }
}

/// A silo's own call that waited for its turn, and that the link refuses then,
/// gives the turn back at once: it gets another before its first one would end.
pub async fn own_offers_a_link_refuses_free_their_turn<H: Harness>(binding: H::Binding) {
    let mut own = Own::new::<H>(binding, (154, 155)).await;
    let first = own.ask(1);
    let playing = async {
        let offer = own.comes_back().await;
        let second = own.ask(2);
        let playing = async {
            own.catch_up(0).await;
            own.serve(&offer, 7).await;
            decided(&own.offer().await, false);
            let offer = own.offer().await;
            own.serve(&offer, 8).await;
        };
        join(second, playing).await.0
    };
    assert_eq!(join(first, playing).await, (Ok(7), Ok(8)));
}

/// A silo's own call that the link refuses leaves before those that came after
/// it, once it asks again. A younger one may leave while it rests.
pub async fn own_offers_a_link_refuses_keep_their_place<H: Harness>(binding: H::Binding) {
    let mut own = Own::new::<H>(binding, (156, 157)).await;
    let first = own.ask(1);
    let playing = async {
        let offer = own.comes_back().await;
        let asked = join_all([2, 3, 4].map(|n| own.ask(n)));
        let playing = async {
            own.catch_up(0).await;
            own.serve(&offer, 7).await;
            let oldest = own.offer().await;
            decided(&oldest, false);
            let younger = own.offer().await;
            assert_ne!(younger.payload, oldest.payload, "it did not rest");
            own.catch_up(1).await;
            own.serve(&younger, 7).await;
            let next = own.offer().await;
            assert_eq!(next.payload, oldest.payload, "it lost its place");
            own.serve(&next, 7).await;
            let last = own.offer().await;
            own.serve(&last, 7).await;
        };
        join(asked, playing).await.0
    };
    let (first, asked) = join(first, playing).await;
    assert_eq!((first, asked), (Ok(7), alloc::vec![Ok(7); 3]));
}

/// A silo's own call whose caller goes away while the link decides gives its
/// turn back once the link refuses it, whether or not the caller was still
/// there then. The next call leaves at once, and no drain waits.
pub async fn offers_refused_once_their_caller_left_free_their_turn<H: Harness>(
    binding: H::Binding,
) {
    for late in [false, true] {
        caller_leaves::<H>(binding.clone(), (158, 159), late, false).await;
    }
}

/// A silo's own call whose caller goes away while the link decides keeps its
/// turn when the link takes it, until the full grain's silo says how it fared:
/// the next call leaves only then.
pub async fn offers_taken_once_their_caller_left_keep_their_turn<H: Harness>(binding: H::Binding) {
    for late in [false, true] {
        caller_leaves::<H>(binding.clone(), (160, 161), late, true).await;
    }
}

/// The caller of a call that the link holds goes away, before the link decided
/// or, if `late`, before it read that. The link `takes` the call or refuses
/// it. Another call waits behind it, and a drain ends the test.
async fn caller_leaves<H: Harness>(binding: H::Binding, keys: (u32, u32), late: bool, takes: bool) {
    let mut own = Own::new::<H>(binding.clone(), keys).await;
    let first = own.ask(1);
    let playing = async {
        let offer = own.comes_back().await;
        let mut leaving = alloc::boxed::Box::pin(own.ask(2));
        let playing = async {
            own.catch_up(0).await;
            own.serve(&offer, 7).await;
            own.offer().await
        };
        let Either::Right((offer, _)) = select(&mut leaving, pin!(playing)).await else {
            unreachable!("the call ended before the link had it");
        };
        let last = own.ask(3);
        let playing = async {
            own.catch_up(0).await;
            let mut leaving = Some(leaving);
            if !late {
                leaving = None;
                own.catch_up(0).await;
            }
            decided(&offer, takes);
            let came = if takes {
                Some(comes(&binding, &mut own.on.third).await)
            } else {
                None
            };
            if late {
                own.catch_up(0).await;
            }
            drop(leaving);
            if let Some(came) = came {
                // Each fails if the last call is offered instead.
                own.catch_up(0).await;
                own.catch_up(0).await;
                told::<H::Binding>(came, Ok(()));
            }
            let offer = own.offer().await;
            own.serve(&offer, 8).await;
        };
        join(last, playing).await.0
    };
    assert_eq!(join(first, playing).await, (Ok(7), Ok(8)), "late: {late}");
    let drained = own.on.running.drain(DrainConfig::default());
    let drained = in_time(&binding, "the drain", drained).await;
    assert!(drained.is_clean(), "{drained:?}");
}

/// Expands the scenario of a full grain whose callers on the silo never stop,
/// for a [`Harness`] whose channels serve those who wait for room in order, as
/// those of tokio and embassy do.
#[macro_export]
macro_rules! fair_tests {
    ($harness:ty) => {
        #[test]
        fn offered_calls_get_their_turn_among_callers_on_the_silo() {
            <$harness as $crate::Harness>::run(
                $crate::queues::offered_calls_get_their_turn_among_callers_on_the_silo::<$harness>,
            );
        }
    };
}
