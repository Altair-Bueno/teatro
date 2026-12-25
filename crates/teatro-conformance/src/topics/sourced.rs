//! Items that a source outside the cluster keeps, handed out by a silo.
//!
//! Each scenario plays the source: it hands items out as a silo taking them
//! from the source would, and sees what that silo would tell the source. Some
//! publish the item first and read it from the source. An item it did not hear
//! [`HandedOut::Done`] for is one the source keeps.

use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface as _;
use teatro::runtime::Fingerprint;
use teatro::system::Kind;
use teatro::system::Locate;
use teatro::system::Located;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::HandedOut;
use teatro_silo::HostConfig;
use teatro_silo::MemoryStores;
use teatro_silo::NotStarted;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
use teatro_silo::StoredConfig;
use teatro_silo::Undeliverable;
use teatro_silo::local;

use crate::Add;
use crate::Busy;
use crate::CounterApi;
use crate::Harness;
use crate::Heard;
use crate::Holding;
use crate::Kit;
use crate::KitPeer;
use crate::LEFT;
use crate::Lapse;
use crate::Listen;
use crate::MUTE;
use crate::OPENED;
use crate::REACTOR;
use crate::REACTOR_NEXT;
use crate::REACTOR_OUT;
use crate::REACTOR_STREAM;
use crate::RELUCTANT;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::SourcePublisher;
use crate::TickCounters;
use crate::Ticks;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::counter_key;
use crate::directory;
use crate::drain_fully;
use crate::ended_within;
use crate::eventually;
use crate::kit::silo::kit_config;
use crate::sourced_cluster;
use crate::tick;

/// The stream of the scenarios.
const STREAM: u32 = 31;

/// A counter on [`LEFT`].
const NEAR: u32 = 71;

/// A counter on [`RIGHT`].
const FAR: u32 = 72;

/// Another counter on [`LEFT`].
const ALSO: u32 = 73;

/// How long the claims of a silo fenced by these scenarios still hold: longer
/// than a scenario lasts, so that no other silo takes its grains.
const LAPSES_LATE: Duration = Duration::from_secs(60);

/// Long enough for a message that should not have been sent to arrive.
const SETTLED: Duration = Duration::from_millis(50);

/// Delivery that goes on until a subscriber answers.
const PATIENT: Tuning = Tuning {
    delivery_attempts: Capacity::Unbounded,
    ..Tuning::LOOSE
};

type Items<B> = <<B as Binding>::Channels as Channels>::Receiver<(u32, u32)>;

/// Hand `item` of `stream` out from `silo` to the counters listening.
fn hand_out<B: Binding + SpawnLocal>(
    silo: &SiloHandle<Kit<B>>,
    stream: u32,
    item: u32,
) -> impl Future<Output = HandedOut> {
    local::hand_out::<Ticks, CounterApi, Heard, _>(silo, stream, item)
}

/// The item the source was given and did not hand out yet, with its stream.
fn kept<B: Binding>(items: &mut Items<B>) -> Option<(u32, u32)> {
    B::Channels::try_recv(items)
}

/// How many one-way messages the silos gave up so far, leaving aside the
/// calls their ingress gave up, which they are told of too.
fn given_up_sends<B: Binding>(
    reports: &mut <B::Channels as Channels>::Receiver<Undeliverable<KitPeer>>,
) -> usize {
    let mut sends = 0;
    while let Some(lost) = B::Channels::try_recv(reports) {
        if lost.header.kind == Kind::Send {
            sends += 1;
        }
    }
    sends
}

async fn listen<B: Binding + SpawnLocal>(client: &Client<Kit<B>>, counter: u32, stream: u32) {
    assert_eq!(
        ask::<_, CounterApi, _>(client, counter, Listen { stream }).await,
        Ok(true)
    );
}

/// Have [`FAR`] listen to [`STREAM`] first, so that its subscribers are kept
/// on [`RIGHT`].
async fn kept_on_right<B: Binding + SpawnLocal>(left: &Client<Kit<B>>, right: &Client<Kit<B>>) {
    listen(right, FAR, STREAM).await;
    assert_eq!(subscribers_at(left).await, Ok(Located::At(RIGHT)));
}

/// Where the directory has the grain keeping the subscribers of [`STREAM`].
async fn subscribers_at<B: Binding + SpawnLocal>(
    client: &Client<Kit<B>>,
) -> Result<Located<KitPeer>, CallError> {
    let subscribers = Locate::new(
        Fingerprint::interface::<TickCounters>(),
        TickCounters::VERSION,
        counter_key(STREAM),
    );
    directory(client, subscribers).await
}

/// Run `scenario` while the frames of the silos holding them are passed on,
/// or lost after a `true` on `cuts` until a `false` there.
async fn cutting<B: Binding>(
    mut decisions: <B::Channels as Channels>::Receiver<<B::Channels as Channels>::Sender<bool>>,
    mut cuts: <B::Channels as Channels>::Receiver<bool>,
    scenario: impl Future<Output = ()>,
) {
    let deciding = pin!(async move {
        let mut cut = false;
        while let Some(decide) = B::Channels::recv(&mut decisions).await {
            while let Some(to) = B::Channels::try_recv(&mut cuts) {
                cut = to;
            }
            let _link_gone = B::Channels::try_send(&decide, !cut);
        }
    });
    match select(pin!(scenario), deciding).await {
        Either::Left(((), _)) => {}
        Either::Right(((), _)) => unreachable!("the links stopped holding frames"),
    }
}

/// Hand `item` of `stream` out from `silo` until it is done, a few times.
async fn done_in_the_end<B: Binding + SpawnLocal>(
    binding: &B,
    silo: &SiloHandle<Kit<B>>,
    stream: u32,
    item: u32,
) -> bool {
    for _attempt in 0..10 {
        if hand_out(silo, stream, item).await == HandedOut::Done {
            return true;
        }
        binding.sleep(Duration::from_millis(5)).await;
    }
    false
}

/// An item reaches every subscriber of its stream, on the silo handing it out
/// and on another, and is done only once all of them answered: while one is
/// held back the source is told nothing.
///
/// Breaks when handing out ends after the first answers, after a number of
/// attempts despite [`delivery_attempts`](teatro_silo::SiloConfig), or
/// without waiting for the subscribers at all.
pub async fn sourced_items_are_done_once_every_subscriber_answered<H: Harness>(
    binding: H::Binding,
) {
    let mut cluster = sourced_cluster::<H>(binding.clone(), PATIENT, (None, None));
    let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
    advertised(&binding, left).await;
    listen(left, NEAR, STREAM).await;
    listen(right, FAR, STREAM).await;
    listen(left, RELUCTANT, STREAM).await;
    tick(right, STREAM, 4).await;
    assert_eq!(kept::<H::Binding>(&mut cluster.items), Some((STREAM, 4)));

    let mut handing = pin!(hand_out(&cluster.left, STREAM, 4));
    let others = pin!(eventually(&binding, || async {
        (count(left, NEAR).await, count(right, FAR).await) == (Ok(4), Ok(4))
    }));
    let Either::Right((heard, _)) = select(handing.as_mut(), others).await else {
        unreachable!("done before the held back subscriber answered");
    };
    assert!(heard, "the others did not hear the item");
    let early = ended_within(&binding, RESPONSE_TIMEOUT, handing.as_mut()).await;
    assert_eq!(early, None, "done although a subscriber did not answer");

    let (done, opened) = join(
        handing,
        ask::<_, CounterApi, _>(left, RELUCTANT, Add(OPENED)),
    )
    .await;
    assert!(opened.is_ok(), "{opened:?}");
    assert_eq!(done, HandedOut::Done);
    assert_eq!(count(left, RELUCTANT).await, Ok(OPENED + 4));
    assert_eq!(count(left, NEAR).await, Ok(4));
    assert_eq!(count(right, FAR).await, Ok(4));
}

/// A silo crashes while it hands an item out, before the source heard how it
/// ended: another silo hands the item out, to all subscribers, those that had
/// it and those that had not.
///
/// The crashing silo keeps the subscribers of the stream too, and one of
/// them, so another silo has to claim both. The crash is played by dropping
/// what the silo hands out, losing every frame between the silos from then on
/// and ending its lease.
///
/// Breaks when handing out notes elsewhere who already heard an item, or when
/// the subscribers are lost with the silo.
pub async fn sourced_items_of_a_silo_that_crashes_reach_every_subscriber<H: Harness>(
    binding: H::Binding,
) {
    let (hold, decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (cut, cuts) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let holds = (
        Some(Holding::InTurn(hold.clone(), true)),
        Some(Holding::InTurn(hold, true)),
    );
    let mut cluster = sourced_cluster::<H>(binding.clone(), PATIENT, holds);
    let scenario = async {
        let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
        advertised(&binding, left).await;
        kept_on_right(left, right).await;
        listen(left, NEAR, STREAM).await;
        listen(left, RELUCTANT, STREAM).await;
        tick(left, STREAM, 4).await;
        assert_eq!(kept::<H::Binding>(&mut cluster.items), Some((STREAM, 4)));

        {
            let handing = pin!(hand_out(&cluster.right, STREAM, 4));
            let others = pin!(eventually(&binding, || async {
                (count(left, NEAR).await, count(right, FAR).await) == (Ok(4), Ok(4))
            }));
            let Either::Right((heard, _)) = select(handing, others).await else {
                unreachable!("done before the held back subscriber answered");
            };
            assert!(heard, "the others did not hear the item");
        }
        let lost = <H::Binding as Binding>::Channels::try_send(&cut, true);
        assert!(lost.is_ok(), "the links stopped holding frames");
        assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));

        let (done, opened) = join(
            done_in_the_end(&binding, &cluster.left, STREAM, 4),
            ask::<_, CounterApi, _>(left, RELUCTANT, Add(OPENED)),
        )
        .await;
        assert!(opened.is_ok(), "{opened:?}");
        assert!(done, "no other silo handed the item out");
        // Those that had it hear it again.
        assert_eq!(count(left, NEAR).await, Ok(8));
        assert_eq!(count(left, FAR).await, Ok(8));
        let reluctant = count(left, RELUCTANT).await;
        assert!(
            matches!(reluctant, Ok(heard) if heard >= OPENED + 4),
            "{reluctant:?}"
        );
    };
    cutting::<H::Binding>(decisions, cuts, scenario).await;
}

/// The silo of a subscriber crashes while an item is handed out: the item is
/// not done while that subscriber is out of reach, and once the lease of its
/// silo ended, it hears the item on another. The one that had it does not hear
/// it again.
///
/// The crash is played by losing every frame between the silos from then on
/// and ending the lease.
///
/// Breaks when an attempt that finds a subscriber out of reach is taken for
/// an answer, when such a subscriber is given up within two response
/// timeouts, or when its attempts are offered to the others too.
pub async fn sourced_items_wait_for_a_subscriber_whose_silo_crashes<H: Harness>(
    binding: H::Binding,
) {
    let (hold, decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (cut, cuts) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let holds = (
        Some(Holding::InTurn(hold.clone(), true)),
        Some(Holding::InTurn(hold, true)),
    );
    let mut cluster = sourced_cluster::<H>(binding.clone(), PATIENT, holds);
    let scenario = async {
        let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
        advertised(&binding, left).await;
        listen(left, NEAR, STREAM).await;
        listen(right, FAR, STREAM).await;

        let lost = <H::Binding as Binding>::Channels::try_send(&cut, true);
        assert!(lost.is_ok(), "the links stopped holding frames");
        let mut handing = pin!(hand_out(&cluster.left, STREAM, 4));
        let early = ended_within(&binding, RESPONSE_TIMEOUT * 2, handing.as_mut()).await;
        assert_eq!(early, None, "done although a subscriber is out of reach");
        assert_eq!(count(left, NEAR).await, Ok(4));

        assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
        assert_eq!(handing.await, HandedOut::Done);
        assert_eq!(count(left, NEAR).await, Ok(4));
        assert_eq!(count(left, FAR).await, Ok(4));
        assert_eq!(given_up_sends::<H::Binding>(&mut cluster.reports), 0);
    };
    cutting::<H::Binding>(decisions, cuts, scenario).await;
}

/// The silo of a subscriber drains while an item is handed out to it, busy:
/// the drain is clean, the item is done, every subscriber heard it once and
/// nothing is reported.
///
/// Breaks when a drain loses an item on its way to a subscriber, has it heard
/// twice or has it reported.
pub async fn sourced_items_are_done_while_a_subscribers_silo_drains<H: Harness>(
    binding: H::Binding,
) {
    let mut cluster = sourced_cluster::<H>(binding.clone(), Tuning::LOOSE, (None, None));
    let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
    advertised(&binding, left).await;
    listen(left, NEAR, STREAM).await;
    listen(right, FAR, STREAM).await;
    let busy = Busy {
        duration: RESPONSE_TIMEOUT / 2,
    };
    let posted = right
        .post_local(&GrainId::<CounterApi>::new(FAR), busy)
        .await;
    assert!(posted.is_ok(), "the message was refused");

    let (done, ()) = join(
        hand_out(&cluster.left, STREAM, 4),
        drain_fully(&cluster.running),
    )
    .await;
    assert_eq!(done, HandedOut::Done);
    assert_eq!(count(left, NEAR).await, Ok(4));
    assert_eq!(count(left, FAR).await, Ok(4));
    assert_eq!(given_up_sends::<H::Binding>(&mut cluster.reports), 0);
}

/// The silo keeping the subscribers of a stream is out of reach: the item is
/// to be handed out again, nobody hears it and nothing is reported as
/// undelivered. Once the subscribers can be kept on another silo, it is
/// handed out.
///
/// Breaks when an unread roster counts as empty, when it is reported as an
/// undelivered item, or when handing out never ends without it.
pub async fn sourced_items_wait_for_the_silo_keeping_their_subscribers<H: Harness>(
    binding: H::Binding,
) {
    let (hold, decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (cut, cuts) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let holds = (Some(Holding::InTurn(hold, true)), None);
    let mut cluster = sourced_cluster::<H>(binding.clone(), Tuning::LOOSE, holds);
    let scenario = async {
        let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
        advertised(&binding, left).await;
        kept_on_right(left, right).await;
        listen(left, NEAR, STREAM).await;
        tick(left, STREAM, 4).await;
        assert_eq!(kept::<H::Binding>(&mut cluster.items), Some((STREAM, 4)));

        let lost = <H::Binding as Binding>::Channels::try_send(&cut, true);
        assert!(lost.is_ok(), "the link stopped holding frames");
        assert_eq!(hand_out(&cluster.left, STREAM, 4).await, HandedOut::Again);
        let reported = <H::Binding as Binding>::Channels::try_recv(&mut cluster.reports);
        assert!(reported.is_none(), "reported {reported:?}");
        assert_eq!(count(left, NEAR).await, Ok(0));
        assert_eq!(count(right, FAR).await, Ok(0));

        // RIGHT still reaches LEFT, so it can leave.
        let _drained = cluster.running.drain(DrainConfig::default()).await;
        let mended = <H::Binding as Binding>::Channels::try_send(&cut, false);
        assert!(mended.is_ok(), "the link stopped holding frames");
        assert!(done_in_the_end(&binding, &cluster.left, STREAM, 4).await);
        assert_eq!(count(left, NEAR).await, Ok(4));
        assert_eq!(count(left, FAR).await, Ok(4));
    };
    cutting::<H::Binding>(decisions, cuts, scenario).await;
}

/// An item is handed out while the silo of one of its subscribers is fenced
/// and that subscriber, busy, still holds its claim there: every attempt for
/// it is refused, so the item is done only with it reported, once. The others
/// hear the item.
///
/// Breaks when an attempt refused by a fence is taken for an answer, so that
/// the source forgets an item nobody was told about.
pub async fn sourced_items_a_fence_refuses_are_reported<H: Harness>(binding: H::Binding) {
    let tuning = Tuning {
        delivery_attempts: Capacity::from_const(2),
        ..Tuning::LOOSE
    };
    let mut cluster = sourced_cluster::<H>(binding.clone(), tuning, (None, None));
    let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
    advertised(&binding, left).await;
    listen(left, NEAR, STREAM).await;
    listen(right, FAR, STREAM).await;
    let busy = Busy {
        duration: RESPONSE_TIMEOUT * 2,
    };
    let posted = right
        .post_local(&GrainId::<CounterApi>::new(FAR), busy)
        .await;
    assert!(posted.is_ok(), "the message was refused");

    cluster.running.fencer().fence_within(LAPSES_LATE);
    assert_eq!(hand_out(&cluster.left, STREAM, 4).await, HandedOut::Done);
    assert_eq!(count(left, NEAR).await, Ok(4));
    let sends = given_up_sends::<H::Binding>(&mut cluster.reports);
    assert_eq!(sends, 1, "who missed the item was not reported once");
}

/// A fenced silo finds no grain, so what it hands out ends as to be handed
/// out again, with nothing reported: another silo hands the item out, and
/// every subscriber hears it, the one of the fenced silo too, which let go of
/// it.
///
/// Breaks when a roster that a fence keeps from being read counts as empty,
/// or when it is reported as an undelivered item.
pub async fn sourced_items_a_fenced_silo_hands_out_wait_for_another<H: Harness>(
    binding: H::Binding,
) {
    let mut cluster = sourced_cluster::<H>(binding.clone(), Tuning::LOOSE, (None, None));
    let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
    advertised(&binding, left).await;
    listen(left, NEAR, STREAM).await;
    listen(right, FAR, STREAM).await;

    cluster.running.fencer().fence_within(LAPSES_LATE);
    assert_eq!(hand_out(&cluster.right, STREAM, 4).await, HandedOut::Again);
    assert_eq!(given_up_sends::<H::Binding>(&mut cluster.reports), 0);
    assert_eq!(count(left, NEAR).await, Ok(0));

    assert!(done_in_the_end(&binding, &cluster.left, STREAM, 4).await);
    assert_eq!(count(left, NEAR).await, Ok(4));
    assert_eq!(count(left, FAR).await, Ok(4));
    assert_eq!(given_up_sends::<H::Binding>(&mut cluster.reports), 0);
}

/// The silo keeping the subscribers of a stream is fenced: while the claims
/// it names lapse later than a message waits, the item is to be handed out
/// again, nobody hears it and nothing is reported as undelivered. Once they
/// lapsed, it is handed out to every subscriber.
///
/// Breaks when a roster that a fence keeps from being read counts as empty,
/// when it is reported as an undelivered item, or when the subscribers stay
/// with the fenced silo or are lost with its grain.
pub async fn sourced_items_wait_out_a_fence_on_their_subscribers_silo<H: Harness>(
    binding: H::Binding,
) {
    let mut cluster = sourced_cluster::<H>(binding.clone(), Tuning::LOOSE, (None, None));
    let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
    advertised(&binding, left).await;
    kept_on_right(left, right).await;
    listen(left, NEAR, STREAM).await;

    let window = RESPONSE_TIMEOUT * 2;
    cluster.running.fencer().fence_within(window);
    assert_eq!(hand_out(&cluster.left, STREAM, 4).await, HandedOut::Again);
    assert_eq!(given_up_sends::<H::Binding>(&mut cluster.reports), 0);
    assert_eq!(count(left, NEAR).await, Ok(0));

    binding.sleep(window).await;
    assert!(done_in_the_end(&binding, &cluster.left, STREAM, 4).await);
    assert_eq!(count(left, NEAR).await, Ok(4));
    assert_eq!(count(left, FAR).await, Ok(4));
    assert_eq!(given_up_sends::<H::Binding>(&mut cluster.reports), 0);
}

/// A subscriber that never answers is given up after the attempts and
/// reported once, and the item is done: the others heard it once.
///
/// Breaks when such a subscriber keeps the item from being done, has it handed
/// out again, is not reported or is reported per attempt, or when its attempts
/// are offered to the others too.
pub async fn sourced_items_are_done_despite_a_mute_subscriber<H: Harness>(binding: H::Binding) {
    let tuning = Tuning {
        delivery_attempts: Capacity::from_const(3),
        ..Tuning::LOOSE
    };
    let mut cluster = sourced_cluster::<H>(binding.clone(), tuning, (None, None));
    let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
    advertised(&binding, left).await;
    listen(left, MUTE, STREAM).await;
    listen(left, NEAR, STREAM).await;
    listen(right, FAR, STREAM).await;

    assert_eq!(hand_out(&cluster.left, STREAM, 4).await, HandedOut::Done);
    let reported = <H::Binding as Binding>::Channels::try_recv(&mut cluster.reports);
    assert!(reported.is_some(), "the mute subscriber was not reported");
    binding.sleep(SETTLED).await;
    let again = <H::Binding as Binding>::Channels::try_recv(&mut cluster.reports);
    assert!(again.is_none(), "reported again: {again:?}");
    assert_eq!(count(left, NEAR).await, Ok(4));
    assert_eq!(count(right, FAR).await, Ok(4));
}

/// A subscriber that subscribes, unsubscribes and publishes in the turn that
/// hears an item holds nobody up, itself included.
///
/// Breaks when the grain keeping the subscribers is busy while the item is
/// handed out, so that the subscriber waits for it.
pub async fn sourced_subscribers_may_use_the_topic_as_they_hear<H: Harness>(binding: H::Binding) {
    let mut cluster = sourced_cluster::<H>(binding.clone(), Tuning::LOOSE, (None, None));
    let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
    advertised(&binding, left).await;
    listen(left, REACTOR, REACTOR_STREAM).await;
    listen(left, ALSO, REACTOR_STREAM).await;
    listen(right, FAR, REACTOR_OUT).await;
    tick(left, REACTOR_STREAM, 4).await;
    let published = kept::<H::Binding>(&mut cluster.items);
    assert_eq!(published, Some((REACTOR_STREAM, 4)));

    let done = hand_out(&cluster.left, REACTOR_STREAM, 4).await;
    assert_eq!(done, HandedOut::Done);
    let reported = <H::Binding as Binding>::Channels::try_recv(&mut cluster.reports);
    assert!(reported.is_none(), "reported {reported:?}");
    assert_eq!(count(left, REACTOR).await, Ok(4));
    assert_eq!(count(left, ALSO).await, Ok(4));

    // What the reactor published.
    let published = kept::<H::Binding>(&mut cluster.items);
    assert_eq!(published, Some((REACTOR_OUT, 4)));
    let done = hand_out(&cluster.left, REACTOR_OUT, 4).await;
    assert_eq!(done, HandedOut::Done);
    assert_eq!(count(right, FAR).await, Ok(4));

    // It left the one stream and joined the other.
    let done = hand_out(&cluster.left, REACTOR_STREAM, 2).await;
    assert_eq!(done, HandedOut::Done);
    assert_eq!(count(left, REACTOR).await, Ok(4));
    assert_eq!(count(left, ALSO).await, Ok(6));
    let done = hand_out(&cluster.left, REACTOR_NEXT, 1).await;
    assert_eq!(done, HandedOut::Done);
    assert_eq!(count(left, REACTOR).await, Ok(5));
}

/// An item of a stream without subscribers is done, and nothing is reported.
///
/// Breaks when an empty roster counts as unread or as an undelivered item.
pub async fn sourced_items_without_subscribers_are_done<H: Harness>(binding: H::Binding) {
    let mut cluster = sourced_cluster::<H>(binding.clone(), Tuning::LOOSE, (None, None));
    advertised(&binding, &Client::new(&cluster.left)).await;
    assert_eq!(hand_out(&cluster.left, STREAM, 4).await, HandedOut::Done);
    assert_eq!(hand_out(&cluster.right, STREAM, 4).await, HandedOut::Done);
    let reported = <H::Binding as Binding>::Channels::try_recv(&mut cluster.reports);
    assert!(reported.is_none(), "reported {reported:?}");
}

/// A silo that stops cleanly takes no more items, finishes those it has and
/// drains: the drain is clean and nobody hears an item twice. The silo that
/// stops keeps the subscribers of the stream, so the next item is handed out
/// once another silo claimed the grain keeping them.
///
/// Breaks when an item is done before its subscribers heard it, when one that
/// is done is still on its way, so that the drain finds it or a subscriber
/// hears it again, when the silos that stay lose the subscribers, or when
/// handing out needs a stream grain that heard of them.
pub async fn sourced_items_survive_a_clean_stop_once<H: Harness>(binding: H::Binding) {
    let mut cluster = sourced_cluster::<H>(binding.clone(), PATIENT, (None, None));
    let (left, right) = (&Client::new(&cluster.left), &Client::new(&cluster.right));
    advertised(&binding, left).await;
    kept_on_right(left, right).await;
    listen(left, NEAR, STREAM).await;
    listen(left, RELUCTANT, STREAM).await;

    let (done, opened) = join(
        hand_out(&cluster.right, STREAM, 4),
        ask::<_, CounterApi, _>(left, RELUCTANT, Add(OPENED)),
    )
    .await;
    assert!(opened.is_ok(), "{opened:?}");
    assert_eq!(done, HandedOut::Done);
    assert_eq!(count(left, RELUCTANT).await, Ok(OPENED + 4));
    assert_eq!(count(left, NEAR).await, Ok(4));
    assert_eq!(count(right, FAR).await, Ok(4));
    drain_fully(&cluster.running).await;

    assert!(done_in_the_end(&binding, &cluster.left, STREAM, 2).await);
    binding.sleep(SETTLED).await;
    assert_eq!(count(left, NEAR).await, Ok(6));
    assert_eq!(count(left, FAR).await, Ok(6));
    assert_eq!(count(left, RELUCTANT).await, Ok(OPENED + 6));
    let reported = <H::Binding as Binding>::Channels::try_recv(&mut cluster.reports);
    assert!(reported.is_none(), "reported {reported:?}");
    assert_eq!(subscribers_at(left).await, Ok(Located::At(LEFT)));
}

/// A silo whose store ends with it does not start with the hosts of an
/// outside source: the source forgets what is done, and the subscribers would
/// be lost with the silo.
///
/// Breaks when such hosts start whatever their store says.
pub async fn sourced_topics_need_a_store_that_outlives_the_silo<H: Harness>(binding: H::Binding) {
    let (source, _items) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let mut boot = Boot::new();
    let hosted = HostConfig::default();
    let rest = (None, kit_config(), None);
    let silo = Kit::lone(&mut boot, binding, hosted, hosted, hosted, rest);
    let publisher = SourcePublisher::<H::Binding>::new(source);
    let publisher = local::pin_all(&mut boot, HostConfig::default(), publisher);
    let _hosts = local::sourced(&mut boot, publisher, MemoryStores)
        .subscriber::<CounterApi, Heard>(StoredConfig::default())
        .finish();
    let started = boot.start(silo);
    assert!(
        matches!(
            started,
            Err(NotStarted::StoreEnds { interface }) if interface == CounterApi::NAME
        ),
        "the silo started, or for another reason did not"
    );
}
