//! Scenarios for the name of a loss when a fence or a drain kept a message
//! back until its time ran out: whichever did so last, on every path.

use core::iter::once;
use core::iter::repeat;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::GrainId;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Continuation;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Kind as FrameKind;
use teatro::system::Wanted;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::SpawnLocal;

use super::Add;
use super::CounterApi;
use super::DRAINING_PEER;
use super::Enlist;
use super::FENCE_MARGIN;
use super::FENCED;
use super::FENCED_PEER;
use super::Harness;
use super::Heard;
use super::Kit;
use super::KitInbox;
use super::LEFT;
use super::LOST;
use super::LOST_TO_DRAIN;
use super::Listen;
use super::NEVER_RECEIVED;
use super::REFUSED;
use super::RESPONSE_TIMEOUT;
use super::RIGHT;
use super::Role;
use super::Sought;
use super::SpawnGate;
use super::StreamApi;
use super::SubscriberType;
use super::THIRD;
use super::Tallied;
use super::TallyApi;
use super::TickCounters;
use super::TickLayout;
use super::Ticks;
use super::Tuning;
use super::UNDECODABLE;
use super::UNSERVED;
use super::add_one;
use super::advertised;
use super::ask;
use super::claim_as;
use super::count;
use super::counter_key;
use super::directory;
use super::directory_as;
use super::drains::DockApi;
use super::drains::Logged;
use super::eventually;
use super::from_right;
use super::reply;
use super::reported_to;
use super::steered_cluster;
use super::tick;
use super::watched_as;

/// How a peer declines a message at first, then until its time runs out, and
/// the tally that counts its loss.
const DECLINES: [([Declined; 2], u32); 4] = [
    ([DRAINING_PEER, DRAINING_PEER], LOST_TO_DRAIN),
    ([FENCED_PEER, FENCED_PEER], FENCED),
    ([DRAINING_PEER, FENCED_PEER], FENCED),
    ([FENCED_PEER, DRAINING_PEER], LOST_TO_DRAIN),
];

/// What `client` tallied for fences and for drains.
async fn tallies<B: Binding + SpawnLocal>(client: Client<Kit<B>>) -> [u32; 2] {
    let mut tallies = [0; 2];
    for (tally, kept) in tallies.iter_mut().zip([FENCED, LOST_TO_DRAIN]) {
        let answer = ask::<_, TallyApi, _>(client, kept, Tallied).await;
        assert!(answer.is_ok(), "tally {kept} answers {answer:?}");
        *tally = answer.unwrap_or_default();
    }
    tallies
}

/// Check that the silo of `client` reports one loss, in `tally`, once the time
/// of what it sent runs out.
async fn reported<B: Binding + SpawnLocal>(binding: &B, client: Client<Kit<B>>, tally: u32) {
    let expected = [FENCED, LOST_TO_DRAIN].map(|kept| u32::from(kept == tally));
    binding.sleep(RESPONSE_TIMEOUT).await;
    let heard = eventually(binding, || async { tallies(client).await != [0; 2] }).await;
    assert!(heard, "no loss was tallied");
    assert_eq!(tallies(client).await, expected, "fences and drains");
}

/// [`reported`], while a peer declines all that comes down `wire`: first as
/// the first of `declines` says, then as the second.
async fn reported_declined<B: Binding + SpawnLocal>(
    binding: &B,
    client: Client<Kit<B>>,
    wire: &mut KitInbox<B>,
    ([first, then], tally): ([Declined; 2], u32),
) {
    let declining = pin!(async {
        for why in once(first).chain(repeat(then)) {
            let Some((_, receipt)) = B::Channels::recv(wire).await else {
                break;
            };
            let _sender_gone = B::Channels::try_send(&receipt, Err(why));
        }
    });
    let reported = pin!(reported(binding, client, tally));
    let Either::Right(_) = select(declining, reported).await else {
        unreachable!("the silo outlives the scenario");
    };
}

/// A silo whose peers the test plays, in role `role`.
fn declined<H: Harness>(binding: &H::Binding, role: Role) -> super::Watched<H::Binding> {
    let config = ClusterConfig::builder().fenced_retry(FENCE_MARGIN).build();
    let gates = (None, None, None, None);
    watched_as::<H>(binding.clone(), role, config, Tuning::LOOSE, gates)
}

/// A one-way message that its grain's silo declines until its time runs out is
/// reported as what that silo said last, on a silo that may host the grain and
/// on one that only sends to it.
pub async fn posts_peers_decline_are_reported_by_the_last_answer<H: Harness>(binding: H::Binding) {
    for role in [Role::Host, Role::Remote] {
        for declines in DECLINES {
            let (left, mut right, _third) = declined::<H>(&binding, role);
            let client = Client::new(left);
            claim_as(client, RIGHT, 750).await;
            let posted = client
                .post_local(&GrainId::<CounterApi>::new(750), Add(1))
                .await;
            assert!(posted.is_ok(), "the message was handed back");
            reported_declined(&binding, client, &mut right, declines).await;
        }
    }
}

/// So is one that a peer sent to a silo that no longer holds the grain, which
/// sends it on.
pub async fn messages_sent_on_are_reported_by_the_last_answer<H: Harness>(binding: H::Binding) {
    for role in [Role::Host, Role::Remote] {
        for declines in DECLINES {
            let (left, _right, mut third) = declined::<H>(&binding, role);
            let client = Client::new(left);
            claim_as(client, THIRD, 751).await;
            from_right(left, add_one(751, FrameKind::Send)).await;
            reported_declined(&binding, client, &mut third, declines).await;
        }
    }
}

/// So is the outcome of a call that another silo made for a grain, whether or
/// not the silo that owes it knows the interface of that grain.
pub async fn outcomes_peers_decline_are_reported_by_the_last_answer<H: Harness>(
    binding: H::Binding,
) {
    let unknown = Continuation {
        interface: Fingerprint::interface::<DockApi>(),
        version: 1,
        key: counter_key(752),
        message: Fingerprint::message::<Logged>(),
        wanted: Wanted::Reply,
        context: alloc::vec::Vec::new(),
    };
    for continuation in [reported_to(752, 753), unknown] {
        for declines in DECLINES {
            let (left, _right, mut third) = declined::<H>(&binding, Role::Host);
            let client = Client::new(left);
            let claim = teatro::system::Claim::new(
                continuation.interface,
                continuation.key.clone(),
                teatro::system::ClaimNumber(1),
            );
            let claimed = directory_as(client, THIRD, claim).await;
            assert_eq!(claimed, Ok(Ok(())));
            let mut asked = add_one(753, FrameKind::Send);
            asked.continuation = Some(continuation.clone());
            from_right(left, asked).await;
            reported_declined(&binding, client, &mut third, declines).await;
            assert_eq!(count(client, 753).await, Ok(1), "the call did not run once");
        }
    }
}

/// An item for a type that the publishing silo hosts, but its fanout does not
/// know, waits out a short fence of that silo within its only attempt, and is
/// heard once. A fence that outlasts it is what the item is reported for.
pub async fn items_for_unknown_types_wait_out_a_fence_of_their_silo<H: Harness>(
    binding: H::Binding,
) {
    for lasts in [false, true] {
        let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
        let (entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
        let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
        let spawns = SpawnGate {
            holds: held_next,
            entered,
            release: released,
        };
        let tuning = Tuning {
            ticks: TickLayout::SubscribersUnknownRight,
            delivery_attempts: Capacity::ONE,
            ..Tuning::LOOSE
        };
        // The next renewal ends the fence. One that lasts is waited out in one
        // wait: an attempt just before the end might get no word in time, which
        // would leave its fate unknown.
        let (renew_every, fenced_retry) = if lasts {
            (RESPONSE_TIMEOUT * 20, RESPONSE_TIMEOUT * 2)
        } else {
            (RESPONSE_TIMEOUT / 5, FENCE_MARGIN)
        };
        let config = ClusterConfig::builder()
            .lease(Duration::from_secs(60))
            .renew_every(renew_every)
            .fence_margin(FENCE_MARGIN)
            .fenced_retry(fenced_retry)
            .build();
        let gates = (None, (None, None), None, None, Some(spawns));
        let roles = (Role::Remote, Role::Host);
        let (left, right, running) =
            steered_cluster::<H>(binding.clone(), roles, None, config, tuning, gates);
        let (left, right) = (Client::new(left), Client::new(right));
        advertised(&binding, left).await;
        let listens = ask::<_, CounterApi, _>(right, 61, Listen { stream: 21 }).await;
        assert_eq!(listens, Ok(true));
        let _held = <H::Binding as Binding>::Channels::try_send(&holds, ());
        tick(right, 21, 3).await;
        let handing = <H::Binding as Binding>::Channels::recv(&mut held).await;
        assert_eq!(handing, Some(()), "the spawner never held the task");
        running.fencer().fence();
        let _let_go = <H::Binding as Binding>::Channels::try_send(&release, ());
        if lasts {
            reported(&binding, right, FENCED).await;
            continue;
        }
        let heard = eventually(&binding, || async { count(right, 61).await == Ok(3) });
        assert!(heard.await, "the item was not heard");
        // The one attempt would be reported lost once its reply is this late.
        binding.sleep(RESPONSE_TIMEOUT * 2).await;
        assert_eq!(count(right, 61).await, Ok(3), "the item was heard twice");
        assert_eq!(tallies(right).await, [0; 2], "fences and drains");
        for tally in [UNSERVED, UNDECODABLE, REFUSED, NEVER_RECEIVED, LOST] {
            assert_eq!(count(right, tally).await, Ok(0), "counter {tally}");
        }
    }
}

/// An item for a type unknown to the publishing silo, whose last host drains,
/// waits within its only attempt for the next host, and leaves for it. Without
/// one it is reported for the drain, and so is an item for a known type.
pub async fn items_for_unknown_types_wait_out_a_drain_of_their_last_host<H: Harness>(
    binding: H::Binding,
) {
    let (known, unknown) = (
        TickLayout::SubscribersRight,
        TickLayout::SubscribersUnknownLeft,
    );
    for (ticks, succeeded) in [(unknown, true), (unknown, false), (known, false)] {
        let tuning = Tuning {
            ticks,
            delivery_attempts: Capacity::ONE,
            ..Tuning::LOOSE
        };
        let config = ClusterConfig::builder().fenced_retry(FENCE_MARGIN).build();
        let gates = (None, None, None, None);
        let (left, _right, mut third) =
            watched_as::<H>(binding.clone(), Role::Host, config, tuning, gates);
        let client = Client::new(left);
        let stream = GrainId::<StreamApi<Ticks>>::new(21);
        let subscribers = SubscriberType::of::<Ticks, CounterApi, Heard>();
        let enlisted = client.request_local(&stream, Enlist(subscribers)).await;
        assert_eq!(reply(enlisted.ok()).await, Ok(()));
        let advertise = |hosting| Advertise {
            interface: Fingerprint::interface::<TickCounters>(),
            version: 1,
            eligible: Eligible::AnyKey,
            hosting,
        };
        let drains = directory_as(client, RIGHT, advertise(Hosting::Draining)).await;
        assert_eq!(drains, Ok(()));
        tick(client, 21, 3).await;
        if !succeeded {
            reported(&binding, client, LOST_TO_DRAIN).await;
            continue;
        }
        let waits = eventually(&binding, || async {
            matches!(directory(client, Sought(counter_key(21))).await, Ok(sought) if sought >= 3)
        });
        assert!(waits.await, "the item was given up during the drain");
        let hosts = directory_as(client, THIRD, advertise(Hosting::Open)).await;
        assert_eq!(hosts, Ok(()));
        let arrived = pin!(<H::Binding as Binding>::Channels::recv(&mut third));
        let Either::Left((Some((received, _receipt)), _)) =
            select(arrived, pin!(binding.sleep(RESPONSE_TIMEOUT))).await
        else {
            unreachable!("the item never left for the next host");
        };
        let header = received.frame.header;
        assert_eq!(received.from, LEFT);
        assert_eq!(header.interface, Fingerprint::interface::<TickCounters>());
        assert!(matches!(header.kind, FrameKind::Call(_)), "{header:?}");
    }
}
