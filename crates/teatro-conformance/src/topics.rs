//! Scenarios for the types of subscriber a stream keeps.

use futures_util::FutureExt as _;
use teatro::CallError;
use teatro::GrainId;
use teatro::runtime::Fingerprint;
use teatro::system::Delist;
use teatro::system::Enlist;
use teatro::system::Publish;
use teatro::system::StreamApi;
use teatro::system::SubscriberType;
use teatro::system::Undeliverable;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;

use super::Bump;
use super::CounterApi;
use super::Ear;
use super::Harness;
use super::Heard;
use super::Kit;
use super::KitPeer;
use super::Listen;
use super::Role;
use super::Tallied;
use super::TallyApi;
use super::TickLayout;
use super::Ticks;
use super::Tuning;
use super::UNWRITABLE;
use super::advertised;
use super::ask;
use super::count;
use super::eventually;
use super::wired_cluster;

mod drains;
pub(crate) mod handovers;
pub(crate) mod one_silo;
pub(crate) mod sourced;

pub use drains::clean_drains_leave_no_item_waiting_for_its_next_offer;
pub use drains::clean_drains_wait_for_offers_started_after_they_counted;
pub use drains::drains_end_despite_a_subscriber_that_never_takes_its_item;
pub use drains::drains_of_the_last_silo_tell_of_an_item_under_way;
pub use drains::drains_tell_of_an_item_given_up_while_they_wait;
pub use drains::items_a_window_cut_off_are_heard_before_the_next_clean_drain;
pub use sourced::sourced_items_a_fence_refuses_are_reported;
pub use sourced::sourced_items_a_fenced_silo_hands_out_wait_for_another;
pub use sourced::sourced_items_are_done_despite_a_mute_subscriber;
pub use sourced::sourced_items_are_done_once_every_subscriber_answered;
pub use sourced::sourced_items_are_done_while_a_subscribers_silo_drains;
pub use sourced::sourced_items_of_a_silo_that_crashes_reach_every_subscriber;
pub use sourced::sourced_items_survive_a_clean_stop_once;
pub use sourced::sourced_items_wait_for_a_subscriber_whose_silo_crashes;
pub use sourced::sourced_items_wait_for_the_silo_keeping_their_subscribers;
pub use sourced::sourced_items_wait_out_a_fence_on_their_subscribers_silo;
pub use sourced::sourced_items_without_subscribers_are_done;
pub use sourced::sourced_subscribers_may_use_the_topic_as_they_hear;
pub use sourced::sourced_topics_need_a_store_that_outlives_the_silo;

/// The streams of [`Ticks`]. One asked to publish replies once its fanout
/// handed the item out.
type Streams = StreamApi<Ticks>;

/// The stream of the scenarios.
const STREAM: u32 = 21;

/// The tally of items the counters missed.
const COUNTERS: u32 = 1;

/// The tally of items the subscribers of [`strangers`] missed.
const STRANGERS: u32 = 2;

/// The type of the counters listening to [`Ticks`].
const fn counters() -> SubscriberType {
    SubscriberType::of::<Ticks, CounterApi, Heard>()
}

/// A type of subscriber no silo knows.
fn strangers() -> SubscriberType {
    SubscriberType {
        interface: Fingerprint::from(1),
        version: 1,
    }
}

/// Tally an item given up on for its type of subscriber, in the order the
/// silo gives items up.
fn missed<B: Binding + SpawnLocal>(silo: &SiloHandle<Kit<B>>, missed: &Undeliverable<KitPeer>) {
    let tally = if missed.header.interface == counters().interface {
        COUNTERS
    } else if missed.header.interface == strangers().interface {
        STRANGERS
    } else {
        return;
    };
    let tallied = Client::new(silo)
        .post_local(&GrainId::<TallyApi>::new(tally), Bump)
        .now_or_never();
    assert!(
        matches!(tallied, Some(Ok(()))),
        "the tallies' unbounded mailbox took no message at once"
    );
}

/// Once its type is delisted, an item is not given up on for it, while the
/// other types of the stream are still offered every item. A type enlisted
/// again is offered items again.
///
/// Each item cannot be encoded, so the fanout gives it up at once for every
/// type of the stream, in the order they were enlisted: what the counters
/// missed is tallied before what the strangers did.
pub async fn delisted_types_cost_items_nothing<H: Harness>(binding: H::Binding) {
    let tuning = Tuning {
        ticks: TickLayout::SubscribersUnknown,
        delivery_attempts: Capacity::ONE,
        ..Tuning::LOOSE
    };
    let ((_left, right, _running), _wires) = wired_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        (None, (None, None), None, None, None),
        (None, Some(Ear::Hook(missed::<H::Binding>)), |_| {}),
    );
    let right = &Client::new(&right);
    advertised(&binding, right).await;
    let tallied = |tally| ask::<_, TallyApi, _>(right, tally, Tallied);
    let given_up = async |strangers: u32| {
        assert_eq!(
            ask::<_, Streams, _>(right, STREAM, Publish(UNWRITABLE)).await,
            Ok(())
        );
        assert!(
            eventually(&binding, || async {
                tallied(STRANGERS).await == Ok(strangers)
            })
            .await,
            "the strangers missed {:?} items",
            tallied(STRANGERS).await
        );
        tallied(COUNTERS).await
    };

    assert_eq!(
        ask::<_, Streams, _>(right, STREAM, Enlist(counters())).await,
        Ok(())
    );
    assert_eq!(
        ask::<_, Streams, _>(right, STREAM, Enlist(strangers())).await,
        Ok(())
    );
    assert_eq!(given_up(1).await, Ok(1));

    let another_version = SubscriberType {
        version: counters().version + 1,
        ..counters()
    };
    assert_eq!(
        ask::<_, Streams, _>(right, STREAM, Delist(another_version)).await,
        Ok(())
    );
    assert_eq!(given_up(2).await, Ok(1), "a delisted type was offered it");

    // Not a type of the stream any more.
    assert_eq!(
        ask::<_, Streams, _>(right, STREAM, Delist(counters())).await,
        Ok(())
    );
    assert_eq!(given_up(3).await, Ok(1));

    // The strangers go last again.
    assert_eq!(
        ask::<_, Streams, _>(right, STREAM, Delist(strangers())).await,
        Ok(())
    );
    assert_eq!(
        ask::<_, Streams, _>(right, STREAM, Enlist(counters())).await,
        Ok(())
    );
    assert_eq!(
        ask::<_, Streams, _>(right, STREAM, Enlist(strangers())).await,
        Ok(())
    );
    assert_eq!(given_up(4).await, Ok(2));
}

/// The subscribers of a delisted type miss what is published until one of
/// them subscribes again, and then all hear every item.
pub async fn delisted_types_are_heard_again_once_one_subscribes<H: Harness>(binding: H::Binding) {
    let client = &Client::new(&Kit::start(binding.clone(), None));
    let listen = async |key| {
        assert_eq!(
            ask::<_, CounterApi, _>(client, key, Listen { stream: STREAM }).await,
            Ok(true)
        );
    };
    let heard = async |item, total| {
        assert_eq!(
            ask::<_, Streams, _>(client, STREAM, Publish(item)).await,
            Ok(())
        );
        let counts = || async { (count(client, 61).await, count(client, 62).await) };
        assert!(
            eventually(&binding, || async {
                counts().await == (Ok(total), Ok(total))
            })
            .await,
            "{:?} heard instead of {total}",
            counts().await
        );
    };
    listen(61).await;
    listen(62).await;
    heard(3, 3).await;
    assert_eq!(
        ask::<_, Streams, _>(client, STREAM, Delist(counters())).await,
        Ok(())
    );
    assert_eq!(
        ask::<_, Streams, _>(client, STREAM, Publish(100)).await,
        Ok(())
    );
    listen(61).await;
    heard(1, 4).await;
}

/// A silo without a network delists a type its fanout does not know, which
/// it refuses to enlist.
pub async fn silos_delist_types_they_do_not_reach<H: Harness>(binding: H::Binding) {
    let client = &Client::new(&Kit::start(binding, None));
    assert_eq!(
        ask::<_, Streams, _>(client, STREAM, Enlist(strangers())).await,
        Err(CallError::NoReply)
    );
    assert_eq!(
        ask::<_, Streams, _>(client, STREAM, Delist(strangers())).await,
        Ok(())
    );
}
