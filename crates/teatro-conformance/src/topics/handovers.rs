//! Items handed to subscribers on other silos.

use alloc::vec::Vec;
use core::future::ready;
use core::time::Duration;

use teatro::GrainInterface as _;
use teatro::runtime::Fingerprint;
use teatro::system::Kind;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::StreamApi;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;

use crate::CounterApi;
use crate::Harness;
use crate::Kit;
use crate::LEFT;
use crate::Listen;
use crate::Mishap;
#[cfg(doc)]
use crate::RIGHT;
use crate::Role;
use crate::Steer;
use crate::TickCounters;
use crate::TickLayout;
use crate::Ticks;
use crate::Tuning;
use crate::Unlisten;
use crate::advertised;
use crate::ask;
use crate::cluster;
use crate::count;
use crate::counter_key;
use crate::directory;
use crate::eventually;
use crate::steered_cluster;
use crate::tick;

/// Grains subscribed to a stream on either silo hear what either silo
/// publishes on it, and nothing once they unsubscribe.
pub async fn subscribers_hear_items_from_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(left, 47, Listen { stream: 11 }).await,
        Ok(true)
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, 48, Listen { stream: 11 }).await,
        Ok(true)
    );
    tick(right, 11, 4).await;
    tick(left, 11, 1).await;
    let counts = || async { (count(left, 47).await, count(right, 48).await) };
    assert!(
        eventually(&binding, || async { counts().await == (Ok(5), Ok(5)) }).await,
        "{:?}",
        counts().await
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, 48, Unlisten { stream: 11 }).await,
        Ok(true)
    );
    tick(right, 11, 2).await;
    assert!(eventually(&binding, || async { count(left, 47).await == Ok(7) }).await);
    assert_eq!(count(right, 48).await, Ok(5));
}

/// The suite's two silos, [`LEFT`] reaching counters and [`RIGHT`] hosting
/// them, with the grains of [`Ticks`] laid out as `ticks` says and items
/// offered at most `attempts` times; and where the test plans mishaps for
/// the requests to [`TickCounters`] that [`RIGHT`] reads, and hears of each
/// such request. Counter 61 on [`RIGHT`] listens to stream 21, whose grain
/// lives on [`LEFT`].
pub(crate) async fn handing_over<H: Harness>(
    binding: H::Binding,
    ticks: TickLayout,
    attempts: usize,
) -> (
    Client<Kit<H::Binding>>,
    Client<Kit<H::Binding>>,
    <<H::Binding as Binding>::Channels as Channels>::Sender<Mishap>,
    <<H::Binding as Binding>::Channels as Channels>::Receiver<Kind>,
) {
    let (plan, plans) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (seen, crossed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let steer = Steer {
        unfollowed: false,
        interface: Fingerprint::interface::<TickCounters>(),
        plans,
        seen,
    };
    let tuning = Tuning {
        ticks,
        delivery_attempts: Capacity::from_const(attempts),
        ..Tuning::LOOSE
    };
    let roles = (Role::Remote, Role::Host);
    let config = ClusterConfig::default();
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        roles,
        None,
        config,
        tuning,
        (None, (None, None), Some(steer), None, None),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, 61, Listen { stream: 21 }).await,
        Ok(true)
    );
    let stream = Locate::new(
        Fingerprint::interface::<StreamApi<Ticks>>(),
        StreamApi::<Ticks>::VERSION,
        counter_key(21),
    );
    assert_eq!(directory(left, stream).await, Ok(Located::At(LEFT)));
    (left.clone(), right.clone(), plan, crossed)
}

/// Take every kind of request that crossed so far from `crossed` into
/// `kinds`.
pub(crate) fn crossed<B: Binding>(
    crossed: &mut <B::Channels as Channels>::Receiver<Kind>,
    kinds: &mut Vec<Kind>,
) -> usize {
    while let Some(kind) = B::Channels::try_recv(crossed) {
        kinds.push(kind);
    }
    kinds.len()
}

/// An item published on [`LEFT`] for subscribers that only [`RIGHT`] hosts,
/// laid out as `ticks` says, reaches them although the first attempt to
/// hand it to [`RIGHT`] meets `mishap`.
pub(crate) async fn handed_over_after<H: Harness>(
    binding: H::Binding,
    ticks: TickLayout,
    mishap: Mishap,
) {
    let (ref left, ref right, plan, mut seen) = handing_over::<H>(binding.clone(), ticks, 10).await;
    assert!(
        <H::Binding as Binding>::Channels::try_send(&plan, mishap).is_ok(),
        "the reader stopped"
    );
    tick(left, 21, 3).await;
    let mut kinds = Vec::new();
    let heard = eventually(&binding, || async { count(right, 61).await == Ok(3) }).await;
    let attempts = crossed::<H::Binding>(&mut seen, &mut kinds);
    assert!(heard, "{:?} after {kinds:?}", count(right, 61).await);
    assert!(attempts >= 2, "{kinds:?}");
}

/// An item for subscribers of a type that the publishing silo does not
/// know reaches them on the silo hosting them although the first attempt
/// to hand it over is lost on the way.
pub async fn items_for_unknown_subscribers_are_handed_over_again_when_lost<H: Harness>(
    binding: H::Binding,
) {
    handed_over_after::<H>(binding, TickLayout::SubscribersUnknownLeft, Mishap::Lose).await;
}

/// An item for subscribers of a type that the publishing silo does not
/// know reaches them on the silo hosting them although that silo declines
/// the first attempt to hand it over.
pub async fn items_for_unknown_subscribers_are_handed_over_again_when_refused<H: Harness>(
    binding: H::Binding,
) {
    handed_over_after::<H>(binding, TickLayout::SubscribersUnknownLeft, Mishap::Refuse).await;
}

/// An item for subscribers of a type that the publishing silo knows but
/// does not host reaches them on the silo hosting them although the first
/// attempt to hand it over is lost on the way.
pub async fn items_for_remote_subscribers_are_handed_over_again_when_lost<H: Harness>(
    binding: H::Binding,
) {
    handed_over_after::<H>(binding, TickLayout::SubscribersRight, Mishap::Lose).await;
}

/// An item for subscribers of a type that the publishing silo does not
/// know is handed over as many times as the silo's delivery attempts allow,
/// and no more, when every attempt is lost.
pub async fn items_for_unknown_subscribers_are_given_up_after_every_attempt<H: Harness>(
    binding: H::Binding,
) {
    const ATTEMPTS: usize = 3;
    let ticks = TickLayout::SubscribersUnknownLeft;
    let (ref left, ref right, plan, mut seen) =
        handing_over::<H>(binding.clone(), ticks, ATTEMPTS).await;
    for _attempt in 0..=ATTEMPTS {
        assert!(
            <H::Binding as Binding>::Channels::try_send(&plan, Mishap::Lose).is_ok(),
            "the reader stopped"
        );
    }
    tick(left, 21, 3).await;
    let mut kinds = Vec::new();
    let tried = eventually(&binding, || {
        ready(crossed::<H::Binding>(&mut seen, &mut kinds) >= ATTEMPTS)
    })
    .await;
    assert!(tried, "{kinds:?}");
    binding.sleep(Duration::from_millis(200)).await;
    assert_eq!(
        crossed::<H::Binding>(&mut seen, &mut kinds),
        ATTEMPTS,
        "{kinds:?}"
    );
    assert_eq!(count(right, 61).await, Ok(0));
}
