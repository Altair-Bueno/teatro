//! A scenario for a silo that claims a grain while another still holds it, and
//! hears so only after that one drained and sent a message for the grain on.

use alloc::vec::Vec;

use futures_util::future::join;
use teatro::runtime::Fingerprint;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;

use crate::ANSWERED_LATE;
use crate::Add;
use crate::CounterApi;
use crate::Ear;
use crate::Harness;
use crate::Kind;
use crate::KitInbox;
use crate::RESPONSE_TIMEOUT;
use crate::SETTLE;
use crate::SaveGate;
use crate::Steer;
use crate::THIRD;
use crate::Tuning;
use crate::add_one;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::fences::activations::FENCE_MARGIN;
use crate::fences::activations::fenced_config;
use crate::refusals::in_time;
use crate::wired_lone_silo;

/// What the silo that claims the grain adds to it itself.
const OWN: u32 = 10;

/// What [`THIRD`] hears of its call.
async fn answered<B: Binding>(wire: &mut KitInbox<B>) -> Option<Kind> {
    while let Some((received, receipt)) = B::Channels::recv(wire).await {
        let _sender_gone = B::Channels::try_send(&receipt, Ok(None));
        let kind = received.frame.header.kind;
        if matches!(kind, Kind::Reply(_) | Kind::NoReply(..)) {
            return Some(kind);
        }
    }
    None
}

/// Have a silo that drained send a message of `kind` from [`THIRD`] on to one
/// that claimed its grain before the drain, and hears only afterwards that the
/// first one held it.
async fn overtakes<H: Harness>(binding: H::Binding, kind: Kind) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let claims = SaveGate {
        entered,
        release: released,
    };
    let (report, mut reports) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (seen, mut arriving) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (_unplanned, plans) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let steer = Steer {
        interface: Fingerprint::interface::<CounterApi>(),
        unfollowed: true,
        plans,
        seen,
    };
    let (to_third, mut third) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    // A call declined for a drain is sent again after this long: too late here.
    let config = ClusterConfig {
        fenced_retry: RESPONSE_TIMEOUT * 2,
        ..fenced_config(FENCE_MARGIN)
    };
    let (claiming, _running, holding) = wired_lone_silo::<H>(
        binding.clone(),
        Tuning::LOOSE,
        config,
        (None, Some(claims), None, Some(Ear::Told(report)), None),
        Some(steer),
        Some(to_third),
    );
    advertised(&binding, claiming).await;
    let (holding, running) = holding.join_draining();
    let held = ask::<_, CounterApi, _>(holding, ANSWERED_LATE, Add(1)).await;
    assert_eq!(held, Ok(1));

    let overtaking = async {
        let claimed = <H::Binding as Binding>::Channels::recv(&mut entering).await;
        assert_eq!(claimed, Some(ANSWERED_LATE), "the grain was never claimed");
        let drained = running.drain(DrainConfig::default()).await;
        assert_eq!(drained, Drained::default());
        let mut frame = add_one(ANSWERED_LATE, kind);
        if matches!(kind, Kind::Call(_)) {
            frame.header.waits = Some(RESPONSE_TIMEOUT);
        }
        assert_eq!(holding.receive_local(THIRD, frame).await, Ok(()));
        let arrived = <H::Binding as Binding>::Channels::recv(&mut arriving).await;
        assert_eq!(arrived, Some(kind), "it was never sent on");
        // Nothing tells once it waits for the claim, but by now it does.
        binding.sleep(SETTLE).await;
        drop(release);
    };
    let own = ask::<_, CounterApi, _>(claiming, ANSWERED_LATE, Add(OWN));
    let (own, ()) = in_time(&binding, "overtaking the answer", join(own, overtaking)).await;
    assert!(own.is_ok(), "{kind:?}: {own:?}");
    if let Kind::Call(id) = kind {
        let answered = in_time(&binding, "the answer", answered::<H::Binding>(&mut third)).await;
        assert_eq!(answered, Some(Kind::Reply(id)));
    }
    binding.sleep(SETTLE).await;
    let lost: Vec<_> =
        core::iter::from_fn(|| <H::Binding as Binding>::Channels::try_recv(&mut reports))
            .map(|undeliverable| undeliverable.loss)
            .collect();
    let total = count(claiming, ANSWERED_LATE).await;
    assert_eq!((total, lost), (Ok(1 + OWN + 1), Vec::new()), "{kind:?}");
}

/// A message that a draining silo sends on, once it gave the grain back, runs
/// once on the silo it reaches, although that one claimed the grain earlier and
/// the answer, which comes after the message, still names the draining silo.
///
/// Fails when the message goes by that answer, and so back where it came from,
/// instead of having the directory asked once more.
pub async fn messages_sent_on_overtake_the_answer_to_an_older_claim<H: Harness>(
    binding: H::Binding,
) {
    for kind in [Kind::Call(7), Kind::Send] {
        overtakes::<H>(binding.clone(), kind).await;
    }
}
