//! Saves that may land after the claim lapsed.

use core::pin::pin;
use core::time::Duration;

use futures_util::future::join;
use teatro::CallError;
use teatro::GrainId;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;

use crate::Activations;
use crate::Add;
use crate::CounterApi;
use crate::Erase;
use crate::FENCE_MARGIN;
use crate::HELD;
use crate::Hang;
use crate::Harness;
use crate::Kit;
use crate::LEFT;
use crate::Lapse;
use crate::Note;
use crate::Plod;
use crate::Poke;
use crate::QUIET;
use crate::RIGHT;
use crate::Role;
use crate::Stash;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::claims_as;
use crate::count;
use crate::directory;
use crate::drains_beside;
use crate::eventually;
use crate::fenced_config;
use crate::gated_cluster;
use crate::gated_cluster_with;
use crate::reply;
use crate::steered_cluster;
use crate::stored;

/// Key of a counter that a fence scenario activates on the fenced silo
/// next to the one it is about.
pub(crate) const NEAR: u32 = 902;

/// Wait until [`RIGHT`], fenced, let go of its counter `key`, which was
/// running no turn: by then the fence reached every activation of the
/// silo's counters.
pub(crate) async fn let_go<B: Binding>(binding: &B, left: &Client<Kit<B>>, key: u32) {
    let free = eventually(binding, || async move {
        matches!(claims_as(left, LEFT, key).await, Ok(Ok(())))
    })
    .await;
    assert!(free, "the fenced silo never let go of a counter");
}

/// A write turn that a fenced silo saves only after its claims lapsed, and
/// after another silo took the grain over and loaded it, is not answered as
/// if it counted: the activation that serves the grain from then on does
/// not know of it. What it did is stored all the same.
pub async fn write_turns_saved_after_the_claims_lapsed_get_no_reply<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut frames) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, (None, Some(hold)), None, None, None);
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        fenced_config(FENCE_MARGIN),
        Tuning::LOOSE,
        gates,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let other = 20;
    assert_eq!(count(left, other).await, Ok(0));
    assert_eq!(count(right, NEAR).await, Ok(0));
    assert_eq!(ask::<_, CounterApi, _>(right, QUIET, Add(4)).await, Ok(4));
    assert_eq!(
        ask::<_, CounterApi, _>(right, QUIET, Stash { n: 1 }).await,
        Ok(5)
    );
    let poking = right
        .request_local(&GrainId::<CounterApi>::new(QUIET), Poke { other })
        .await
        .ok();
    let sending = <H::Binding as Binding>::Channels::recv(&mut frames).await;
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    let fenced = eventually(&binding, || async move {
        ask::<_, CounterApi, _>(right, NEAR, Activations).await == Ok(2)
    })
    .await;
    assert!(
        fenced,
        "the silo whose lease lapsed never fenced its grains"
    );
    assert_eq!(count(left, QUIET).await, Ok(4));
    let _link_gone =
        sending.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    assert_eq!(reply(poking).await, Err(CallError::NoReply));
    assert_eq!(stored(left, QUIET).await, Some(5), "the turn was not saved");
    assert_eq!(count(left, QUIET).await, Ok(4));
    assert!(
        eventually(
            &binding,
            || async move { count(left, other).await == Ok(1) }
        )
        .await
    );
}

/// The counter a late save scenario reaches from the silo whose save is
/// late, so that its links hold the turn before it saves.
pub(crate) const ELSEWHERE: u32 = 20;

/// A turn of [`QUIET`] on [`RIGHT`] that is about to save, held by the frame
/// it sends, while the directory let the silo's claims lapse without the silo
/// ever hearing of it, as if its process had stalled: the two silos, the
/// reply the turn's caller awaits, and what lets the frame go.
pub(crate) type Stalled<B> = (
    Client<Kit<B>>,
    Client<Kit<B>>,
    Option<teatro_silo::Awaiting<Kit<B>, ()>>,
    Option<<<B as Binding>::Channels as Channels>::Sender<bool>>,
);

/// The turn of a [`Stalled`] silo saves one more than `stored`, over what the
/// store holds: `stored`, or nothing when that is zero.
pub(crate) async fn stalled_before_its_save<H: Harness>(
    binding: &H::Binding,
    stored: u32,
) -> Stalled<H::Binding> {
    let (hold, mut frames) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, (None, Some(hold)), None, None, None);
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        fenced_config(FENCE_MARGIN),
        Tuning::LOOSE,
        gates,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(binding, left).await;
    assert_eq!(count(left, ELSEWHERE).await, Ok(0));
    if stored > 0 {
        let added = ask::<_, CounterApi, _>(right, QUIET, Add(stored)).await;
        assert_eq!(added, Ok(stored));
    }
    assert_eq!(
        ask::<_, CounterApi, _>(right, QUIET, Stash { n: 1 }).await,
        Ok(stored + 1)
    );
    let poking = right
        .request_local(
            &GrainId::<CounterApi>::new(QUIET),
            Poke { other: ELSEWHERE },
        )
        .await
        .ok();
    let sending = <H::Binding as Binding>::Channels::recv(&mut frames).await;
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    (left.clone(), right.clone(), poking, sending)
}

/// A save that a silo which never learnt that its claims lapsed makes after
/// the grain's next activation saved is refused by the store: its caller
/// hears no success, and what the next activation saved stays.
pub async fn late_saves_after_the_next_activation_saved_are_refused<H: Harness>(
    binding: H::Binding,
) {
    let (ref left, _right, poking, sending) = stalled_before_its_save::<H>(&binding, 4).await;
    assert_eq!(ask::<_, CounterApi, _>(left, QUIET, Add(10)).await, Ok(14));
    let _link_gone =
        sending.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    assert_eq!(reply(poking).await, Err(CallError::NoReply));
    assert_eq!(stored(left, QUIET).await, Some(14));
    assert_eq!(count(left, QUIET).await, Ok(14));
}

/// A save that a silo which never learnt that its claims lapsed makes after
/// the grain's next activation loaded it, but before it saved, is taken, and
/// answered as done. The next activation reads what it loaded until its own
/// save conflicts, whose caller hears no success; the grain is loaded again,
/// with the late change.
pub async fn late_saves_before_the_next_activation_saves_are_kept<H: Harness>(binding: H::Binding) {
    let (ref left, _right, poking, sending) = stalled_before_its_save::<H>(&binding, 4).await;
    assert_eq!(count(left, QUIET).await, Ok(4));
    let _link_gone =
        sending.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    assert_eq!(reply(poking).await, Ok(()));
    assert_eq!(count(left, QUIET).await, Ok(4));
    assert_eq!(
        ask::<_, CounterApi, _>(left, QUIET, Add(10)).await,
        Err(CallError::NoReply)
    );
    assert_eq!(count(left, QUIET).await, Ok(5));
    assert_eq!(ask::<_, CounterApi, _>(left, QUIET, Add(10)).await, Ok(15));
    assert_eq!(stored(left, QUIET).await, Some(15));
}

/// A clear on an activation that found nothing stored is refused once such a
/// late save stored the grain: its caller hears no success. The grain is
/// loaded again with the late change, and a clear then deletes it.
pub async fn clears_after_a_late_first_save_are_refused<H: Harness>(binding: H::Binding) {
    let (ref left, _right, poking, sending) = stalled_before_its_save::<H>(&binding, 0).await;
    assert_eq!(count(left, QUIET).await, Ok(0));
    let _link_gone =
        sending.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    assert_eq!(reply(poking).await, Ok(()));
    assert_eq!(
        ask::<_, CounterApi, _>(left, QUIET, Erase).await,
        Err(CallError::NoReply)
    );
    assert_eq!(count(left, QUIET).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(left, QUIET, Erase).await, Ok(1));
    assert_eq!(stored(left, QUIET).await, None);
}

/// A write turn whose clear the store answers only after the silo's claims
/// lapsed gets no reply, as one whose save it answers then.
pub async fn write_turns_cleared_after_the_claims_lapsed_get_no_reply<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let (left, right) = (&Client::new(&left), &Client::new(&silo));
    advertised(&binding, left).await;
    assert_eq!(count(right, NEAR).await, Ok(0));
    let _let_through = <H::Binding as Binding>::Channels::try_send(&release, ());
    assert_eq!(ask::<_, CounterApi, _>(right, HELD, Add(1)).await, Ok(1));
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD)
    );
    let erasing = right
        .request_local(&GrainId::<CounterApi>::new(HELD), Erase)
        .await
        .ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the erasing turn never cleared"
    );
    running.fencer().fence();
    let_go(&binding, left, NEAR).await;
    drop(release);
    assert_eq!(reply(erasing).await, Err(CallError::NoReply));
    assert_eq!(stored(left, HELD).await, None);
}

/// How long before its claims lapse a fenced silo stops serving in the
/// scenarios that look at the time between: far longer than they take.
pub(crate) const WIDE_MARGIN: Duration = Duration::from_secs(20);

/// A write turn that ends after the fence's deadline, but before the silo's
/// claims lapse, is answered: no other silo loaded the grain yet.
pub async fn write_turns_saved_within_the_fence_margin_are_answered<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) =
        gated_cluster_with::<H>(binding.clone(), fenced_config(WIDE_MARGIN));
    let (left, right) = (&Client::new(&left), &Client::new(&silo));
    advertised(&binding, left).await;
    assert_eq!(count(right, NEAR).await, Ok(0));
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let plodding = right
        .request_local(&GrainId::<CounterApi>::new(HELD), plod)
        .await
        .ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the plodding turn never saved"
    );
    let ahead = Duration::from_millis(1);
    running.fencer().fence_within(WIDE_MARGIN + ahead);
    let_go(&binding, left, NEAR).await;
    binding.sleep(ahead).await;
    drop(release);
    assert_eq!(reply(plodding).await, Ok(()));
}

/// A turn that asks to be saved later is saved before its reply once its
/// silo is fenced: the save it would wait for might come only after the
/// silo's claims lapsed, when it may no longer count.
pub async fn fenced_activations_defer_no_more_turns<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), (mut entering, release)) =
        gated_cluster_with::<H>(binding.clone(), fenced_config(WIDE_MARGIN));
    let (left, right) = (&Client::new(&left), &Client::new(&silo));
    advertised(&binding, left).await;
    assert_eq!(count(right, NEAR).await, Ok(0));
    let held = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let plodding = right.request_local(&held, plod).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the plodding turn never saved"
    );
    let noted = right.request_local(&held, Note { n: 1 }).await.ok();
    running.fencer().fence_within(WIDE_MARGIN * 2);
    let_go(&binding, left, NEAR).await;
    let _let_through = <H::Binding as Binding>::Channels::try_send(&release, ());
    assert_eq!(reply(plodding).await, Ok(()));
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the deferring turn was never saved"
    );
    let mut noted = pin!(reply(noted));
    assert_eq!(
        futures_util::FutureExt::now_or_never(noted.as_mut()),
        None,
        "the turn was answered before its save"
    );
    drop(release);
    assert_eq!(noted.await, Ok(2));
}

/// Deferred turns that a fenced activation saves only after its silo's
/// claims lapsed count as lost, although the store took them: the grain's
/// next activation may have loaded it without them.
pub async fn drains_report_deferred_turns_saved_after_the_claims_lapsed<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let (left, right) = (&Client::new(&left), &Client::new(&silo));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Note { n: 1 }).await,
        Ok(1)
    );
    running.fencer().fence();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the fenced activation never saved its deferred turn"
    );
    let (drained, ()) = join(running.drain(DrainConfig::default()), async {
        drains_beside(&binding, left).await;
        drop(release);
    })
    .await;
    assert_eq!(
        drained,
        Drained {
            unsaved: 1,
            ..Drained::default()
        },
        "the turns saved too late went unreported"
    );
    assert_eq!(stored(left, HELD).await, Some(1));
}
