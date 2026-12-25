//! The end of a virtual activation: what it never ran is handed on or given
//! up, and the drains of its silo wait and hear of what was lost.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future;
use core::future::pending;
use core::hash::Hash;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::GrainInterface;

use crate::activator::ActivatorApi;
use crate::activator::Drain;
use crate::activator::Handing;
use crate::activator::Overdue;
use crate::activator::Parked;
use crate::activator::Retired;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::Loss;
use crate::delivery;
use crate::delivery::Delivery;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Reaches;
use crate::handle::SiloHandle;
use crate::host::Ask;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Drained;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Stop;
use crate::unrun::Unread;
use crate::unrun::Unrun;

/// The end of activations of `I` on silos `S`, whose futures stay on the
/// current thread when `F` is [`Local`](crate::flavor::Local), or may move
/// between threads when it is [`Shared`](crate::flavor::Shared).
pub(super) struct Ending<F, I, S>(PhantomData<(F, I, S)>);

impl<F, I, S> Ending<F, I, S>
where
    F: Reaches<I, S, Mail<I, S>> + Crosses<S> + Carries<Ask<S>, ChannelsOf<S>>,
    I: GrainInterface<Key: Hash>,
    S: Route<I>,
{
    /// Tell the activator of `I`, for the drains, of the `loss` of an
    /// activation, waiting for room for as long as the activator
    /// lives. It hears this during its own turns too. The caller
    /// still holds what the drains wait for, so that each asks what
    /// was lost only after this.
    async fn tell_loss(silo: &SiloHandle<S>, loss: Ask<S>) {
        if let Some(asker) = <S as Route<I>>::host(silo).asker().cloned() {
            let _activator_gone =
                Delivery::<F>::offer_for(silo, asker, None, loss, |loss| loss).await;
        }
    }

    /// Hand `msg` to the activator of `I`, waiting for room while
    /// its mailbox is full; `false` when it is gone.
    async fn tell<M>(silo: &SiloHandle<S>, msg: M) -> bool
    where
        M: teatro::Message,
        <ActivatorApi<I, S, Mail<I, S>> as GrainInterface>::Request: From<M>,
    {
        let Some(activator) = <S as Route<I>>::host(silo).activator().cloned() else {
            return false;
        };
        let mut msg = msg;
        loop {
            let until = delivery::until::<S>(silo, None);
            let offered = Delivery::<F>::offer(silo, activator.clone(), until, msg, |msg| {
                Envelope::internal((), msg.into())
            })
            .await;
            match offered {
                Ok(()) => return true,
                Err(_) if ChannelsOf::<S>::room(&activator).is_none() => return false,
                Err(refused) => msg = refused,
            }
        }
    }

    /// Drain the activator of `I` until `until`, when given, and tell
    /// whether that came first: see
    /// [`Running::drain`](crate::Running::drain). What was lost
    /// meanwhile, the activator [tells](Ask::Look) as the drain is
    /// about to return. After the `last` time, no outcome activates a grain any
    /// more.
    pub(super) async fn drain(
        silo: &SiloHandle<S>,
        until: Option<Duration>,
        last: bool,
    ) -> Drained {
        let (done, finished) = ChannelsOf::<S>::channel(Capacity::ONE);
        // The activator, which looks later, waits for nothing once this is
        // late.
        let late = last && until.is_some_and(|until| until <= silo.binding().now());
        if !Self::tell(silo, Drain::<S> { done, until, last }).await {
            return Drained::default();
        }
        let finished = crate::host::finished::<S>(finished);
        let Some(until) = until.filter(|_| !late) else {
            finished.await;
            return Drained::default();
        };
        let ended = {
            let lapse = pin!(silo.binding().sleep_until(until));
            matches!(select(pin!(finished), lapse).await, Either::Left(_))
        };
        if ended {
            return Drained::default();
        }
        let (done, overdue) = ChannelsOf::<S>::channel(Capacity::ONE);
        if Self::tell(silo, Overdue::<S> { done, until }).await {
            crate::host::finished::<S>(overdue).await;
        }
        Drained::cut(true)
    }

    /// Hand the messages `unread` for the grain `key`,
    /// while its activation retired from a draining silo, on to the
    /// grain's next activation, one after the other, so that they
    /// reach it in the order they were sent, though one sent once
    /// the activation ended may overtake them. Among them are
    /// those of the grain's own last turns to itself. Asking where
    /// the grain lives claims nothing. Each may wait for a
    /// host until `window`, the end of the drains' windows, or the
    /// response timeout after the one before it left, whichever
    /// comes first; once one waited that long, the others are given
    /// up with it rather than each waiting in turn. The activator
    /// hears of those given up before this ends, but for the
    /// [expendable](crate::host::Sink::expendable) ones.
    async fn hand_parked(
        silo: &SiloHandle<S>,
        key: I::Key,
        unread: Unread<I, S, Mail<I, S>>,
        window: Option<Duration>,
    ) {
        let next = || {
            let timeout = delivery::until::<S>(silo, None);
            window.map_or(timeout, |window| window.min(timeout))
        };
        let mut cutoff = next();
        let mut gave_up = None;
        for unrun in leftovers::<I, S>(silo, unread, None).await {
            if silo.binding().now() >= cutoff {
                let expendable = unrun.expendable();
                delivery::give_up::<I, S>(silo, unrun.take(), None, Loss::Refused);
                if !expendable {
                    gave_up = Some(silo.binding().now());
                }
                continue;
            }
            let parked = alloc::vec![unrun];
            let until = Some(cutoff);
            let lost = Delivery::<F>::hand_back::<I, S>(silo, key.clone(), parked, until).await;
            gave_up = gave_up.max(lost);
            if silo.binding().now() < cutoff {
                cutoff = next();
            }
        }
        if let Some(at) = gave_up {
            Self::tell_loss(silo, Ask::GaveUp(at)).await;
        }
    }

    /// End an activation whose mailbox was closed and emptied: tell its
    /// activator, for the drains, whether it lost the turns it
    /// deferred, `unsaved`, then let the activation following it
    /// start, and tell the activator that this one ended. Hand the
    /// `leftovers` it never ran back to the silo's delivery path, and
    /// beside them what the activator kept for the grain as the silo
    /// drained. Drains wait until each was handed on or given up, and
    /// the activator heard of the latter, those that begin meanwhile
    /// too. The `leftovers` are handed on whatever the windows of the
    /// drains.
    pub(super) async fn end(
        silo: &SiloHandle<S>,
        key: I::Key,
        done: Done<S>,
        generation: u64,
        leftovers: Leftovers<'_, I, S>,
        unsaved: bool,
    ) {
        if unsaved {
            let lost_by = silo.binding().now();
            Self::tell_loss(silo, Ask::Unsaved(lost_by)).await;
        }
        let (offer, mut offered) = ChannelsOf::<S>::channel(Capacity::ONE);
        let mut parked = pin!(async move {
            let Some(parked) = ChannelsOf::<S>::recv(&mut offered).await else {
                return;
            };
            let Parked {
                key,
                inbox,
                stop,
                until,
            } = parked;
            let unread = Unread::new(silo, inbox);
            let handing = Box::pin(Self::hand_parked(silo, key, unread, until));
            holding::<S>(stop, handing).await;
        });
        if leftovers.is_empty() {
            drop(done);
            let retired = Retired::<I, S, Mail<I, S>> {
                key,
                generation,
                offer,
            };
            let _activator_gone = Self::tell(silo, retired).await;
            return parked.await;
        }
        let (stopper, stop) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let _activator_gone = Self::tell(silo, Handing::<S> { stopper }).await;
        let handing = Box::pin(async move {
            drop(done);
            let retired = Retired::<I, S, Mail<I, S>> {
                key: key.clone(),
                generation,
                offer,
            };
            let _activator_gone = Self::tell(silo, retired).await;
            if let Some(at) = Delivery::<F>::hand_back::<I, S>(silo, key, leftovers, None).await {
                Self::tell_loss(silo, Ask::GaveUp(at)).await;
            }
        });
        join(holding::<S>(stop, handing), parked.as_mut()).await;
    }

    /// The [`leftovers`] of an activation of the grain `key` to hand
    /// on. There are none when it `served` no
    /// request, unless it was `fenced`: the next activation would
    /// most likely fail to start the same way, and handing them on
    /// could go on for ever, so they are given up here, which the
    /// activator hears before this ends.
    pub(super) async fn unserved<'s>(
        silo: &'s SiloHandle<S>,
        key: &I::Key,
        unread: Unread<I, S, Mail<I, S>>,
        held: Option<Unrun<'s, I, S, Mail<I, S>>>,
        served: bool,
        fenced: bool,
    ) -> Leftovers<'s, I, S> {
        let leftovers = leftovers::<I, S>(silo, unread, held).await;
        if fenced || served || leftovers.is_empty() {
            return leftovers;
        }
        let lost = leftovers.iter().any(|unrun| !unrun.expendable());
        for unrun in leftovers {
            delivery::give_up_queued::<I, S>(silo, key, unrun.take(), Loss::Refused);
        }
        if lost {
            Self::tell_loss(silo, Ask::GaveUp(silo.binding().now())).await;
        }
        Vec::new()
    }

    /// [`end`](Self::end) an activation that was loaded, and trace it.
    pub(super) fn retire(
        silo: &SiloHandle<S>,
        key: I::Key,
        done: Done<S>,
        generation: u64,
        leftovers: Leftovers<'_, I, S>,
        unsaved: bool,
    ) -> impl Future<Output = ()> {
        #[cfg(feature = "tracing")]
        tracing::debug!(
            target: crate::trace::GRAIN,
            grain = I::NAME,
            ?key,
            handed_back = leftovers.len(),
            "grain retired"
        );
        Self::end(silo, key, done, generation, leftovers, unsaved)
    }
}

/// Run `work`, and have every drain that asks on `stop` wait
/// until it is over.
async fn holding<S: Silo>(stop: Stop<S>, work: impl Future<Output = ()> + Unpin) {
    select(work, pin!(hold_drains::<S>(stop))).await;
}

/// Hold every drain that asks on `stop` until dropped. It keeps
/// reading, as a binding may bound unbounded channels too.
async fn hold_drains<S: Silo>(mut stop: Stop<S>) {
    let mut held: Vec<Done<S>> = Vec::new();
    while let Some(done) = ChannelsOf::<S>::recv(&mut stop).await {
        held.retain(|done| ChannelsOf::<S>::room(done).is_some());
        held.push(done);
    }
    pending::<()>().await;
}

/// What an activation that ends never ran.
type Leftovers<'a, I, S> = Vec<Unrun<'a, I, S, Mail<I, S>>>;

/// What an activation that ends never ran: `held`, then every
/// request `unread` in its inbox, which takes no more, including
/// those a sender had room reserved for. An attempt among them
/// goes unanswered, as whoever keeps its messages tries again: it
/// is neither handed on, which could run it twice, nor lost.
async fn leftovers<'s, I, S>(
    silo: &'s SiloHandle<S>,
    mut unread: Unread<I, S, Mail<I, S>>,
    held: Option<Unrun<'s, I, S, Mail<I, S>>>,
) -> Leftovers<'s, I, S>
where
    I: GrainInterface,
    S: Route<I>,
{
    ChannelsOf::<S>::close(&mut unread.inbox);
    let mut leftovers: Vec<_> = held.into_iter().collect();
    while let Some(envelope) = ChannelsOf::<S>::recv(&mut unread.inbox).await {
        leftovers.push(Unrun::new(silo, envelope));
    }
    leftovers.retain(|unrun| !unrun.is_attempt());
    leftovers
}
