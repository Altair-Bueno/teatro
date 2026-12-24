//! The end of a virtual activation: what it never ran is handed on or given
//! up, and the drains of its silo wait and hear of what was lost.

macro_rules! ending {
    (
        $doc:literal,
        $flavor:ident,
        $dispatch:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        $kind:ty,
        [$($extra:tt)*],
        [$($activated:tt)*],
        [$($spawner:tt)*],
        [$($reach:tt)*],
        [$($stored:tt)*],
        [$($interface:tt)*],
        [$($pool:tt)*],
        [$($handback:tt)*]
    ) => {
        pub(in crate::activation) mod $flavor {
            use alloc::boxed::Box;
            use alloc::vec::Vec;
            use core::future::pending;
            use core::hash::Hash;
            use core::pin::pin;
            use core::time::Duration;

            use futures_util::future::{Either, join, select};

            use crate::activation::prelude::*;
            use crate::activator::{Drain, Handing, Overdue, Retired};
            use crate::binding::{Capacity, Route, Silo};
            use crate::cluster::Loss;
            use crate::delivery;
            use crate::delivery::Delivery;
            use crate::host::Drained;

            /// Tell the activator of `I`, for the drains, of the `loss` of an
            /// activation, waiting for room for as long as the activator
            /// lives. It hears this during its own turns too. The caller
            /// still holds what the drains wait for, so that each asks what
            /// was lost only after this.
            async fn tell_loss<I, S>(silo: &'static S, loss: Ask<S>)
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($reach)*
            {
                if let Some(asker) = Route::<I>::host(silo).asker().cloned() {
                    let _activator_gone =
                        Delivery::<$kind>::offer_for(silo, asker, None, loss, |loss| loss).await;
                }
            }

            /// Hand `msg` to the activator of `I`, waiting for room while
            /// its mailbox is full; `false` when it is gone.
            async fn tell<I, S, M>(silo: &'static S, msg: M) -> bool
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                M: teatro::Message,
                <crate::ActivatorApi<I, S, Mail<I, S>> as GrainInterface>::Request: From<M>,
                $($reach)*
            {
                let Some(activator) = Route::<I>::host(silo).activator().cloned() else {
                    return false;
                };
                let mut msg = msg;
                loop {
                    let until = delivery::until(silo, None);
                    let offered =
                        Delivery::<$kind>::offer(silo, activator.clone(), until, msg, |msg| {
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
            /// about to return.
            pub(in crate::activation) async fn drain<I, S>(silo: &'static S, until: Option<Duration>) -> Drained
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($reach)*
                $($handback)*
            {
                let (done, finished) = ChannelsOf::<S>::channel(Capacity::ONE);
                if !tell::<I, S, _>(silo, Drain::<S> { done, until }).await {
                    return Drained::default();
                }
                let finished = crate::host::finished::<S>(finished);
                let Some(until) = until else {
                    finished.await;
                    return Drained::default();
                };
                let ended = {
                    let left = until.saturating_sub(silo.binding().now());
                    let lapse = pin!(silo.binding().sleep(left));
                    matches!(select(pin!(finished), lapse).await, Either::Left(_))
                };
                if ended {
                    return Drained::default();
                }
                let (done, overdue) = ChannelsOf::<S>::channel(Capacity::ONE);
                if tell::<I, S, _>(silo, Overdue::<S> { done, until }).await {
                    crate::host::finished::<S>(overdue).await;
                }
                Drained { cut_short: true, ..Drained::default() }
            }

            /// Hand the messages queued in `inbox` for the grain `key`,
            /// while its activation retired from a draining silo, on to the
            /// grain's next activation, one after the other, so that they
            /// reach it in the order they were sent. Each may wait for a
            /// host until `window`, the end of the drains' windows, or the
            /// response timeout after the one before it left, whichever
            /// comes first; once one waited that long, the others are given
            /// up with it rather than each waiting in turn. The activator
            /// hears of those given up before this ends, but for the
            /// [expendable](crate::host::Sink::expendable) ones.
            async fn hand_parked<I, S>(
                silo: &'static S,
                key: I::Key,
                mut inbox: Inbox<I, S, Mail<I, S>>,
                window: Option<Duration>,
            )
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($reach)*
                $($handback)*
            {
                let next = || {
                    let timeout = delivery::until(silo, None);
                    window.map_or(timeout, |window| window.min(timeout))
                };
                let mut cutoff = next();
                let mut gave_up = None;
                for envelope in leftovers::<I, S>(&mut inbox, None).await {
                    if silo.binding().now() >= cutoff {
                        let expendable = envelope.sink.expendable();
                        delivery::give_up::<I, S>(silo, envelope, None, Loss::Refused);
                        if !expendable {
                            gave_up = Some(silo.binding().now());
                        }
                        continue;
                    }
                    let parked = alloc::vec![envelope];
                    let until = Some(cutoff);
                    let lost = Delivery::<$kind>::hand_back::<I, S>(silo, key.clone(), parked, until).await;
                    gave_up = gave_up.max(lost);
                    if silo.binding().now() < cutoff {
                        cutoff = next();
                    }
                }
                if let Some(at) = gave_up {
                    tell_loss::<I, S>(silo, Ask::GaveUp(at)).await;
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
            /// too.
            pub(in crate::activation) async fn end<I, S>(
                silo: &'static S,
                key: I::Key,
                done: Done<S>,
                generation: u64,
                leftovers: Vec<Envelope<I, S, Mail<I, S>>>,
                unsaved: bool,
            )
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($reach)*
                $($handback)*
            {
                if unsaved {
                    let lost_by = silo.binding().now();
                    tell_loss::<I, S>(silo, Ask::Unsaved(lost_by)).await;
                }
                let (offer, mut offered) = ChannelsOf::<S>::channel(Capacity::ONE);
                let mut parked = pin!(async move {
                    let Some(parked) = ChannelsOf::<S>::recv(&mut offered).await else {
                        return;
                    };
                    let Parked { key, inbox, stop, until } = parked;
                    let handing = Box::pin(hand_parked::<I, S>(silo, key, inbox, until));
                    holding::<S>(stop, handing).await;
                });
                if leftovers.is_empty() {
                    drop(done);
                    let retired = Retired::<I, S, Mail<I, S>> { key, generation, offer };
                    let _activator_gone = tell::<I, S, _>(silo, retired).await;
                    return parked.await;
                }
                let (stopper, stop) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let _activator_gone = tell::<I, S, _>(silo, Handing::<S> { stopper }).await;
                let handing = Box::pin(async move {
                    drop(done);
                    let retired =
                        Retired::<I, S, Mail<I, S>> { key: key.clone(), generation, offer };
                    let _activator_gone = tell::<I, S, _>(silo, retired).await;
                    if let Some(at) = Delivery::<$kind>::hand_back::<I, S>(silo, key, leftovers, None).await {
                        tell_loss::<I, S>(silo, Ask::GaveUp(at)).await;
                    }
                });
                join(holding::<S>(stop, handing), parked.as_mut()).await;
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

            /// What an activation that ends never ran: `held`, then every
            /// request queued in `inbox`, which takes no more, including
            /// those a sender had room reserved for. An attempt among them
            /// goes unanswered, as whoever keeps its messages tries again: it
            /// is neither handed on, which could run it twice, nor lost.
            async fn leftovers<I, S>(
                inbox: &mut Inbox<I, S, Mail<I, S>>,
                held: Option<Envelope<I, S, Mail<I, S>>>,
            ) -> Vec<Envelope<I, S, Mail<I, S>>>
            where
                I: GrainInterface,
                S: Route<I>,
            {
                ChannelsOf::<S>::close(inbox);
                let mut leftovers: Vec<_> = held.into_iter().collect();
                while let Some(envelope) = ChannelsOf::<S>::recv(inbox).await {
                    leftovers.push(envelope);
                }
                leftovers.retain(|envelope| !envelope.is_attempt());
                leftovers
            }

            /// The [`leftovers`] of an activation of the grain `key` to hand
            /// on. There are none when it `served` no
            /// request, unless it was `fenced`: the next activation would
            /// most likely fail to start the same way, and handing them on
            /// could go on for ever, so they are given up here, which the
            /// activator hears before this ends.
            pub(in crate::activation) async fn unserved<I, S>(
                silo: &'static S,
                key: &I::Key,
                mut inbox: Inbox<I, S, Mail<I, S>>,
                held: Option<Envelope<I, S, Mail<I, S>>>,
                served: bool,
                fenced: bool,
            ) -> Vec<Envelope<I, S, Mail<I, S>>>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($reach)*
                $($handback)*
            {
                let leftovers = leftovers::<I, S>(&mut inbox, held).await;
                if fenced || served || leftovers.is_empty() {
                    return leftovers;
                }
                let lost = leftovers.iter().any(|envelope| !envelope.sink.expendable());
                for envelope in leftovers {
                    delivery::give_up_queued::<I, S>(silo, key, envelope, Loss::Refused);
                }
                if lost {
                    tell_loss::<I, S>(silo, Ask::GaveUp(silo.binding().now())).await;
                }
                Vec::new()
            }

            /// [`end`] an activation that was loaded, and trace it.
            pub(in crate::activation) fn retire<I, S>(
                silo: &'static S,
                key: I::Key,
                done: Done<S>,
                generation: u64,
                leftovers: Vec<Envelope<I, S, Mail<I, S>>>,
                unsaved: bool,
            ) -> impl Future<Output = ()>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($reach)*
                $($handback)*
            {
                #[cfg(feature = "tracing")]
                tracing::debug!(
                    target: crate::trace::GRAIN,
                    grain = I::NAME,
                    ?key,
                    handed_back = leftovers.len(),
                    "grain retired"
                );
                end::<I, S>(silo, key, done, generation, leftovers, unsaved)
            }
        }
    };
}

each_flavor!(ending);
