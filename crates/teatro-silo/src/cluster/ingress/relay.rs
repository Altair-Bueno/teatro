//! Frames for grains of interfaces this silo does not serve, or that live
//! elsewhere: sending them on, and keeping the calls that came back.

use hashbrown::HashMap;
use teatro::system::CallId;
use teatro::system::Frame;

use super::alarm::Alarm;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::delivery::Times;
use crate::host::Hold;

/// A call that came back, which the ingress keeps until the calls grain lets
/// it leave again or gives it up. The silo's drains wait for it.
pub(super) struct Kept<S: Silo> {
    pub(super) from: PeerOf<S>,
    pub(super) frame: Frame<BufferOf<S>, PeerOf<S>>,
    pub(super) times: Times,
    /// Why it is given up when its time runs out.
    pub(super) loss: Loss,
    pub(super) drained: bool,
    pub(super) held: Hold<S>,
}

/// The calls the ingress keeps, and the one timer that serves them all.
pub(super) struct Keeping<S: Silo> {
    pub(super) calls: HashMap<CallId<PeerOf<S>>, Kept<S>>,
    /// Rings when it is time to wake the calls grain.
    pub(super) alarm: Alarm<S>,
}

impl<S: Silo> Keeping<S> {
    pub(super) fn new() -> Self {
        Self {
            calls: HashMap::new(),
            alarm: Alarm::new(),
        }
    }
}

macro_rules! relay {
    (
        $flavor:ident,
        $handle:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        $kind:ty,
        [$($send:tt)*],
        [$($bounds:tt)*],
        [$($inbound:tt)*],
        [$($network:tt)*]
    ) => {
        pub(in crate::cluster::ingress) mod $flavor {
            use alloc::boxed::Box;
            use alloc::vec::Vec;
            use core::hash::Hash;
            use core::time::Duration;

            use teatro::system::{Continuation, Frame, Header, Kind, Locate, Located, Retry, SpawnApi, Transmit};
            use teatro::CallError;

            use crate::binding::{Binding as _, Route, Silo};
            use crate::cluster::ingress::Attempt;
            use crate::cluster::ingress::membership::$flavor::ask_directory_by;
            use crate::cluster::ingress::prelude::*;
            use crate::cluster::ingress::receipts::{answers_for, decline, gave_up, lose, need_of, outcome_frame, took, turn_until};
            use crate::cluster::Loss;
            use crate::delivery;
            use crate::delivery::Delivery;
            use crate::delivery::{Handed, Need, Times, Turn, confirmed_by};
            use crate::held_back::HeldBack;
            use crate::host::{Hold, Owed, Sink};
            use crate::spawner::spawn_detached;

            /// A task handing `frame` to the link to `peer`, or to the
            /// silo's own ingress when `peer` is this silo, telling `receipt`
            /// whether that took it.
            pub(in crate::cluster::ingress) fn send_frame<S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
            ) -> $task
            where
                S: Silo,
                $($bounds)*
            {
                Box::pin(async move {
                    if silo.network().is_some_and(|network| network.me == peer) {
                        let _ingress_has_it = Delivery::<$kind>::reroute(silo, frame, receipt).await;
                        return;
                    }
                    let _refused_or_sent = Delivery::<$kind>::to_pinned(
                        silo,
                        crate::cluster::links::<S>,
                        peer,
                        frame,
                        None,
                        |key, frame| Envelope::new(key, Transmit(frame).into(), receipt, None),
                    )
                    .await;
                })
            }

            /// The frame answering call `id` described by `header`.
            pub(in crate::cluster::ingress) fn answer_frame<S: Silo>(
                header: Header,
                id: u64,
                reply: Result<BufferOf<S>, CallError>,
            ) -> Frame<BufferOf<S>, PeerOf<S>> {
                let (kind, payload) = match reply {
                    Ok(reply) => (Kind::Reply(id), reply),
                    Err(error) => (Kind::NoReply(id, error), BufferOf::<S>::from(Vec::new())),
                };
                Frame {
                    header: Header { kind, ttl: None, waits: None, leave: None, hops: 0, ..header },
                    key: BufferOf::<S>::from(Vec::new()),
                    payload,
                    continuation: None,
                    peer: None,
                    id: None,
                }
            }

            /// Hand `frame` to the link to `peer`, saying what is left of its
            /// `times`, and wait until it took or refused it, for as long as
            /// they say. What is offered comes with its `turn`, which is left
            /// there when it did not leave.
            async fn transmit<S>(
                silo: &'static S,
                peer: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                times: Times,
                turn: &mut Option<Turn<S>>,
            ) -> crate::delivery::Handed
            where
                S: Silo,
                $($bounds)*
            {
                let now = silo.binding().now();
                times.stamp(now, &mut frame.header);
                let until = delivery::until(silo, times.waits_until());
                let confirmed_by = confirmed_by(now, times.gives_up, times.ends);
                Delivery::<$kind>::hand(silo, peer, frame, until, confirmed_by, turn).await
            }

            /// [`transmit`] `frame` to `holder`, which this silo knows to
            /// hold the grain `at`; when its link never confirmed taking the
            /// frame, the silo forgets that.
            pub(in crate::cluster::ingress) async fn transmit_to<I, S>(
                silo: &'static S,
                (holder, at): (PeerOf<S>, I::Key),
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                times: Times,
                turn: &mut Option<Turn<S>>,
            ) -> Handed
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($bounds)*
                $($inbound)*
            {
                let handed = transmit(silo, holder.clone(), frame, times, turn).await;
                if handed == Handed::Unconfirmed {
                    Delivery::<$kind>::evict::<I, S>(silo, at, holder, times.ends.and(times.gives_up)).await;
                }
                handed
            }

            /// Send on to `holder` a request whose grain moved there, unless
            /// it was forwarded too often already, and tell the silo that
            /// sent it first where the grain lives. What was offered here is sent on without leave to wait. Fails with why it did
            /// not go when `holder`, known to hold the grain `at`, did not
            /// take it.
            pub(in crate::cluster::ingress) async fn forward<I, S>(
                silo: &'static S,
                origin: PeerOf<S>,
                (holder, at): (PeerOf<S>, I::Key),
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                times: Times,
            ) -> Result<(), Loss>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                $($bounds)*
                $($inbound)*
            {
                let header = frame.header;
                let limit = silo.network().map_or(0, |network| network.max_forwards);
                if header.hops >= limit {
                    return Err(Loss::Forwarded);
                }
                #[cfg(feature = "tracing")]
                tracing::trace!(
                    target: crate::trace::CLUSTER,
                    trace = header.trace.map(tracing::field::display),
                    ?holder,
                    "frame forwarded"
                );
                let notice = Frame::moved(
                    frame.header,
                    frame.key.clone(),
                    BufferOf::<S>::from(Vec::new()),
                    holder.clone(),
                );
                let _spawner_full = spawn_detached(silo, send_frame(silo, origin.clone(), notice, Sink::nobody()));
                frame.header.hops += 1;
                frame.peer = Some(origin);
                let times = Times { leave: None, ..times };
                match transmit_to::<I, S>(silo, (holder, at), frame, times, &mut None).await {
                    Handed::Taken => Ok(()),
                    Handed::Unconfirmed => Err(Loss::Lost),
                    Handed::Busy | Handed::Refused => Err(Loss::Unreachable),
                }
            }

            /// A task [sending on](relayed) `frame`, whose time runs from now
            /// on, however long the task waits for room before it runs.
            pub(in crate::cluster::ingress) fn relay<S>(
                silo: &'static S,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                attempt: Attempt,
                held: Hold<S>,
            ) -> $task
            where
                S: Silo,
                $($bounds)*
            {
                let origin = frame.peer.as_ref().unwrap_or(&from);
                let times = attempt.times(silo, &frame.header, origin);
                Box::pin(relayed(silo, from, frame, receipt, (attempt, times), held))
            }

            /// Send on a frame for a grain of an interface this silo does
            /// not serve to the silo the directory names for it, unless its
            /// `times` are [over](overdue) already. The peer
            /// that sent it hears at once that this silo answers for it, so
            /// that the frame holds up none of the peer's others. Once given
            /// up, the silo hears of it, and whoever waits for its outcome,
            /// which drains wait for through `held`. What the ingress kept, and
            /// that did not leave, goes back to it while it has time left.
            #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::cluster",
                level = "debug",
                name = "relay",
                skip_all,
                fields(
                    kind = ?frame.header.kind,
                    trace = frame.header.trace.map(tracing::field::display),
                    from = ?from,
                ),
            ))]
            async fn relayed<S>(
                silo: &'static S,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                (attempt, times): (Attempt, Times),
                held: Hold<S>,
            ) where
                S: Silo,
                $($bounds)*
            {
                if times.over(silo.binding().now()) {
                    return overdue(silo, from, frame, (attempt, times), (receipt, held)).await;
                }
                let receipt = answers_for(receipt);
                let header = frame.header;
                let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                let need = need_of::<S>(&frame);
                let continuation = frame.continuation.clone().filter(|_| header.kind == Kind::Send);
                let relayed = if let Attempt::Allowed { .. } = attempt {
                    let mut kept = attempt.held_back();
                    let mut turn = turn_until(silo, (&header, frame.id), &origin, times.leave);
                    match relay_once(silo, from.clone(), frame.clone(), times, Some(&mut kept), &mut turn).await {
                        Ok(()) => Ok(()),
                        Err((loss, false)) => Err(loss),
                        Err((loss, true)) => {
                            let drained = kept.drained();
                            let retry = Retry { from, frame, wait: Duration::ZERO, loss, drained };
                            keep_again(silo, retry, times, held, turn).await;
                            return took(receipt);
                        }
                    }
                } else {
                    relay_to(silo, from, frame, (attempt, times)).await
                };
                match relayed {
                    Ok(()) => took(receipt),
                    Err(loss) => abandon(silo, header, origin, continuation, (need, loss), (receipt, held)).await,
                }
            }

            /// Give up on `frame`, whose `times` are [over](Times::over) as its
            /// task gets to run, or would be before it is [tried again](rest), and
            /// which reached no grain: a peer that waits on `receipt` hears so and
            /// tells whoever waits, or else this silo [does](abandon). What was
            /// offered gives its turn back.
            pub(in crate::cluster::ingress) async fn overdue<S>(
                silo: &'static S,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                (attempt, times): (Attempt, Times),
                (receipt, held): (Sink<S>, Hold<S>),
            ) where
                S: Silo,
                $($bounds)*
            {
                let (header, need) = (frame.header, need_of::<S>(&frame));
                let origin = frame.peer.unwrap_or(from);
                if let Attempt::Allowed { .. } = attempt {
                    drop(turn_until(silo, (&header, frame.id), &origin, times.leave));
                }
                if receipt.awaited().is_some() {
                    return decline(receipt, crate::Declined::Busy);
                }
                let continuation = frame.continuation.filter(|_| header.kind == Kind::Send);
                abandon(silo, header, origin, continuation, (need, attempt.loss()), (receipt, held)).await;
            }

            /// Give up as `loss` on the frame described by `header`, sent
            /// first by `origin`, which is [needed](need_of) or not: the silo
            /// hears of it as [`lose`] says, its sender, on `receipt`, that the
            /// silo is done with it, and whoever made a call, or the grain
            /// `continuation` names, that no reply comes and whether the call may
            /// have run, which drains wait for through `held`.
            pub(in crate::cluster::ingress) async fn abandon<S>(
                silo: &'static S,
                header: Header,
                origin: PeerOf<S>,
                continuation: Option<Continuation<BufferOf<S>>>,
                (need, loss): (Need, Loss),
                (receipt, held): (Sink<S>, Hold<S>),
            ) where
                S: Silo,
                $($bounds)*
            {
                lose(silo, header, Some(origin.clone()), (need, loss), None);
                gave_up(receipt);
                let error = CallError::from(loss);
                if let Some(continuation) = continuation {
                    let none = outcome_frame::<S>(continuation, Err(error), header.trace);
                    let _ingress_has_it = Delivery::<$kind>::reroute(silo, none, Sink::owing(Owed::to(held.clone(), need))).await;
                }
                if let Kind::Call(id) = header.kind {
                    let none = answer_frame::<S>(header, id, Err(error));
                    send_frame(silo, origin, none, Sink::owing(Owed::to(held, need))).await;
                }
            }

            /// Wait as long as a frame this silo retries waits before it is
            /// delivered again, and the silo's
            /// [`fenced_retry`](crate::ClusterConfig::fenced_retry) at
            /// least; why the frame is given up when `deadline` came first.
            pub(in crate::cluster::ingress) async fn rest<S: Silo>(silo: &'static S, attempt: Attempt, deadline: Option<Duration>) -> Result<(), Loss> {
                let Attempt::Again { wait, loss, .. } = attempt else {
                    return Ok(());
                };
                let until = deadline.unwrap_or(Duration::MAX);
                if crate::delivery::wait_out(silo, wait, until).await { Ok(()) } else { Err(loss) }
            }

            /// Send `frame` on to the silo the directory names for its
            /// grain, unless silos forwarded it too often already. That counts
            /// the silos it passed: a frame this silo retries counted when it
            /// was first sent on. It may go
            /// back to the silo that refused it, and waits until its
            /// deadline while that silo does not take it. When the
            /// directory names no other silo for the grain, or does not
            /// answer, it waits as long only once a drain is known to be
            /// the reason: as the attempt says, or as the directory told that
            /// a silo which may have hosted the grain drains. While this silo
            /// drains itself, one that is not [needed](need_of) is given up at
            /// the directory's answer.
            /// A retried frame waits first, as its attempt says.
            async fn relay_to<S>(
                silo: &'static S,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                (attempt, times): (Attempt, Times),
            ) -> Result<(), Loss>
            where
                S: Silo,
                $($bounds)*
            {
                if !attempt.again() {
                    let relayed = relay_once(silo, from, frame, times, None, &mut None).await;
                    return relayed.map_err(|(loss, _)| loss);
                }
                rest(silo, attempt, times.leaves_by()).await?;
                let until = delivery::until(silo, times.leaves_by());
                let mut kept = attempt.held_back();
                loop {
                    let relayed = relay_once(silo, from.clone(), frame.clone(), times, Some(&mut kept), &mut None).await;
                    match relayed {
                        Ok(()) => return Ok(()),
                        Err((loss, false)) => return Err(loss),
                        Err((loss, true)) => {
                            if !crate::delivery::wait_out(silo, Duration::ZERO, until).await {
                                return Err(loss);
                            }
                        }
                    }
                }
            }

            /// Ask the directory once for the grain of `frame`, and send the
            /// frame on to the silo it names, as [`relay_to`] does. A one-way
            /// message that would go back to the silo which sent it on may have
            /// run there, and is lost, however often it was forwarded. `kept`
            /// is given for a frame this silo retries, and takes note of
            /// what keeps it back, which names its loss while the directory
            /// does not answer. Fails with
            /// why it did not leave, and whether it is worth trying again later:
            /// then the `turn` of what is offered is still there.
            async fn relay_once<S>(
                silo: &'static S,
                from: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                times: Times,
                kept: Option<&mut HeldBack>,
                turn: &mut Option<Turn<S>>,
            ) -> Result<(), (Loss, bool)>
            where
                S: Silo,
                $($bounds)*
            {
                let header = frame.header;
                let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                let Some((me, limit)) = silo
                    .network()
                    .map(|network| (network.me.clone(), network.max_forwards))
                else {
                    return Ok(());
                };
                frame.peer = Some(origin);
                let locate = Locate::new(header.interface, header.version, frame.key.clone());
                let asked = ask_directory_by(silo, locate, times.gives_up).await;
                let Some(kept) = kept else {
                    let holder = match asked {
                        Some(Located::At(holder)) if holder != me => holder,
                        Some(Located::Draining) => return Err((Loss::Drained, false)),
                        _ => return Err((Loss::Unserved, false)),
                    };
                    if header.kind == Kind::Send && header.hops > 0 && holder == from {
                        return Err((Loss::Lost, false));
                    }
                    if header.hops >= limit {
                        return Err((Loss::Forwarded, false));
                    }
                    frame.header.hops += 1;
                    let times = Times { leave: None, ..times };
                    return match transmit(silo, holder, frame, times, &mut None).await {
                        Handed::Taken => Ok(()),
                        Handed::Unconfirmed => Err((Loss::Lost, false)),
                        Handed::Busy | Handed::Refused => Err((Loss::Unreachable, false)),
                    };
                };
                let holder = match asked {
                    Some(Located::At(holder)) if holder != me => holder,
                    other => {
                        let nowhere = matches!(other, Some(Located::Draining | Located::Nowhere));
                        let need = need_of::<S>(&frame);
                        let done_without = nowhere && need == Need::Expendable && silo.network().is_some_and(|network| network.drains());
                        let loss = match other {
                            None => kept.loss(Loss::Unreachable),
                            Some(Located::At(_) | Located::Nowhere) if !kept.drained() => Loss::Unserved,
                            Some(_) => {
                                kept.drain();
                                Loss::Drained
                            }
                        };
                        return Err((loss, kept.drained() && !done_without));
                    }
                };
                kept.clear();
                match transmit(silo, holder, frame, times, turn).await {
                    Handed::Taken => Ok(()),
                    Handed::Unconfirmed => Err((Loss::Lost, false)),
                    Handed::Busy | Handed::Refused => Err((Loss::Unreachable, true)),
                }
            }

            /// Have the ingress keep what `retry` holds again, as it
            /// did not leave, with what is left of its `times`. It still says
            /// whether it was offered. The silo's drains wait for it through
            /// `held` all the while. Its `turn` comes back as the calls grain
            /// hears of it, which keeps its place in the order that way.
            pub(in crate::cluster::ingress) async fn keep_again<S>(
                silo: &'static S,
                mut retry: Retry<BufferOf<S>, PeerOf<S>>,
                times: Times,
                held: Hold<S>,
                turn: Option<Turn<S>>,
            ) where
                S: Silo,
                $($bounds)*
            {
                let leave = retry.frame.header.leave;
                let need = need_of::<S>(&retry.frame);
                times.stamp(silo.binding().now(), &mut retry.frame.header);
                retry.frame.header.leave = leave;
                let kept = Delivery::<$kind>::aside(silo, None, retry, |retry| {
                    Envelope::new((), retry.into(), Sink::owing(Owed::to(held, need)), None)
                });
                if kept.await.is_ok()
                    && let Some(turn) = turn
                {
                    turn.hand();
                }
            }
        }
    };
}

each_flavor!(relay);
