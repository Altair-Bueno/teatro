//! Activation loops and the functions that register grains while a silo is
//! built, stamped out for the local and the `Send` dispatch traits.

use alloc::boxed::Box;
use core::future::Future as _;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use teatro::GrainInterface;

use crate::backlog::Backlog;
use crate::backlog::Taken;
use crate::backlog::Ticket;
use crate::binding::Binding as _;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::host::ChannelsOf;
use crate::host::DeadlineReceiver;
use crate::host::Inbox;

/// The message every activation handles first, when its grain asks to.
const ACTIVATED: &str = <teatro::Activated as teatro::Message>::NAME;

/// What a fence asks of an activation.
enum Fenced {
    /// Its silo was fenced: it takes no more requests, and serves those it
    /// queued until the fence's deadline.
    Closing,
    /// The deadline passed: it serves nothing more.
    Lapsed,
}

/// Where an activation learns that its silo was fenced, and until when it
/// may still serve, which it keeps knowing once it learnt it: nowhere when
/// it holds no claim, nor once its activator can fence it no more. Of
/// several fences, the earliest deadline holds.
struct Fencing<S: Silo> {
    fences: Option<DeadlineReceiver<S>>,
    until: Option<Duration>,
    lapse: Option<Pin<Box<<S::Binding as crate::binding::Binding>::Sleep>>>,
}

impl<S: Silo> Fencing<S> {
    const fn new(fences: Option<DeadlineReceiver<S>>) -> Self {
        Self {
            fences,
            until: None,
            lapse: None,
        }
    }

    /// Keep `until` if it comes before the deadline known so far.
    fn hold(&mut self, until: Duration) {
        self.until = Some(self.until.map_or(until, |before| before.min(until)));
        self.lapse = None;
    }

    /// Take the deadlines of the fences that arrived, without waiting, and
    /// tell whether any did.
    fn absorb(&mut self) -> bool {
        let mut came = false;
        while let Some(fences) = &mut self.fences
            && let Some(until) = ChannelsOf::<S>::try_recv(fences)
        {
            self.hold(until);
            came = true;
        }
        came
    }

    /// Whether the silo was fenced.
    const fn fenced(&self) -> bool {
        self.until.is_some()
    }

    /// Whether the silo was fenced, taking in the fences that arrived.
    fn heard(&mut self) -> bool {
        self.absorb();
        self.fenced()
    }

    /// Whether the claims of the silo lapsed, as far as the fences that
    /// arrived tell, which it takes in: the silo's fence margin after the
    /// deadline. A deadline of zero, that of a fence whose claims lapse
    /// within the margin of the clock's start, does not tell when: they
    /// count as lapsed.
    fn claims_lapsed(&mut self, silo: &S) -> bool {
        self.absorb();
        self.until.is_some_and(|until| {
            let margin = silo
                .network()
                .filter(|_| !until.is_zero())
                .map_or(Duration::ZERO, |network| network.fence_margin);
            silo.binding().now() >= until.saturating_add(margin)
        })
    }

    /// Whether the deadline of a fence passed.
    fn lapsed(&self, silo: &S) -> bool {
        self.until
            .is_some_and(|until| silo.binding().now() >= until)
    }

    /// Ready with [`Fenced::Closing`] as a fence arrives, and with
    /// [`Fenced::Lapsed`] once its deadline passed.
    fn poll(&mut self, silo: &S, cx: &mut Context<'_>) -> Poll<Fenced> {
        let mut came = false;
        while let Some(fences) = &mut self.fences {
            match ChannelsOf::<S>::poll_recv(fences, cx) {
                Poll::Ready(Some(until)) => {
                    self.hold(until);
                    came = true;
                }
                Poll::Ready(None) => self.fences = None,
                Poll::Pending => break,
            }
        }
        if came {
            return Poll::Ready(Fenced::Closing);
        }
        let Some(until) = self.until else {
            return Poll::Pending;
        };
        let wait = until.saturating_sub(silo.binding().now());
        let lapse = self
            .lapse
            .get_or_insert_with(|| Box::pin(silo.binding().sleep(wait)));
        lapse.as_mut().poll(cx).map(|()| Fenced::Lapsed)
    }
}

/// What a batch of reads takes its requests from, each with a ticket that it
/// is handed again as the request finishes: the mailbox of an activation,
/// which hears of fences, or the [`Backlog`] of a pinned grain, which hears
/// of drains and no fence reaches.
trait Source<I: GrainInterface, S: Silo, R: 'static> {
    type Ticket: Copy;

    /// Ready with [`Fenced::Closing`] as a fence arrives, and with
    /// [`Fenced::Lapsed`] once its deadline passed.
    fn watch(&mut self, silo: &S, cx: &mut Context<'_>) -> Poll<Fenced>;

    /// Hear what may arrive while the reads that are left finish.
    fn hear(&mut self, cx: &mut Context<'_>);

    /// Take no more requests.
    fn close(&mut self);

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Taken<Self::Ticket, I, S, R>>;

    fn finish(&mut self, ticket: Self::Ticket);
}

/// The mailbox of an activation, whose requests need no ticket.
struct Fenceable<'a, I: GrainInterface, S: Silo, R: 'static> {
    inbox: &'a mut Inbox<I, S, R>,
    fence: &'a mut Fencing<S>,
}

impl<I: GrainInterface, S: Silo, R: 'static> Source<I, S, R> for Fenceable<'_, I, S, R> {
    type Ticket = ();

    fn watch(&mut self, silo: &S, cx: &mut Context<'_>) -> Poll<Fenced> {
        self.fence.poll(silo, cx)
    }

    fn hear(&mut self, _: &mut Context<'_>) {}

    fn close(&mut self) {
        ChannelsOf::<S>::close(self.inbox);
    }

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Taken<Self::Ticket, I, S, R>> {
        ChannelsOf::<S>::poll_recv(self.inbox, cx).map(|next| next.map(|envelope| ((), envelope)))
    }

    fn finish(&mut self, (): ()) {}
}

impl<I: GrainInterface, S: Silo, R: 'static> Source<I, S, R> for Backlog<I, S, R> {
    type Ticket = Ticket;

    fn watch(&mut self, _: &S, _: &mut Context<'_>) -> Poll<Fenced> {
        Poll::Pending
    }

    fn hear(&mut self, cx: &mut Context<'_>) {
        Self::hear(self, cx);
    }

    fn close(&mut self) {}

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Taken<Self::Ticket, I, S, R>> {
        Self::poll_next(self, cx)
    }

    fn finish(&mut self, ticket: Ticket) {
        Self::finish(self, ticket);
    }
}

/// Held by the activation of a stateless grain, and tells the other end of
/// `Done` as it is dropped, wherever that is.
struct Ending<S: Silo>(crate::host::Done<S>);

impl<S: Silo> Drop for Ending<S> {
    fn drop(&mut self) {
        let _activator_gone = ChannelsOf::<S>::try_send(&self.0, ());
    }
}

/// What a batch of reads waits for.
enum Batch<T, N> {
    /// The silo was fenced: no more requests come.
    Closing,
    /// The deadline of a fence passed.
    Fenced,
    /// The read of this ticket finished.
    Settled(N),
    /// A request arrived, or the inbox is closed and empty.
    Arrived(Option<T>),
}

/// `$future`, the turn on `$silo` of the request in `$envelope`, within its
/// span.
macro_rules! turn {
    ($silo:expr, $envelope:ident, $future:expr) => {{
        #[cfg(feature = "tracing")]
        let (span, $envelope) = {
            let mut envelope = $envelope;
            (envelope.turn($silo), envelope)
        };
        let turn = $future;
        #[cfg(feature = "tracing")]
        let turn = tracing::Instrument::instrument(turn, span);
        turn
    }};
}

macro_rules! flavor {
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
        #[doc = $doc]
        pub mod $flavor {
            use alloc::boxed::Box;
            use alloc::vec::Vec;
            use core::future::{Future as _, pending, poll_fn};
            use core::hash::Hash;
            use core::num::NonZeroUsize;
            use core::pin::{Pin, pin};
            use core::task::{Context, Poll};
            use core::time::Duration;

            use futures_util::future::{Either, Fuse, FusedFuture as _, FutureExt as _, join, select};
            use futures_util::stream::{FuturesUnordered, StreamExt};
            use hashbrown::HashMap;
            use teatro::runtime::{Access, Decode, Encode, Fingerprint, $dispatch};
            use teatro::system::{Clear, ETag, Held, Load, Progress, Save, Saved, SpawnApi, StoreApi, Unrunnable};
            use teatro::{Anywhere, CallError, ChannelId, GrainId, GrainInterface, NextTo, NoReply, Persistence, Pinned, Settled, Stateless, Virtual, Worker};

            use super::{ACTIVATED, Backlog, Batch, Ending, Fenceable, Fenced, Fencing, Source};
            use crate::activator::{Activator, Drain, Handing, Mode, Overdue, Parked, Retired};
            use crate::attempt::{Attempted, Work, held};
            use crate::binding::{Binding, Capacity, Channels, Route, Silo, $spawn};
            use crate::cluster::{CodecOf, Loss, Seeks, Serves};
            use crate::config::{Deferral, HostConfig, Locating, PoolConfig};
            use crate::context::{Awaiting, Cx, Responder};
            use crate::crash::{fatal, fatal_call};
            use crate::delivery::refuse;
            use crate::delivery;
            use crate::delivery::Delivery;
            use crate::host::{
                Activate, Ask, Asker, Boot, ChannelsOf, Done, Drained, Envelope, Finished, Host, Inbox, Lanes, Lineage, Mail, Places,
                Reply, Sink, Stop,
            };
            pub use crate::cluster::$flavor::network;
            pub use crate::topic::$flavor::topic;
            pub use crate::timers::$flavor::host_timers;
            pub use crate::clock::$flavor::clock;
            pub use crate::channel::$flavor::channel;
            use crate::placement::Placed;
            use crate::stored::{Stored, StoredConfig, Stores};
            use crate::spawner::{Refused, Spawner, spawn_detached};

            type Key<G> = <<G as teatro::Grain>::Interface as GrainInterface>::Key;
            type Of<G> = <G as teatro::Grain>::Interface;

            /// Wait until the activation that `after` follows has ended.
            async fn follow<S: Silo>(after: Option<Finished<S>>) {
                if let Some(mut finished) = after {
                    let _ended = ChannelsOf::<S>::recv(&mut finished).await;
                }
            }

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
            async fn drain<I, S>(silo: &'static S, until: Option<Duration>) -> Drained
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
            async fn end<I, S>(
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

            /// Ask the store of `G` with `msg` and await its reply.
            #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::grain",
                level = "debug",
                name = "store",
                skip_all,
                fields(grain = Of::<G>::NAME, key = ?id.key(), request = M::NAME),
            ))]
            async fn store<G, S, M>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                msg: M,
            ) -> Result<M::Reply, NoReply>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                <StoreApi<G> as GrainInterface>::Request: From<M>,
                M: teatro::Message,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                let delivered = Delivery::<$kind>::deliver::<StoreApi<G>, S, _>(
                    silo,
                    id.clone(),
                    msg,
                    None,
                    |key, msg| Envelope::message(key, msg, Sink::awaiting(sender), None),
                )
                .await;
                match delivered {
                    Ok(()) => Ok(Awaiting::<S, M::Reply>::new(silo, receiver).reply().await?),
                    Err(_refused) => Err(NoReply),
                }
            }

            /// A request in the mailbox of grain `G`.
            type Turn<G, S> =
                Envelope<Of<G>, S, <G as $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>>::Mailbox>;

            async fn query_turn<G, S>(
                silo: &'static S,
                grain: &G,
                envelope: Turn<G, S>,
            ) where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let deadline = envelope.deadline();
                let mut cx = Cx::new(silo, GrainId::new(envelope.key), deadline);
                let mut responder = Responder::of(silo, &envelope.sink);
                let handled = fatal(Of::<G>::NAME, grain.query(envelope.request, &mut cx, &mut responder)).await;
                #[cfg(feature = "tracing")]
                crate::trace::handled::<G>(matches!(handled, Ok(Ok(()))));
                match handled {
                    Ok(Ok(())) => envelope.sink.complete(responder.take()),
                    Ok(Err(_)) | Err(_) => envelope.sink.turn_failed(),
                }
            }

            /// Run every read request that arrives while reads are running,
            /// alongside each other. Returns the write request or attempt that
            /// ended the batch, if any, with its ticket. Once `source` tells that
            /// the silo was fenced, it takes no more requests; once the
            /// fence's deadline
            /// passed, no more join, and the reads still running finish,
            /// as a write turn running then does: each one's request went
            /// to the grain and cannot be handed on.
            async fn read_batch<G, S, R, W>(
                silo: &'static S,
                grain: &G,
                (ticket, first): (W::Ticket, Turn<G, S>),
                source: &mut W,
            ) -> Option<(W::Ticket, Turn<G, S>)>
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                G::Mailbox: From<R>,
                S: Silo,
                R: 'static,
                W: Source<Of<G>, S, R>,
            {
                let lone = pin!(ticketed(ticket, turn!(silo, first, query_turn(silo, grain, first))).fuse());
                let mut running = Reads { lone, joined: None };
                loop {
                    let next = {
                        poll_fn(|cx| {
                            match source.watch(silo, cx) {
                                Poll::Ready(Fenced::Closing) => return Poll::Ready(Batch::Closing),
                                Poll::Ready(Fenced::Lapsed) => return Poll::Ready(Batch::Fenced),
                                Poll::Pending => {}
                            }
                            if let Poll::Ready(ticket) = running.poll_settle(cx) {
                                return Poll::Ready(Batch::Settled(ticket));
                            }
                            source.poll_next(cx).map(Batch::Arrived)
                        })
                        .await
                    };
                    match next {
                        Batch::Closing => source.close(),
                        Batch::Fenced => {
                            running.finish(source).await;
                            return None;
                        }
                        Batch::Settled(ticket) => {
                            source.finish(ticket);
                            if running.idle() {
                                return None;
                            }
                        }
                        Batch::Arrived(Some((ticket, envelope))) => {
                            let envelope: Turn<G, S> = envelope.into_mailbox();
                            if envelope.expired(silo) {
                                refuse(silo, envelope);
                                source.finish(ticket);
                            } else if envelope.is_attempt() || G::access(&envelope.request) == Access::Write {
                                running.finish(source).await;
                                return Some((ticket, envelope));
                            } else {
                                let read = turn!(silo, envelope, query_turn(silo, grain, envelope));
                                running.push(ticketed(ticket, read));
                            }
                        }
                        Batch::Arrived(None) => {
                            running.finish(source).await;
                            return None;
                        }
                    }
                }
            }

            /// `turn`, ending with `ticket`.
            async fn ticketed<N>(ticket: N, turn: impl Future<Output = ()>) -> N {
                turn.await;
                ticket
            }

            /// The reads of a batch: the first runs in place, and a
            /// [`FuturesUnordered`] holds the others only once a second read
            /// joins while it runs. Each ends with its ticket.
            struct Reads<'a, F> {
                lone: Pin<&'a mut Fuse<F>>,
                joined: Option<FuturesUnordered<F>>,
            }

            impl<N, F: Future<Output = N>> Reads<'_, F> {
                fn idle(&self) -> bool {
                    self.lone.is_terminated() && self.joined.as_ref().is_none_or(FuturesUnordered::is_empty)
                }

                fn push(&mut self, read: F) {
                    if self.lone.is_terminated() {
                        self.lone.set(read.fuse());
                    } else {
                        self.joined.get_or_insert_with(FuturesUnordered::new).push(read);
                    }
                }

                /// The ticket of the next read to finish.
                fn poll_settle(&mut self, cx: &mut Context<'_>) -> Poll<N> {
                    if let Poll::Ready(ticket) = self.lone.as_mut().poll(cx) {
                        return Poll::Ready(ticket);
                    }
                    match self.joined.as_mut().map(|joined| joined.poll_next_unpin(cx)) {
                        Some(Poll::Ready(Some(ticket))) => Poll::Ready(ticket),
                        _ => Poll::Pending,
                    }
                }

                /// Wait until every read finished: a read that started is
                /// never cut off, not even past the deadline of a fence, as
                /// its request was handed to the grain and cannot be handed
                /// on again.
                async fn finish<I, S, R, W>(&mut self, source: &mut W)
                where
                    I: GrainInterface,
                    S: Silo,
                    R: 'static,
                    W: Source<I, S, R, Ticket = N>,
                {
                    while !self.idle() {
                        let ticket = poll_fn(|cx| {
                            source.hear(cx);
                            self.poll_settle(cx)
                        })
                        .await;
                        source.finish(ticket);
                    }
                }
            }

            /// Deferred turns of an activation that replied before being
            /// saved.
            #[derive(Default)]
            struct Unsaved {
                turns: usize,
                until: Option<Duration>,
                /// Whether some were saved only after the silo's claims
                /// lapsed, so that the grain's next activation may have
                /// loaded it without them.
                late: bool,
            }

            impl Unsaved {
                fn any(&self) -> bool {
                    self.turns > 0
                }

                /// The store saved or cleared the grain, `late` when the
                /// silo's claims had lapsed by its answer.
                fn settle(&mut self, late: bool) {
                    *self = Self {
                        late: self.late || (late && self.any()),
                        ..Self::default()
                    };
                }

                /// Whether an activation ending now loses any.
                fn lost(&self) -> bool {
                    self.late || self.any()
                }

                fn due<S: Silo>(&self, silo: &'static S) -> bool {
                    self.until.is_some_and(|until| silo.binding().now() >= until)
                }
            }

            /// Save `grain` if the store still holds `expected`.
            async fn save<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                grain: G,
                expected: Option<ETag>,
            ) -> Option<(G, ETag)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                match store::<G, S, Save<G>>(silo, id, Save { grain, expected }).await {
                    Ok(Saved { grain, outcome: Ok(tag) }) => Some((grain, tag)),
                    Ok(Saved { outcome: Err(_), .. }) | Err(_) => {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            target: crate::trace::GRAIN,
                            grain = Of::<G>::NAME,
                            key = ?id.key(),
                            "grain could not be saved"
                        );
                        None
                    }
                }
            }

            /// Delete the stored grain `id` if the store still holds
            /// `expected`: `false` when it could not be deleted and the
            /// activation must end.
            async fn clear<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                expected: Option<ETag>,
            ) -> bool
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                match store::<G, S, Clear<G>>(silo, id, Clear::new(expected)).await {
                    Ok(Ok(())) => true,
                    Ok(Err(_)) | Err(_) => {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            target: crate::trace::GRAIN,
                            grain = Of::<G>::NAME,
                            key = ?id.key(),
                            "grain could not be cleared"
                        );
                        false
                    }
                }
            }

            /// Have `grain` keep `settled`, which was taken out of it or of
            /// another state of the same grain.
            fn restore<G: Virtual>(grain: &mut G, settled: Option<Settled>) {
                if let (Some(settled), Some(kept)) = (settled, grain.settled()) {
                    *kept = settled;
                }
            }

            /// Clear the stored grain `id`, or, once `grain` settled messages
            /// of persistent channels, store its default with what it settled
            /// instead, as they would run again otherwise. Returns the grain
            /// as it is and its new tag, or `None` when the store refused and
            /// the activation must end.
            async fn wipe<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                mut grain: G,
                expected: Option<ETag>,
            ) -> Option<(G, Option<ETag>)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let settled = grain.settled().filter(|settled| !settled.is_empty()).map(core::mem::take);
                if settled.is_none() {
                    return clear::<G, S>(silo, id, expected).await.then_some((grain, None));
                }
                let mut blank = fatal_call(Of::<G>::NAME, G::default);
                restore(&mut blank, settled);
                let (mut blank, tag) = Box::pin(save::<G, S>(silo, id, blank, expected)).await?;
                restore(&mut grain, blank.settled().map(core::mem::take));
                Some((grain, Some(tag)))
            }

            /// Save the deferred turns of an activation. Returns the grain
            /// and its new tag, or `None` when they could not be saved and
            /// the activation must end. Those saved only after the silo's
            /// claims lapsed, as `fence` tells, count as lost.
            async fn flush<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                grain: G,
                expected: Option<ETag>,
                unsaved: &mut Unsaved,
                fence: &mut Fencing<S>,
            ) -> Option<(G, Option<ETag>)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let (grain, tag) = save::<G, S>(silo, id, grain, expected).await?;
                unsaved.settle(fence.claims_lapsed(silo));
                Some((grain, Some(tag)))
            }

            fn handle<'a, G, S>(
                silo: &'static S,
                grain: &'a mut G,
                id: GrainId<Of<G>>,
                request: G::Mailbox,
                deadline: Option<Duration>,
                sink: &Sink<S>,
            ) -> impl core::future::Future<
                Output = (Result<Persistence, NoReply>, Result<Reply, CallError>),
            > + use<'a, G, S>
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let mut cx = Cx::new(silo, id, deadline);
                let mut responder = Responder::of(silo, sink);
                async move {
                    let handled = fatal(Of::<G>::NAME, grain.dispatch(request, &mut cx, &mut responder)).await;
                    #[cfg(feature = "tracing")]
                    crate::trace::handled::<G>(handled.is_ok());
                    match handled {
                        Ok(()) => (Ok(cx.persistence()), responder.take()),
                        Err(_) => (Err(NoReply), responder.failed()),
                    }
                }
            }

            /// Run a write turn of a virtual grain and persist it as the
            /// turn asked: saved before its reply, skipped, deferred, or
            /// cleared before its reply. A failed turn is always saved.
            /// Once `fence` tells that the silo's claims lapsed by the time
            /// the store answered, the turn gets no reply: the grain's next
            /// activation may have loaded it without the turn. Once the silo
            /// was fenced, a turn is not deferred but saved, as its later
            /// save might come after that.
            /// Returns the grain and its tag, `None` once cleared, or
            /// `None` when the grain could not be saved or cleared and the
            /// activation must end.
            async fn write_turn<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                mut grain: G,
                expected: Option<ETag>,
                unsaved: &mut Unsaved,
                fence: &mut Fencing<S>,
                envelope: Turn<G, S>,
            ) -> Option<(G, Option<ETag>)>
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let deadline = envelope.deadline();
                let Envelope { request, sink, .. } = envelope;
                let settled = grain.settled().map(core::mem::take);
                let (handled, reply) =
                    handle(silo, &mut grain, id.clone(), request, deadline, &sink).await;
                restore(&mut grain, settled);
                let deferral = Route::<Of<G>>::host(silo).deferral();
                let kept = match handled.unwrap_or(Persistence::Save) {
                    Persistence::Skip => {
                        sink.complete(reply);
                        return Some((grain, expected));
                    }
                    Persistence::Clear => wipe::<G, S>(silo, id, grain, expected).await,
                    Persistence::Defer if deferral.defers() && !fence.heard() => {
                        sink.complete(reply);
                        unsaved.turns = unsaved.turns.saturating_add(1);
                        if unsaved.until.is_none() {
                            unsaved.until = deferral
                                .within
                                .map(|within| silo.binding().now().saturating_add(within));
                        }
                        if deferral.turns.limit().is_some_and(|turns| unsaved.turns >= turns) {
                            return flush::<G, S>(silo, id, grain, expected, unsaved, fence).await;
                        }
                        return Some((grain, expected));
                    }
                    Persistence::Save | Persistence::Defer => save::<G, S>(silo, id, grain, expected)
                        .await
                        .map(|(grain, tag)| (grain, Some(tag))),
                };
                let late = fence.claims_lapsed(silo);
                if kept.is_some() {
                    unsaved.settle(late);
                }
                if kept.is_none() || late {
                    sink.turn_failed();
                } else {
                    sink.complete(reply);
                }
                kept
            }

            /// Run the turn of an entry at `position` of `channel`, and note
            /// in `grain` that it ran. Tells what the turn asked for: a read,
            /// which may be repeated no more than a write, waits for a later
            /// save.
            async fn entry_turn<G, S>(
                silo: &'static S,
                grain: &mut G,
                (channel, position): (ChannelId, u64),
                envelope: Turn<G, S>,
            ) -> Persistence
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let asked = if G::access(&envelope.request) == Access::Read {
                    query_turn(silo, grain, envelope).await;
                    Persistence::Defer
                } else {
                    let deadline = envelope.deadline();
                    let Envelope { key, request, sink, .. } = envelope;
                    let settled = grain.settled().map(core::mem::take);
                    let (handled, reply) =
                        handle(silo, grain, GrainId::new(key), request, deadline, &sink).await;
                    restore(grain, settled);
                    sink.complete(reply);
                    handled.unwrap_or(Persistence::Save)
                };
                if let Some(settled) = grain.settled() {
                    settled.settle(channel, position);
                }
                asked
            }

            /// Save `grain`, or clear it when `asked` to, with the position
            /// of the entry that ran last, `ran`, and those before it, which
            /// `progress` then tells, unless the silo's claims lapsed by the
            /// time the store answered. Returns as [`flush`] does.
            async fn settle<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                (grain, expected): (G, Option<ETag>),
                unsaved: &mut Unsaved,
                fence: &mut Fencing<S>,
                (progress, ran): (&mut Progress, Option<u64>),
                asked: Persistence,
            ) -> Option<(G, Option<ETag>)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let kept = if asked == Persistence::Clear {
                    wipe::<G, S>(silo, id, grain, expected).await?
                } else {
                    let (grain, tag) = save::<G, S>(silo, id, grain, expected).await?;
                    (grain, Some(tag))
                };
                let late = fence.claims_lapsed(silo);
                unsaved.settle(late);
                if !late {
                    progress.settled = ran;
                    progress.unsaved = None;
                }
                Some(kept)
            }

            /// Run the entries of `attempt` one after the other, the first
            /// that could be decoded being `request`, and note in `progress`
            /// how far a save settled them. See
            /// [`Client::attempt_local`](crate::Client::attempt_local) for when
            /// they are saved and when it ends early, for which `asked` tells
            /// whether a drain has the activation retire. Tells whether any entry
            /// ran, and returns the grain and its tag, or `None` when it could
            /// not be saved and the activation must end.
            async fn run_entries<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                mut kept: (G, Option<ETag>),
                unsaved: &mut Unsaved,
                (fence, mut asked): (&mut Fencing<S>, impl FnMut() -> bool),
                progress: &mut Progress,
                (attempt, request): (Attempted<G::Mailbox>, G::Mailbox),
            ) -> (bool, Option<(G, Option<ETag>)>)
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let Some(settled) = kept.0.settled() else {
                    *progress = held(attempt.first, Unrunnable::Unsettled);
                    return (false, Some(kept));
                };
                progress.settled = settled.position(attempt.channel);
                let mut ran = progress.settled;
                let mut carried = Some(request);
                let mut began = None;
                let mut waiting = false;
                for entry in attempt.entries {
                    let position = entry.position;
                    let request = match entry.work {
                        Work::Carried => carried.take(),
                        Work::Here(request) => Some(request),
                        Work::Undecodable => None,
                    };
                    if ran.is_some_and(|ran| position <= ran) {
                        continue;
                    }
                    let now = silo.binding().now();
                    let spent = match began {
                        Some(began) => now.saturating_sub(began) >= attempt.limit,
                        None => now >= attempt.deadline,
                    };
                    if spent || fence.heard() || asked() {
                        break;
                    }
                    // What is settled must not pass an entry that did not run:
                    // the channel would forget it unseen if this answer is lost.
                    if entry.deadline.is_some_and(|deadline| now >= deadline) {
                        break;
                    }
                    let Some(request) = request else {
                        progress.held = Some(Held { position, why: Unrunnable::Undecodable });
                        break;
                    };
                    began.get_or_insert(now);
                    let envelope = Envelope::new(id.key().clone(), request, Sink::ignore(), entry.deadline)
                        .caused(entry.message);
                    let at = (attempt.channel, position);
                    progress.unsaved = Some(position);
                    let asked = turn!(silo, envelope, entry_turn(silo, &mut kept.0, at, envelope)).await;
                    ran = Some(position);
                    waiting = true;
                    if matches!(asked, Persistence::Save | Persistence::Clear) || unsaved.due(silo) {
                        let settling = (&mut *progress, ran);
                        match settle::<G, S>(silo, id, kept, unsaved, fence, settling, asked).await {
                            Some(saved) => kept = saved,
                            None => return (true, None),
                        }
                        waiting = false;
                    }
                }
                if !waiting {
                    return (began.is_some(), Some(kept));
                }
                let settling = (progress, ran);
                let last = Persistence::Save;
                (true, settle::<G, S>(silo, id, kept, unsaved, fence, settling, last).await)
            }

            /// Run the attempt that `envelope` is, whose entries were taken
            /// out of it as `attempt`, and answer how far they are settled.
            /// Returns as [`run_entries`] does.
            async fn attempt_turn<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                kept: (G, Option<ETag>),
                unsaved: &mut Unsaved,
                ending: (&mut Fencing<S>, impl FnMut() -> bool),
                attempt: Box<Attempted<G::Mailbox>>,
                envelope: Turn<G, S>,
            ) -> (bool, Option<(G, Option<ETag>)>)
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let Envelope { request, sink, .. } = envelope;
                let mut progress = Progress::default();
                let entries = (*attempt, request);
                let ended = run_entries(silo, id, kept, unsaved, ending, &mut progress, entries).await;
                sink.complete(Ok(Reply(Box::new(progress))));
                ended
            }

            /// What an activation does next.
            enum Next<I: GrainInterface, S: Silo, R = <I as GrainInterface>::Request> {
                /// Run this request.
                Request(Envelope<I, S, R>),
                /// Save the deferred turns: they waited long enough.
                Flush,
                /// The inbox is closed and empty.
                Ended,
                /// The silo was fenced: take no more requests, and serve
                /// nothing more once the fence's deadline passed.
                Fenced,
            }

            /// What woke an activation waiting for its next request.
            enum Woke<I: GrainInterface, S: Silo, R> {
                Arrived(Option<Envelope<I, S, R>>),
                Asked(Option<Done<S>>),
                Elapsed,
                Fenced,
            }

            /// Whether an activation still listens for a request to
            /// retire, and the drain it holds until it ends once asked.
            struct Retiring<S: Silo> {
                stop: Stop<S>,
                listening: bool,
                held: Option<Done<S>>,
            }

            impl<S: Silo> Retiring<S> {
                /// Retire for the drain that `done` tells once the activation
                /// ended: `inbox` takes no more.
                fn retire<T: 'static>(
                    &mut self,
                    done: Done<S>,
                    inbox: &mut <ChannelsOf<S> as Channels>::Receiver<T>,
                    closed: &mut bool,
                ) {
                    self.listening = false;
                    self.held = Some(done);
                    ChannelsOf::<S>::close(inbox);
                    *closed = true;
                }

                /// Whether a drain asked, taking in without waiting whether
                /// one did meanwhile.
                fn asked<T: 'static>(
                    &mut self,
                    inbox: &mut <ChannelsOf<S> as Channels>::Receiver<T>,
                    closed: &mut bool,
                ) -> bool {
                    if self.listening
                        && let Some(done) = ChannelsOf::<S>::try_recv(&mut self.stop)
                    {
                        self.retire(done, inbox, closed);
                    }
                    self.held.is_some()
                }
            }

            /// The next request for an activation reading `inbox`, or
            /// [`Next::Flush`] once `flush_at` passes first. Past the idle
            /// timeout of `I` without a request, or once asked to retire,
            /// the inbox is closed and only what was already queued comes,
            /// then [`Next::Ended`]. As `fence` tells that the silo was
            /// fenced, and once the fence's deadline passed, comes
            /// [`Next::Fenced`].
            async fn next_request<I, S>(
                silo: &'static S,
                inbox: &mut Inbox<I, S, Mail<I, S>>,
                closed: &mut bool,
                flush_at: Option<Duration>,
                retiring: &mut Retiring<S>,
                fence: &mut Fencing<S>,
            ) -> Next<I, S, Mail<I, S>>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
            {
                loop {
                    let idle = Route::<I>::host(silo).idle().filter(|_| !*closed);
                    let flush_in = flush_at.map(|at| at.saturating_sub(silo.binding().now()));
                    let (wait, flushing) = match (flush_in, idle) {
                        (Some(flush), Some(idle)) if idle < flush => (Some(idle), false),
                        (Some(flush), _) => (Some(flush), true),
                        (None, idle) => (idle, false),
                    };
                    let listening = retiring.listening && !*closed;
                    let mut timeout = pin!(wait.map(|wait| silo.binding().sleep(wait)));
                    let stop = &mut retiring.stop;
                    let woke = poll_fn(|cx| {
                        if fence.poll(silo, cx).is_ready() {
                            return Poll::Ready(Woke::Fenced);
                        }
                        if let Poll::Ready(next) = ChannelsOf::<S>::poll_recv(inbox, cx) {
                            return Poll::Ready(Woke::Arrived(next));
                        }
                        if listening
                            && let Poll::Ready(asked) = ChannelsOf::<S>::poll_recv(stop, cx)
                        {
                            return Poll::Ready(Woke::Asked(asked));
                        }
                        if let Some(timeout) = timeout.as_mut().as_pin_mut()
                            && timeout.poll(cx).is_ready()
                        {
                            return Poll::Ready(Woke::Elapsed);
                        }
                        Poll::Pending
                    })
                    .await;
                    match woke {
                        Woke::Arrived(next) => return next.map_or(Next::Ended, Next::Request),
                        Woke::Fenced => return Next::Fenced,
                        Woke::Elapsed if flushing => return Next::Flush,
                        Woke::Asked(None) => retiring.listening = false,
                        Woke::Asked(Some(done)) => retiring.retire(done, inbox, closed),
                        Woke::Elapsed => {
                            ChannelsOf::<S>::close(inbox);
                            *closed = true;
                        }
                    }
                }
            }

            /// Load the grain `id`, or a new one when the store holds none:
            /// `None` when it could not be read.
            async fn load<G, S>(silo: &'static S, id: &GrainId<Of<G>>) -> Option<(G, Option<ETag>)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                match store::<G, S, Load<G>>(silo, id, Load::new()).await {
                    Ok(Some((grain, tag))) => Some((grain, Some(tag))),
                    Ok(None) => Some((fatal_call(Of::<G>::NAME, G::default), None)),
                    Err(_) => {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            target: crate::trace::GRAIN,
                            grain = Of::<G>::NAME,
                            key = ?id.key(),
                            "grain could not be loaded"
                        );
                        None
                    }
                }
            }

            /// Save the turns an ending activation deferred, if any; the
            /// store may refuse them. Whether it lost any.
            async fn save_deferred<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                grain: G,
                expected: Option<ETag>,
                mut unsaved: Unsaved,
                fence: &mut Fencing<S>,
            ) -> bool
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                if unsaved.any() {
                    let _refused = flush::<G, S>(silo, id, grain, expected, &mut unsaved, fence).await;
                }
                unsaved.lost()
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
            async fn unserved<I, S>(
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
            fn retire<I, S>(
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

            async fn run_virtual<G, S>(
                silo: &'static S,
                key: Key<G>,
                mut inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
                lineage: Lineage<S>,
            ) where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                G::Mailbox: From<Mail<Of<G>, S>>,
                S: Route<Of<G>, Mail = G::Mailbox> + Route<StoreApi<G>> + Route<SpawnApi<$task>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
                $($handback)*
                $($activated)*
            {
                let Lineage { after, done, generation, stop, fence } = lineage;
                let mut retiring = Retiring::<S> { stop, listening: true, held: None };
                let mut fence = Fencing::<S>::new(fence);
                follow::<S>(after).await;
                let id = GrainId::<Of<G>>::new(key.clone());
                let Some((mut grain, mut tag)) = load::<G, S>(silo, &id).await else {
                    let nothing = unserved::<Of<G>, S>(silo, &key, inbox, None, false, false).await;
                    return end::<Of<G>, S>(silo, key, done, generation, nothing, false).await;
                };
                #[cfg(feature = "tracing")]
                tracing::debug!(
                    target: crate::trace::GRAIN,
                    grain = Of::<G>::NAME,
                    ?key,
                    new = tag.is_none(),
                    "grain activated"
                );
                let mut first = fatal_call(Of::<G>::NAME, G::activated)
                    .map(|request| Envelope::request(key.clone(), request, Some(ACTIVATED)));
                let mut held = None;
                let mut closed = false;
                let mut unsaved = Unsaved::default();
                let mut served = false;
                let lost = loop {
                    if fence.absorb() || (fence.fenced() && !closed) {
                        ChannelsOf::<S>::close(&mut inbox);
                        closed = true;
                    }
                    let starting = first.is_some();
                    let next = if fence.lapsed(silo) {
                        Next::Fenced
                    } else if unsaved.due(silo) {
                        Next::Flush
                    } else if let Some(envelope) = first.take().or_else(|| held.take()) {
                        Next::Request(envelope)
                    } else {
                        next_request::<Of<G>, S>(
                            silo,
                            &mut inbox,
                            &mut closed,
                            unsaved.until,
                            &mut retiring,
                            &mut fence,
                        )
                        .await
                    };
                    let mut envelope = match next {
                        Next::Request(envelope) => envelope,
                        Next::Flush => match flush::<G, S>(silo, &id, grain, tag, &mut unsaved, &mut fence).await {
                            Some((saved, new_tag)) => {
                                grain = saved;
                                tag = new_tag;
                                continue;
                            }
                            None => break unsaved.lost(),
                        },
                        Next::Fenced if !fence.lapsed(silo) => continue,
                        Next::Ended | Next::Fenced => {
                            break save_deferred::<G, S>(silo, &id, grain, tag, unsaved, &mut fence).await;
                        }
                    };
                    if let Some(attempt) = envelope.take_attempt() {
                        let kept = (grain, tag);
                        let ending = (&mut fence, || retiring.asked(&mut inbox, &mut closed));
                        let attempting = attempt_turn(silo, &id, kept, &mut unsaved, ending, attempt, envelope);
                        let (ran, kept) = Box::pin(attempting).await;
                        served |= ran;
                        match kept {
                            Some(kept) => (grain, tag) = kept,
                            None => break unsaved.lost(),
                        }
                        continue;
                    }
                    served |= !starting;
                    if envelope.expired(silo) {
                        refuse(silo, envelope);
                        continue;
                    }
                    if G::access(&envelope.request) == Access::Read {
                        let mut source = Fenceable { inbox: &mut inbox, fence: &mut fence };
                        let write = read_batch(silo, &grain, ((), envelope), &mut source).await;
                        held = write.map(|((), envelope)| envelope);
                        continue;
                    }
                    let turn = turn!(
                        silo,
                        envelope,
                        write_turn(silo, &id, grain, tag, &mut unsaved, &mut fence, envelope)
                    );
                    match turn.await {
                        Some(kept) => (grain, tag) = kept,
                        None => break unsaved.lost(),
                    }
                };
                let leftovers =
                    unserved::<Of<G>, S>(silo, &key, inbox, held, served, fence.heard()).await;
                retire::<Of<G>, S>(silo, key, done, generation, leftovers, lost).await;
                drop(retiring);
            }

            fn activate_virtual<G, S>(
                silo: &'static S,
                key: Key<G>,
                inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
                lineage: Lineage<S>,
            ) -> $task
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>, Mail = G::Mailbox> + Route<StoreApi<G>> + Route<SpawnApi<$task>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($extra)*
                $($activated)*
                $($stored)*
                $($handback)*
            {
                Box::pin(fatal(Of::<G>::NAME, run_virtual::<G, S>(silo, key, inbox, lineage)))
            }

            fn placed<G, S>() -> Places<Of<G>, S>
            where
                G: teatro::Grain,
                S: Silo,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, $task>,
            {
                Places {
                    allows: <<Of<G> as GrainInterface>::Placement as Placed<S, Of<G>>>::allows,
                    eligible: <<Of<G> as GrainInterface>::Placement as Placed<S, Of<G>>>::eligible,
                }
            }

            pub(crate) fn spawn_at_boot<S>(boot: &mut Boot<S>, start: impl FnOnce(&'static S) -> $task + 'static)
            where
                S: Silo,
                S::Binding: $spawn,
            {
                boot.defer(move |silo| silo.binding().$method(start(silo)).map_err(|_task| Refused));
            }

            /// Start an activator of `I` once the silo is shared, and hand
            /// back where it is reached, and where it hears of the silo's
            /// lease and of what its activations lost. One that only finds
            /// grains on other silos is not started on a silo without a
            /// network, whose hosts never ask it.
            fn start_activator<I, S>(
                boot: &mut Boot<S>,
                activate: Activate<I, S, $task, Mail<I, S>>,
                places: Places<I, S>,
                mode: Mode,
                config: &HostConfig,
            ) -> (
                crate::host::Mailbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>,
                (crate::host::StandingSender<S>, Asker<S>),
            )
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                let (fencing, fences) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let (started, asks) = boot.activator_asks();
                let asker = started.clone();
                let activator = Activator::new(
                    activate,
                    places.allows,
                    mode,
                    config.mailbox,
                    Locating::of(config),
                    (fences, started),
                );
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.activator);
                let backlog = Backlog::new(inbox, asks, config.activator);
                boot.defer(move |silo| {
                    if mode == Mode::Remote && silo.network().is_none() {
                        return Ok(());
                    }
                    let running: $task = Box::pin(fatal(
                        I::NAME,
                        run_pinned::<Activator<I, S, $task, Mail<I, S>>, S>(silo, None, activator, backlog),
                    ));
                    silo.binding().$method(running).map_err(|_task| Refused)
                });
                match mode {
                    Mode::PerKey => boot.on_fence(fence::<I, S>),
                    Mode::PerRequest => {
                        let leaving = fencing.clone();
                        boot.on_drain(move |_| {
                            let _told_before_or_gone =
                                ChannelsOf::<S>::try_send(&leaving, crate::host::Standing::Leaving);
                            core::future::ready(())
                        });
                    }
                    Mode::Remote => {}
                }
                boot.reach(Fingerprint::interface::<I>(), relocate::<I, S>);
                (mailbox, (fencing, asker))
            }

            /// Start an activator of `I` once the silo is shared, and build
            /// the host that reaches it.
            fn activator_host<I, S>(
                boot: &mut Boot<S>,
                activate: Activate<I, S, $task, Mail<I, S>>,
                places: Places<I, S>,
                mode: Mode,
                config: &HostConfig,
                handover: Option<crate::cluster::Handover<I, S, Mail<I, S>>>,
            ) -> Host<I, S, Mail<I, S>>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                let (mailbox, tellers) = start_activator::<I, S>(boot, activate, places, mode, config);
                let lifetime = (config.idle, Deferral::of(config));
                Host::activated(mailbox, tellers, places, handover, lifetime, mode == Mode::PerRequest)
            }

            /// Tell the activator of `I` that `from` found that the grain
            /// with the encoded key `key` lives on `peer`, from a task of the
            /// silo's spawner, without waiting. A peer wrote the key, so that
            /// task decodes it too: a codec that panics there costs the
            /// notice, not the silo its ingress.
            fn relocate<I, S>(
                silo: &'static S,
                from: crate::PeerOf<S>,
                key: crate::BufferOf<S>,
                peer: crate::PeerOf<S>,
            ) -> bool
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($interface)*
            {
                let Some(activator) = Route::<I>::host(silo).activator().cloned() else {
                    return false;
                };
                let telling: $task = Box::pin(async move {
                    let decoded = silo
                        .network()
                        .and_then(|network| network.codec.decode(key.as_ref()).ok());
                    let Some(key) = decoded else {
                        return;
                    };
                    let until = delivery::until(silo, None);
                    let relocated = crate::activator::Relocated::<I, S> { key, peer, from };
                    let _activator_gone = Delivery::<$kind>::offer(silo, activator, until, relocated, |msg| {
                        Envelope::internal((), msg.into())
                    })
                    .await;
                });
                spawn_detached(silo, telling)
            }

            /// Tell the activator of `I` how the silo's lease stands: it
            /// reads it before its next turn, and is woken for one unless
            /// its mailbox already holds the message that starts it.
            fn fence<I, S>(silo: &'static S, standing: crate::host::Standing)
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                $($interface)*
            {
                let host = Route::<I>::host(silo);
                let (Some(fencing), Some(activator)) = (host.fencing(), host.activator()) else {
                    return;
                };
                let _activator_gone = ChannelsOf::<S>::try_send(fencing, standing);
                let wake = Envelope::internal((), crate::activator::Fence.into());
                let _busy_or_gone = ChannelsOf::<S>::try_send(activator, wake);
            }

            /// Run `grain` as a pinned grain serving every key, reading
            /// `backlog`.
            pub(crate) fn pinned_task<G, S>(
                silo: &'static S,
                grain: G,
                backlog: Backlog<Of<G>, S, <Of<G> as GrainInterface>::Request>,
            ) -> $task
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
                Key<G>: Hash,
                $($extra)*
            {
                Box::pin(fatal(Of::<G>::NAME, run_pinned::<G, S>(silo, None, grain, backlog)))
            }

            /// Start the activator of `G`'s interface once the silo is
            /// shared, serve it to other silos once the silo joins a
            /// cluster, and build the host that reaches it.
            fn activated<G, S>(
                boot: &mut Boot<S>,
                activate: Activate<Of<G>, S, $task, Mail<Of<G>, S>>,
                mode: Mode,
                config: &HostConfig,
            ) -> Host<Of<G>, S, Mail<Of<G>, S>>
            where
                G: teatro::Grain,
                S: Route<Of<G>>,
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, $task>,
                Key<G>: Hash + Send,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
            {
                <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, $task>>::activated(boot);
                let handover = <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, $task>>::handover();
                activator_host::<Of<G>, S>(boot, activate, placed::<G, S>(), mode, config, handover)
            }

            /// An activation of a grain this silo never runs.
            fn never<I: GrainInterface, S: Route<I>>(
                _: &'static S,
                _: I::Key,
                _: Inbox<I, S, Mail<I, S>>,
                _: Lineage<S>,
            ) -> $task {
                Box::pin(async {})
            }

            /// Where a silo that never runs grains of `I` may run them.
            fn nowhere<I: GrainInterface, S: Silo>() -> Places<I, S> {
                Places { allows: |_, _| false, eligible: |_, _, _| Vec::new() }
            }

            /// Reach grains of `I` that other silos host: the silo runs
            /// none of them, serves none to other silos, and sends every
            /// message to the silo the directory names. Without a network,
            /// messages to them are handed back undelivered.
            pub fn host_remote<I, S>(boot: &mut Boot<S>, config: HostConfig) -> Host<I, S, Mail<I, S>>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
                $($handback)*
            {
                boot.route(crate::attempt::$flavor::carried_away::<I, S>);
                activator_host::<I, S>(boot, never::<I, S>, nowhere::<I, S>(), Mode::Remote, &config, None)
            }

            /// Start an activator that finds grains of `I` on other silos and
            /// runs none, for a host that pins others.
            fn finder<I, S>(
                boot: &mut Boot<S>,
                config: &HostConfig,
            ) -> crate::host::Mailbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                start_activator::<I, S>(boot, never::<I, S>, nowhere::<I, S>(), Mode::Remote, config).0
            }

            impl<S, I> Seeks<S, I, $task> for Anywhere
            where
                Self: Serves<S, I, $task>,
                I: GrainInterface<Key: Hash>,
                S: Route<I, Mail = <I as GrainInterface>::Request> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                fn elsewhere(
                    boot: &mut Boot<S>,
                    config: &HostConfig,
                ) -> Option<crate::host::Mailbox<crate::ActivatorApi<I, S>, S>> {
                    Some(finder::<I, S>(boot, config))
                }
            }

            impl<S, I> Seeks<S, I, $task> for Worker
            where
                Self: Serves<S, I, $task>,
                I: GrainInterface<Key: Hash>,
                S: Route<I, Mail = <I as GrainInterface>::Request> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                fn elsewhere(
                    boot: &mut Boot<S>,
                    config: &HostConfig,
                ) -> Option<crate::host::Mailbox<crate::ActivatorApi<I, S>, S>> {
                    Some(finder::<I, S>(boot, config))
                }
            }

            impl<S, I, C> Seeks<S, I, $task> for NextTo<C>
            where
                Self: Serves<S, I, $task>,
                I: GrainInterface<Key: Hash>,
                S: Route<I, Mail = <I as GrainInterface>::Request> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($interface)*
            {
                fn elsewhere(
                    boot: &mut Boot<S>,
                    config: &HostConfig,
                ) -> Option<crate::host::Mailbox<crate::ActivatorApi<I, S>, S>> {
                    Some(finder::<I, S>(boot, config))
                }
            }

            /// Refuse to start a silo that sends to `G` through a persistent
            /// channel when `G` keeps nothing of what it settled.
            fn settles<G, S>(
                silo: &'static S,
            ) -> Result<Option<crate::channel::Routed<S>>, crate::host::NotStarted>
            where
                G: Virtual,
                S: Route<Of<G>>,
            {
                let routed = Route::<Of<G>>::channel(silo).is_some();
                if routed && fatal_call(Of::<G>::NAME, || G::default().settled().is_none()) {
                    return Err(crate::host::NotStarted::Unsettled { interface: Of::<G>::NAME });
                }
                Ok(None)
            }

            /// Host virtual grains of type `G`: activated on demand by an
            /// activator grain, where their placement allows, started by the
            /// silo's spawner grain, and persisted through its
            /// `StoreApi<G>`.
            ///
            /// What a grain's state does when the grain is next activated on
            /// another silo depends on that store. If the silos share it, as
            /// they do a NATS key-value bucket, the grain loads what it
            /// saved. If each silo has its own, as with
            /// [`MemoryStores`](crate::MemoryStores), the grain starts from
            /// `Default` there and its stored value waits on the old silo.
            /// This holds after a drain, a fence, a crash and an idle
            /// retirement, because a retired activation releases its claim
            /// and the next message may activate the grain on another silo.
            /// Grains that cannot leave their silo are not affected.
            ///
            /// A grain placed [`NextTo`](teatro::NextTo) a capability is only
            /// activated for keys the silo pins that capability for;
            /// messages to other keys are handed back undelivered.
            ///
            /// Once the silo joins a cluster with [`network`], it serves
            /// the grains to other silos: it advertises those its placement
            /// allows it to host, and decodes the requests for them that
            /// its links receive with the silo's codec, which must
            /// therefore decode every message of the interface that may
            /// cross silos.
            ///
            /// The silo's route of `G`'s interface carries `G`'s mailbox:
            /// a grain deriving `Interfaces` is routed `as Grain`, so that
            /// the silo decodes every message the grain stores for itself.
            pub fn host_virtual<G, S>(
                boot: &mut Boot<S>,
                config: HostConfig,
            ) -> Host<Of<G>, S, Mail<Of<G>, S>>
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>, Mail = G::Mailbox>
                    + Route<StoreApi<G>>
                    + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, $task>,
                Key<G>: Hash + Send,
                GrainId<Of<G>>: Hash,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
                $($stored)*
                $($handback)*
            {
                boot.route(settles::<G, S>);
                let host = activated::<G, S>(boot, activate_virtual::<G, S>, Mode::PerKey, &config);
                boot.on_retire(drain::<Of<G>, S>);
                host
            }

            /// The one turn of a stateless activation, which the silo's drains
            /// wait for through `ending`, unless somebody awaits its reply: who
            /// waits on this silo learns of a loss, and the drain waits for
            /// replies to other silos already.
            async fn run_stateless<G, S>(
                silo: &'static S,
                mut inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
                ending: Ending<S>,
            )
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                G::Mailbox: From<Mail<Of<G>, S>>,
                S: Route<Of<G>>,
            {
                let Some(envelope) = ChannelsOf::<S>::recv(&mut inbox).await else {
                    return;
                };
                let _held_while_the_turn_runs = envelope.sink.unwatched().then_some(ending);
                if envelope.is_attempt() {
                    return envelope.decline_attempt(Unrunnable::Unsaved);
                }
                let envelope: Turn<G, S> = envelope.into_mailbox();
                if envelope.expired(silo) || G::access(&envelope.request) == Access::Write {
                    refuse(silo, envelope);
                    return;
                }
                let grain = fatal_call(Of::<G>::NAME, G::default);
                turn!(silo, envelope, query_turn(silo, &grain, envelope)).await;
            }

            fn activate_stateless<G, S>(
                silo: &'static S,
                _key: Key<G>,
                inbox: Inbox<Of<G>, S, Mail<Of<G>, S>>,
                lineage: Lineage<S>,
            ) -> $task
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                G::Mailbox: From<Mail<Of<G>, S>>,
                S: Route<Of<G>> + Route<SpawnApi<$task>>,
                $($extra)*
                $($activated)*
            {
                Box::pin(fatal(Of::<G>::NAME, run_stateless::<G, S>(silo, inbox, Ending(lineage.done))))
            }

            /// Host stateless grains of type `G`: a fresh activation for
            /// every request, started through the silo's spawner grain,
            /// never stored. Once the silo joins a cluster, it serves them
            /// to other silos, as [`host_virtual`] does.
            ///
            /// The silo's route of `G`'s interface carries `G`'s mailbox:
            /// a grain deriving `Interfaces` is routed `as Grain`, so that
            /// the silo decodes every message the grain stores for itself.
            pub fn host_stateless<G, S>(
                boot: &mut Boot<S>,
                config: HostConfig,
            ) -> Host<Of<G>, S, Mail<Of<G>, S>>
            where
                G: Stateless + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Route<Of<G>, Mail = G::Mailbox>
                    + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, $task>,
                Key<G>: Hash + Send,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
            {
                boot.route(crate::attempt::unsettled::<Of<G>, S>);
                activated::<G, S>(
                    boot,
                    activate_stateless::<G, S>,
                    Mode::PerRequest,
                    &config,
                )
            }

            async fn run_pinned<G, S>(
                silo: &'static S,
                key: Option<Key<G>>,
                mut grain: G,
                mut backlog: Backlog<Of<G>, S, <Of<G> as GrainInterface>::Request>,
            ) where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let mut held = key.and_then(|key| {
                    fatal_call(Of::<G>::NAME, G::activated).map(|request| {
                        let envelope = Envelope::request(key, request, Some(ACTIVATED));
                        (backlog.take(&envelope), envelope)
                    })
                });
                loop {
                    let (ticket, envelope) = match held.take() {
                        Some(held) => held,
                        None => match poll_fn(|cx| backlog.poll_next(cx)).await {
                            Some((ticket, envelope)) => (ticket, envelope.into_mailbox()),
                            None => return,
                        },
                    };
                    if envelope.is_attempt() {
                        envelope.decline_attempt(Unrunnable::Unsaved);
                        backlog.finish(ticket);
                        continue;
                    }
                    if envelope.expired(silo) {
                        refuse(silo, envelope);
                        backlog.finish(ticket);
                        continue;
                    }
                    if G::access(&envelope.request) == Access::Read {
                        held = read_batch(silo, &grain, (ticket, envelope), &mut backlog).await;
                        continue;
                    }
                    let mut turn =
                        pin!(turn!(silo, envelope, unstored_turn(silo, &mut grain, envelope)));
                    let _outcome_is_the_callers = poll_fn(|cx| {
                        backlog.hear(cx);
                        turn.as_mut().poll(cx)
                    })
                    .await;
                    backlog.finish(ticket);
                }
            }

            /// Host pinned grains, each serving the grain of its key, and
            /// started once the silo is shared. Once the silo joins a
            /// cluster, it serves them to other silos, advertising their
            /// keys, unless their interface is placed
            /// [`SiloOnly`](teatro::SiloOnly), as [`Serves`] tells.
            ///
            /// Messages for other keys go to the silo that pins them, which
            /// the directory names, as from a silo that reaches the interface
            /// with [`host_remote`]; [`Seeks`] tells what that asks for. It
            /// takes one task more on a silo in a cluster. A silo without a
            /// network hands such messages back at once, as does any silo for
            /// an interface placed [`SiloOnly`](teatro::SiloOnly).
            pub fn pin<G, S>(
                boot: &mut Boot<S>,
                config: HostConfig,
                grains: impl IntoIterator<Item = (Key<G>, G)>,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, $task>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, $task>>::pinned(boot);
                let elsewhere = <<Of<G> as GrainInterface>::Placement as Seeks<S, Of<G>, $task>>::elsewhere(boot, &config);
                let mut keys = HashMap::new();
                let mut lanes = Lanes::default();
                for (key, grain) in grains {
                    let (mailbox, lane, backlog) = Backlog::open(config.mailbox, boot.asks());
                    keys.insert(key.clone(), mailbox);
                    lanes.keys.extend(lane.map(|lane| (key.clone(), lane)));
                    spawn_at_boot(boot, move |silo| {
                        Box::pin(fatal(Of::<G>::NAME, run_pinned::<G, S>(silo, Some(key), grain, backlog)))
                    });
                }
                Host::pinned_beside(keys, elsewhere).with_lanes(lanes)
            }

            /// Host one pinned grain serving every key of its interface,
            /// started once the silo is shared. Once the silo joins a
            /// cluster, it serves the grain to other silos, for every key,
            /// unless its interface is placed
            /// [`SiloOnly`](teatro::SiloOnly), as [`Serves`] tells.
            pub fn pin_all<G, S>(
                boot: &mut Boot<S>,
                config: HostConfig,
                grain: G,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                <Of<G> as GrainInterface>::Placement: Serves<S, Of<G>, $task>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, $task>>::pinned(boot);
                let (mailbox, lane, backlog) = Backlog::open(config.mailbox, boot.asks());
                spawn_at_boot(boot, move |silo| pinned_task::<G, S>(silo, grain, backlog));
                let lanes = Lanes { any: lane, ..Lanes::default() };
                Host::pinned(HashMap::new(), Some(mailbox)).with_lanes(lanes)
            }

            /// A virtual grain that [`host_virtual`] can host on silo `S`:
            /// the bound that lets code generic over the grain host it.
            pub trait HostVirtual<S: Silo>: Sized {
                /// The interface of the grain.
                type Interface: GrainInterface;

                /// What the silo's route of the grain's interface carries.
                type Mail: 'static;

                /// See [`host_virtual`].
                fn host(
                    boot: &mut Boot<S>,
                    config: HostConfig,
                ) -> Host<Self::Interface, S, Self::Mail>;
            }

            impl<G, S> HostVirtual<S> for G
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>, Mail = G::Mailbox>
                    + Route<StoreApi<G>>
                    + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                <Of<G> as GrainInterface>::Placement: Placed<S, Of<G>> + Serves<S, Of<G>, $task>,
                Key<G>: Hash + Send,
                GrainId<Of<G>>: Hash,
                CodecOf<S>: Encode<Key<G>> + Decode<Key<G>>,
                $($extra)*
                $($activated)*
                $($stored)*
                $($handback)*
            {
                type Interface = Of<G>;
                type Mail = Mail<Of<G>, S>;

                fn host(boot: &mut Boot<S>, config: HostConfig) -> Host<Of<G>, S, Mail<Of<G>, S>> {
                    host_virtual::<G, S>(boot, config)
                }
            }

            /// A pinned grain that [`pin_all`] can host on silo `S`: the
            /// bound that lets code generic over the grain host it.
            pub trait PinAll<S: Silo>: Sized {
                /// The interface of the grain.
                type Interface: GrainInterface;

                /// See [`pin_all`].
                fn hosted(self, boot: &mut Boot<S>, config: HostConfig) -> Host<Self::Interface, S>;
            }

            impl<G, S> PinAll<S> for G
            where
                G: Pinned + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                <Of<G> as GrainInterface>::Placement: Serves<S, Of<G>, $task>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
            {
                type Interface = Of<G>;

                fn hosted(self, boot: &mut Boot<S>, config: HostConfig) -> Host<Of<G>, S> {
                    pin_all::<G, S>(boot, config, self)
                }
            }

            /// Host virtual grains of type `G`, as [`host_virtual`] does,
            /// together with their store: the grain `stores` hands out for
            /// `G`, pinned to serve the [`StoreApi<G>`] of every key.
            ///
            /// The silo routes the interface of `G` and its `StoreApi`
            /// through the two hosts returned.
            ///
            /// The store `stores` hands out decides whether the state of a
            /// grain follows it to another silo: it does only if the silos
            /// share the store, and not with [`MemoryStores`](crate::MemoryStores)
            /// or a database of one silo. See [`host_virtual`]. Whether the
            /// store outlives the silo is known to its grains through
            /// [`Host::store_outlives_silo`](crate::Host::store_outlives_silo).
            pub fn host_stored<G, S, P>(
                boot: &mut Boot<S>,
                config: StoredConfig,
                stores: P,
            ) -> Stored<G, S, G::Mail>
            where
                G: Virtual + HostVirtual<S, Interface = Of<G>>,
                S: Silo,
                P: Stores<G, Grain: PinAll<S, Interface = StoreApi<G>>>,
            {
                let grains = G::host(boot, config.grains).stored(stores.outlives_silo());
                let store = stores.grain().hosted(boot, config.store);
                Stored { grains, store }
            }

            /// Host a pool of up to [`PoolConfig::members`] grains of type
            /// `G` for each key in `keys`, started once the silo is shared.
            ///
            /// The requests of a key queue in one mailbox, and an idle
            /// member takes the next one, answering its caller itself. A
            /// request that finds no member idle starts one while the pool
            /// has room, and otherwise waits. A member is built with
            /// `Default` and runs [`Activated`](teatro::Activated) first,
            /// when its grain asks to; if that turn fails, the request that
            /// started it is answered with no reply and the next one tries
            /// again. Members stay whatever their later turns return.
            ///
            /// Once the silo joins a cluster, it serves the pools to other
            /// silos, advertising their keys, unless their interface is
            /// placed [`SiloOnly`](teatro::SiloOnly), as [`Serves`] tells.
            /// Messages for other keys go to the silo that pools them, as
            /// [`pin`](fn@pin) tells.
            pub fn pool<G, S>(
                boot: &mut Boot<S>,
                config: PoolConfig,
                keys: impl IntoIterator<Item = Key<G>>,
            ) -> Host<Of<G>, S>
            where
                G: Pinned + Default + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                <Of<G> as GrainInterface>::Placement: Seeks<S, Of<G>, $task>,
                S: Silo,
                S::Binding: $spawn,
                Key<G>: Hash,
                $($extra)*
                $($pool)*
            {
                <<Of<G> as GrainInterface>::Placement as Serves<S, Of<G>, $task>>::pinned(boot);
                let elsewhere = <<Of<G> as GrainInterface>::Placement as Seeks<S, Of<G>, $task>>::elsewhere(boot, &config.elsewhere());
                let mut mailboxes = HashMap::new();
                let mut lanes = Lanes::default();
                for key in keys {
                    let (mailbox, lane, backlog) = Backlog::open(config.mailbox, boot.asks());
                    mailboxes.insert(key.clone(), mailbox);
                    lanes.keys.extend(lane.map(|lane| (key.clone(), lane)));
                    spawn_at_boot(boot, move |silo| {
                        Box::pin(fatal(Of::<G>::NAME, run_pool::<G, S>(silo, key, config.members, backlog)))
                    });
                }
                Host::pinned_beside(mailboxes, elsewhere).with_lanes(lanes)
            }

            /// The pool of grain `key`: hands each request in `backlog` to an
            /// idle member, or to a new one while fewer than `members` are
            /// alive, until the silo stops and the busy members are done.
            async fn run_pool<G, S>(
                silo: &'static S,
                key: Key<G>,
                members: NonZeroUsize,
                mut backlog: Backlog<Of<G>, S, <Of<G> as GrainInterface>::Request>,
            ) where
                G: Default + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let mut idle = Vec::new();
                let mut busy = FuturesUnordered::new();
                let mut open = true;
                loop {
                    if !open && busy.is_empty() {
                        return;
                    }
                    let room = !idle.is_empty() || idle.len() + busy.len() < members.get();
                    let next = poll_fn(|cx| {
                        if let Poll::Ready(Some(ended)) = busy.poll_next_unpin(cx) {
                            return Poll::Ready(Either::Left(ended));
                        }
                        if open && room {
                            return backlog.poll_next(cx).map(Either::Right);
                        }
                        backlog.hear(cx);
                        Poll::Pending
                    })
                    .await;
                    match next {
                        Either::Left((ticket, member)) => {
                            backlog.finish(ticket);
                            idle.extend(member);
                        }
                        Either::Right(None) => open = false,
                        Either::Right(Some((ticket, envelope))) => {
                            if envelope.is_attempt() {
                                envelope.decline_attempt(Unrunnable::Unsaved);
                                backlog.finish(ticket);
                                continue;
                            }
                            let envelope: Turn<G, S> = envelope.into_mailbox();
                            if envelope.expired(silo) {
                                refuse(silo, envelope);
                                backlog.finish(ticket);
                                continue;
                            }
                            let member = idle
                                .pop()
                                .map_or_else(|| (fatal_call(Of::<G>::NAME, G::default), Some(key.clone())), |grain| (grain, None));
                            busy.push(serve::<G, S>(silo, member, envelope).map(move |member| (ticket, member)));
                        }
                    }
                }
            }

            /// One turn of a pool member on `envelope`, after starting it as
            /// the grain of its key when it is new. Hands the member back,
            /// unless it failed to start, which refuses the request: no turn
            /// of it ran.
            async fn serve<G, S>(
                silo: &'static S,
                (mut grain, new): (G, Option<Key<G>>),
                envelope: Turn<G, S>,
            ) -> Option<G>
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                if let Some(key) = new
                    && let Some(request) = fatal_call(Of::<G>::NAME, G::activated)
                {
                    let first = Envelope::request(key, request, Some(ACTIVATED));
                    if !turn!(silo, first, unstored_turn(silo, &mut grain, first)).await {
                        refuse(silo, envelope);
                        return None;
                    }
                }
                if G::access(&envelope.request) == Access::Read {
                    turn!(silo, envelope, query_turn(silo, &grain, envelope)).await;
                } else {
                    let _outcome_is_the_callers =
                        turn!(silo, envelope, unstored_turn(silo, &mut grain, envelope)).await;
                }
                Some(grain)
            }

            /// Run the write turn of `envelope` on `grain`, which is never
            /// saved, and answer its sender; whether the handler succeeded.
            async fn unstored_turn<G, S>(silo: &'static S, grain: &mut G, envelope: Turn<G, S>) -> bool
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let deadline = envelope.deadline();
                let Envelope { key, request, sink, .. } = envelope;
                let (handled, reply) =
                    handle(silo, grain, GrainId::new(key), request, deadline, &sink).await;
                sink.complete(reply);
                handled.is_ok()
            }

            /// Host the silo's spawner grain, which starts every activation
            /// of grains hosted with this flavor.
            pub fn spawner<S>(
                boot: &mut Boot<S>,
                config: HostConfig,
            ) -> Host<SpawnApi<$task>, S>
            where
                S: Silo,
                S::Binding: $spawn,
                Spawner<$task>: $dispatch<Cx<S, SpawnApi<$task>>, Responder<S, SpawnApi<$task>>>,
                $($spawner)*
            {
                let (mailbox, lane, backlog) = Backlog::open(config.mailbox, boot.asks());
                spawn_at_boot(boot, move |silo| {
                    Box::pin(fatal("the spawner", run_pinned::<Spawner<$task>, S>(silo, None, Spawner::default(), backlog)))
                });
                let lanes = Lanes { any: lane, ..Lanes::default() };
                Host::pinned(HashMap::new(), Some(mailbox)).with_lanes(lanes)
            }
        }
    };
}

flavor!(
    "Hosting grains that implement [`LocalDispatch`](teatro::runtime::LocalDispatch), \
     on the current thread.",
    local,
    LocalDispatch,
    SpawnLocal::spawn_local,
    crate::binding::LocalTask,
    crate::flavor::Local,
    [],
    [],
    [],
    [],
    [],
    [],
    [],
    []
);

flavor!(
    "Hosting grains that implement [`Dispatch`](teatro::runtime::Dispatch), on any thread.",
    shared,
    Dispatch,
    Spawn::spawn,
    crate::binding::SendTask,
    crate::flavor::Shared,
    [
        S: Sync,
        <S::Binding as Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        crate::host::Asks<S>: Send,
        Done<S>: Send,
        Finished<S>: Send,
        Inbox<Of<G>, S>: Send,
        Key<G>: Send + Sync,
        <Of<G> as GrainInterface>::Request: Send,
        <G as teatro::Grain>::Error: Send,
        Host<Of<G>, S>: Sync,
        crate::host::Mailbox<Of<G>, S>: Send,
    ],
    [
        Mail<Of<G>, S>: Send,
        Envelope<Of<G>, S, Mail<Of<G>, S>>: Send,
        crate::host::Resolution<Of<G>, S, Mail<Of<G>, S>>: Send,
        Inbox<Of<G>, S, Mail<Of<G>, S>>: Send,
        Host<Of<G>, S, Mail<Of<G>, S>>: Sync,
        crate::host::Mailbox<Of<G>, S, Mail<Of<G>, S>>: Send,
        Inbox<crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>>, S>: Send,
        Activator<Of<G>, S, crate::binding::SendTask, Mail<Of<G>, S>>: Send + Sync,
        Done<S>: Send,
        Stop<S>: Send,
        crate::host::Stopper<S>: Send,
        Finished<S>: Send,
        crate::host::DeadlineSender<S>: Send,
        crate::host::DeadlineReceiver<S>: Send,
        crate::host::StandingReceiver<S>: Send,
        crate::host::Resolver<Of<G>, S, Mail<Of<G>, S>>: Send,
        Ask<S>: Send,
        Asker<S>: Send,
        crate::Offer<Of<G>, S, Mail<Of<G>, S>>: Send,
        <ChannelsOf<S> as Channels>::Receiver<Parked<Of<G>, S, Mail<Of<G>, S>>>: Send,
        Envelope<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        Envelope<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
        crate::host::Mailbox<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
        crate::host::Resolution<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Resolver<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        <crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>> as GrainInterface>::Request: Send,
        crate::host::Mailbox<crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>>, S>: Send + Sync,
        ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>>, S>: Send,
        Envelope<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
    ],
    [
        S: Sync,
        crate::host::Asks<S>: Send,
        Done<S>: Send,
        Finished<S>: Send,
        Inbox<SpawnApi<crate::binding::SendTask>, S>: Send,
        crate::host::Mailbox<SpawnApi<crate::binding::SendTask>, S>: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
    ],
    [
        ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        crate::host::Mailbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        Ask<S>: Send,
        Asker<S>: Send,
        I::Key: Send,
        Envelope<I, S, Mail<I, S>>: Send,
        crate::host::Resolution<I, S, Mail<I, S>>: Send,
        crate::host::Resolver<I, S, Mail<I, S>>: Send,
    ],
    [
        ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
        Envelope<crate::ActivatorApi<StoreApi<G>, S, Mail<StoreApi<G>, S>>, S>: Send,
        crate::host::Mailbox<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<StoreApi<G>, S, Mail<StoreApi<G>, S>>, S>: Send,
        crate::host::Resolution<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
        crate::host::Resolver<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
        Key<G>: Send,
    ],
    [
        S: Sync,
        <S::Binding as Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        crate::host::Asks<S>: Send,
        Mail<I, S>: Send,
        Envelope<I, S, Mail<I, S>>: Send,
        crate::host::Resolution<I, S, Mail<I, S>>: Send,
        Inbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        Inbox<I, S, Mail<I, S>>: Send,
        Activator<I, S, crate::binding::SendTask, Mail<I, S>>: Send + Sync,
        Done<S>: Send,
        Stop<S>: Send,
        crate::host::Stopper<S>: Send,
        Finished<S>: Send,
        crate::host::DeadlineSender<S>: Send,
        crate::host::DeadlineReceiver<S>: Send,
        I::Key: Send,
        crate::host::StandingReceiver<S>: Send,
        crate::host::Resolver<I, S, Mail<I, S>>: Send,
        crate::host::Mailbox<I, S, Mail<I, S>>: Send,
        Ask<S>: Send,
        Asker<S>: Send,
        crate::Offer<I, S, Mail<I, S>>: Send,
        <ChannelsOf<S> as Channels>::Receiver<Parked<I, S, Mail<I, S>>>: Send,
        Envelope<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        Envelope<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
        crate::host::Mailbox<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
        crate::host::Resolution<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Resolver<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
        <crate::ActivatorApi<I, S, Mail<I, S>> as GrainInterface>::Request: Send,
        crate::host::Mailbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send + Sync,
        ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        Envelope<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
    ],
    [
        G: Send,
    ],
    [
        S: Sync,
        <S::Binding as Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        crate::host::Mailbox<crate::cluster::CallsApi<S>, S>: Send,
        Envelope<crate::cluster::CallsApi<S>, S>: Send,
        crate::host::Mailbox<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
        Envelope<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
    ]
);
