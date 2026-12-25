//! Frames for grains of interfaces this silo does not serve, or that live
//! elsewhere: sending them on, and keeping the calls that came back.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::time::Duration;

use duplicate::duplicate;
use hashbrown::HashMap;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::system::CallId;
use teatro::system::Continuation;
use teatro::system::DirectoryApi;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Retry;
use teatro::system::SpawnApi;
use teatro::system::Transmit;

use super::Admits;
use super::Attempt;
use super::Joins;
use super::alarm::Alarm;
use super::membership::ask_directory;
use super::receipts::answers_for;
use super::receipts::decline;
use super::receipts::gave_up;
use super::receipts::lose;
use super::receipts::lose_returned;
use super::receipts::need_of;
use super::receipts::outcome_frame;
use super::receipts::took;
use super::receipts::turn_until;
use crate::binding::Binding;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CallsApi;
use crate::cluster::Found;
use crate::cluster::Loss;
use crate::cluster::Network;
use crate::cluster::PeerOf;
use crate::cluster::found;
use crate::cluster::links;
use crate::delivery;
use crate::delivery::Delivery;
use crate::delivery::Handed;
use crate::delivery::Need;
use crate::delivery::Times;
use crate::delivery::Turn;
use crate::delivery::confirmed_by;
use crate::flavor::Job;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::SendSilo;
use crate::flavor::Shared;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::held_back::HeldBack;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Hold;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::Owed;
use crate::host::ReceiptSender;
use crate::host::Relocate;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Sink;
use crate::spawner::spawn_detached;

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

/// The silos but `me` that `located` names.
fn others<P: Clone + PartialEq>(located: &Located<P>, me: &P) -> Vec<P> {
    let named = match located {
        Located::At(peer) => core::slice::from_ref(peer),
        Located::Among(peers) => peers,
        Located::Draining | Located::Nowhere => &[],
    };
    named.iter().filter(|peer| *peer != me).cloned().collect()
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

/// The frame answering call `id` described by `header`.
pub(super) fn answer_frame<S: Silo>(
    header: Header,
    id: u64,
    reply: Result<BufferOf<S>, CallError>,
) -> Frame<BufferOf<S>, PeerOf<S>> {
    let (kind, payload) = match reply {
        Ok(reply) => (Kind::Reply(id), reply),
        Err(error) => (Kind::NoReply(id, error), BufferOf::<S>::from(Vec::new())),
    };
    Frame {
        header: Header {
            kind,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            ..header
        },
        key: BufferOf::<S>::from(Vec::new()),
        payload,
        continuation: None,
        peer: None,
        id: None,
    }
}

/// Wait as long as a frame this silo retries waits before it is
/// delivered again, and the silo's
/// [`fenced_retry`](crate::ClusterConfig::fenced_retry) at
/// least; why the frame is given up when `deadline` came first.
pub(super) async fn rest<S: Silo>(
    silo: &SiloHandle<S>,
    attempt: Attempt,
    deadline: Option<Duration>,
) -> Result<(), Loss> {
    let Attempt::Again { wait, loss, .. } = attempt else {
        return Ok(());
    };
    let until = deadline.unwrap_or(Duration::MAX);
    if delivery::wait_out(silo, wait, until).await {
        Ok(())
    } else {
        Err(loss)
    }
}

/// What hands `frame` to the link to `peer`, or to the silo's own ingress when
/// `peer` is this silo, telling `receipt` whether that took it.
pub(super) struct Sending<S: Silo> {
    peer: PeerOf<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    receipt: Sink<S>,
    silo: Waiting<S>,
}

impl<F: Admits<S>, S: Silo> Job<F> for Sending<S> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            peer,
            frame,
            receipt,
            silo,
        } = self;
        async move {
            let Some(silo) = &silo.hold() else { return };
            if silo.network().is_some_and(|network| network.me == peer) {
                let _ingress_has_it = Delivery::<F>::reroute(silo, frame, receipt).await;
                return;
            }
            let _refused_or_sent =
                Delivery::<F>::to_pinned(silo, links::<S>, peer, frame, None, |key, frame| {
                    Envelope::new(key, Transmit(frame).into(), receipt, None)
                })
                .await;
        }
    }
}

/// What [sends on](Relay::relayed) `frame`.
pub(super) struct Relaying<S: Silo> {
    from: PeerOf<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    receipt: Sink<S>,
    attempt: Attempt,
    learns: Option<Relocate<S>>,
    times: Times,
    held: Hold<S>,
    silo: Waiting<S>,
}

impl<F: Joins<S>, S: Silo> Job<F> for Relaying<S> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            from,
            frame,
            receipt,
            attempt,
            learns,
            times,
            held,
            silo,
        } = self;
        let going = (attempt, times, learns);
        Relay::<F, S>::relayed(silo, from, frame, receipt, going, held)
    }
}

duplicate! {
    [
        job;
        [Sending];
        [Relaying];
    ]
    impl<S> Makes<job<S>> for Shared
    where
        S: SendSilo,
        ChannelsOf<S>: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReceiptSender<S>: Send,
        ReplyReceiver<S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Mailbox<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    {
        fn task(task: job<S>) -> SendTask {
            Box::pin(Job::<Self>::run(task))
        }
    }
}

/// How a silo `S` of flavour `F` sends on the frames it does not deliver
/// itself.
pub(super) struct Relay<F, S>(PhantomData<(F, S)>);

impl<F: Joins<S>, S: Silo> Relay<F, S> {
    /// Hand `frame` to the link to `peer`, saying what is left of its
    /// `times`, and wait until it took or refused it, for as long as
    /// they say. What is offered comes with its `turn`, which is left
    /// there when it did not leave.
    async fn transmit(
        silo: &SiloHandle<S>,
        peer: PeerOf<S>,
        mut frame: Frame<BufferOf<S>, PeerOf<S>>,
        times: Times,
        turn: &mut Option<Turn<S>>,
    ) -> Handed {
        let now = silo.binding().now();
        times.stamp(now, &mut frame.header);
        let until = delivery::until::<S>(silo, times.waits_until());
        let confirmed_by = confirmed_by(now, times.gives_up, times.ends);
        Delivery::<F>::hand(silo, peer, frame, until, confirmed_by, turn).await
    }

    /// [`transmit`](Self::transmit) `frame` to `holder`, which this silo knows to
    /// hold the grain `at`; when its link never confirmed taking the
    /// frame, the silo forgets that.
    pub(super) async fn transmit_to<I>(
        silo: &SiloHandle<S>,
        (holder, at): (PeerOf<S>, I::Key),
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        times: Times,
        turn: &mut Option<Turn<S>>,
    ) -> Handed
    where
        I: GrainInterface<Key: Hash>,
        S: Route<I>,
        F: Reaches<I, S, Mail<I, S>>,
    {
        let handed = Self::transmit(silo, holder.clone(), frame, times, turn).await;
        if handed == Handed::Unconfirmed {
            Delivery::<F>::evict::<I, S>(silo, at, holder, times.ends.and(times.gives_up)).await;
        }
        handed
    }

    /// Send on to `holder` a request whose grain moved there, unless
    /// it was forwarded too often already, and tell the silo that
    /// sent it first where the grain lives. What was offered here is sent on
    /// without leave to wait. Fails with why it did not go when `holder`, known
    /// to hold the grain `at`, did not take it.
    pub(super) async fn forward<I>(
        silo: &SiloHandle<S>,
        origin: PeerOf<S>,
        (holder, at): (PeerOf<S>, I::Key),
        mut frame: Frame<BufferOf<S>, PeerOf<S>>,
        times: Times,
    ) -> Result<(), Loss>
    where
        I: GrainInterface<Key: Hash>,
        S: Route<I> + Route<SpawnApi<F::Boxed<()>>>,
        F: Reaches<I, S, Mail<I, S>>,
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
        let _spawner_full = spawn_detached(
            silo,
            Self::send_frame(silo, origin.clone(), notice, Sink::nobody()),
        );
        frame.header.hops += 1;
        frame.peer = Some(origin);
        let times = Times {
            leave: None,
            ..times
        };
        match Self::transmit_to::<I>(silo, (holder, at), frame, times, &mut None).await {
            Handed::Taken => Ok(()),
            Handed::Unconfirmed => Err(Loss::Lost),
            Handed::Busy | Handed::Refused => Err(Loss::Unreachable),
        }
    }

    /// A task handing `frame` to the link to `peer`, or to the silo's own
    /// ingress when `peer` is this silo, telling `receipt` whether that took
    /// it.
    pub(super) fn send_frame(
        silo: &SiloHandle<S>,
        peer: PeerOf<S>,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        receipt: Sink<S>,
    ) -> F::Boxed<()> {
        F::task(Sending {
            peer,
            frame,
            receipt,
            silo: silo.waiting(),
        })
    }

    /// A task [sending on](Self::relayed) `frame`, whose time runs from now on,
    /// however long the task waits for room before it runs. When this silo
    /// retries it, `learns` hears where the directory says its grain is.
    pub(super) fn relay(
        silo: &SiloHandle<S>,
        from: PeerOf<S>,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        receipt: Sink<S>,
        (attempt, learns): (Attempt, Option<Relocate<S>>),
        held: Hold<S>,
    ) -> F::Boxed<()>
    where
        F: Makes<Relaying<S>>,
    {
        let origin = frame.peer.as_ref().unwrap_or(&from);
        let times = attempt.times(silo, &frame.header, origin);
        F::task(Relaying {
            from,
            frame,
            receipt,
            attempt,
            learns,
            times,
            held,
            silo: silo.waiting(),
        })
    }

    /// Send on a frame for a grain of an interface this silo does
    /// not serve to the silo the directory names for it, unless its
    /// `times` are [over](Self::overdue) already. The peer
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
    async fn relayed(
        silo: Waiting<S>,
        from: PeerOf<S>,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        receipt: Sink<S>,
        (attempt, times, learns): (Attempt, Times, Option<Relocate<S>>),
        held: Hold<S>,
    ) {
        let Some(silo) = silo.hold() else { return };
        let silo = &silo;
        // Dropped before the silo, which hears of a frame that is given up.
        let (receipt, held) = (receipt, held);
        if times.over(silo.binding().now()) {
            return Self::overdue(silo, from, frame, (attempt, times), (receipt, held)).await;
        }
        let receipt = answers_for(receipt);
        let header = frame.header;
        let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
        let need = need_of::<S>(&frame);
        let continuation = frame
            .continuation
            .clone()
            .filter(|_| header.kind == Kind::Send);
        let relayed = if let Attempt::Allowed { .. } = attempt {
            let mut kept = attempt.held_back();
            let mut turn = turn_until(silo, (&header, frame.id), &origin, times.leave);
            match Self::relay_once(
                silo,
                from.clone(),
                frame.clone(),
                times,
                Some((&mut kept, learns)),
                &mut turn,
            )
            .await
            {
                Ok(()) => Ok(()),
                Err((loss, false)) => Err(loss),
                Err((loss, true)) => {
                    let drained = kept.drained();
                    let retry = Retry {
                        from,
                        frame,
                        wait: Duration::ZERO,
                        loss,
                        drained,
                        at_once: false,
                    };
                    Self::keep_again(silo, retry, times, held, turn).await;
                    return took(receipt);
                }
            }
        } else {
            Self::relay_to(silo, from, frame, (attempt, times, learns)).await
        };
        match relayed {
            Ok(()) => took(receipt),
            Err(loss) => {
                Self::abandon(
                    silo,
                    header,
                    origin,
                    continuation,
                    (need, loss),
                    (receipt, held),
                )
                .await;
            }
        }
    }

    /// Give up on `frame`, whose `times` are [over](Times::over) as its
    /// task gets to run, or would be before it is [tried again](rest), and
    /// which reached no grain: a peer that waits on `receipt` hears so and
    /// tells whoever waits, or else this silo [does](Self::abandon). What was
    /// offered gives its turn back.
    pub(super) async fn overdue(
        silo: &SiloHandle<S>,
        from: PeerOf<S>,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        (attempt, times): (Attempt, Times),
        (receipt, held): (Sink<S>, Hold<S>),
    ) {
        let (header, need) = (frame.header, need_of::<S>(&frame));
        let origin = frame.peer.unwrap_or(from);
        if let Attempt::Allowed { .. } = attempt {
            drop(turn_until(silo, (&header, frame.id), &origin, times.leave));
        }
        if receipt.waiter().is_some() {
            return decline(receipt, crate::Declined::Busy);
        }
        let continuation = frame.continuation.filter(|_| header.kind == Kind::Send);
        Self::abandon(
            silo,
            header,
            origin,
            continuation,
            (need, attempt.loss()),
            (receipt, held),
        )
        .await;
    }

    /// Give up as `loss` on the frame described by `header`, sent
    /// first by `origin`, which is [needed](need_of) or not: the silo
    /// hears of it as [`lose`] says, its sender, on `receipt`, that the
    /// silo is done with it, and whoever made a call, or the grain
    /// `continuation` names, that no reply comes and whether the call may
    /// have run, which drains wait for through `held`.
    async fn abandon(
        silo: &SiloHandle<S>,
        header: Header,
        origin: PeerOf<S>,
        continuation: Option<Continuation<BufferOf<S>>>,
        (need, loss): (Need, Loss),
        (receipt, held): (Sink<S>, Hold<S>),
    ) {
        lose(silo, header, Some(origin.clone()), (need, loss), None);
        gave_up(receipt);
        let error = CallError::from(loss);
        if let Some(continuation) = continuation {
            let none = outcome_frame::<S>(continuation, Err(error), header.trace);
            let _ingress_has_it =
                Delivery::<F>::reroute(silo, none, Sink::owing(Owed::to(held.clone(), need))).await;
        }
        if let Kind::Call(id) = header.kind {
            let none = answer_frame::<S>(header, id, Err(error));
            Self::send_frame(silo, origin, none, Sink::owing(Owed::to(held, need))).await;
        }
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
    async fn relay_to(
        silo: &SiloHandle<S>,
        from: PeerOf<S>,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        (attempt, times, learns): (Attempt, Times, Option<Relocate<S>>),
    ) -> Result<(), Loss> {
        if !attempt.again() {
            let relayed = Self::relay_once(silo, from, frame, times, None, &mut None).await;
            return relayed.map_err(|(loss, _)| loss);
        }
        rest(silo, attempt, times.leaves_by()).await?;
        let until = delivery::until::<S>(silo, times.leaves_by());
        let mut kept = attempt.held_back();
        loop {
            let relayed = Self::relay_once(
                silo,
                from.clone(),
                frame.clone(),
                times,
                Some((&mut kept, learns)),
                &mut None,
            )
            .await;
            match relayed {
                Ok(()) => return Ok(()),
                Err((loss, false)) => return Err(loss),
                Err((loss, true)) => {
                    if !delivery::wait_out(silo, Duration::ZERO, until).await {
                        return Err(loss);
                    }
                }
            }
        }
    }

    /// Ask the directory once for the grain of `frame`, and send the
    /// frame on to the silo it names, as [`relay_to`](Self::relay_to) does. Of
    /// several it takes neither this silo nor the one the frame came from while
    /// others are left. A one-way
    /// message that would go back to the silo which sent it on may have
    /// run there, and is lost, however often it was forwarded. `kept`
    /// is given for a frame this silo retries, and takes note of
    /// what keeps it back, which names its loss while the directory
    /// does not answer, beside what hears of the silos the directory named
    /// once the frame left for one of them. Fails with
    /// why it did not leave, and whether it is worth trying again later:
    /// then the `turn` of what is offered is still there.
    async fn relay_once(
        silo: &SiloHandle<S>,
        from: PeerOf<S>,
        mut frame: Frame<BufferOf<S>, PeerOf<S>>,
        times: Times,
        kept: Option<(&mut HeldBack, Option<Relocate<S>>)>,
        turn: &mut Option<Turn<S>>,
    ) -> Result<(), (Loss, bool)> {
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
        let learns = kept.as_ref().and_then(|(_, learns)| *learns);
        let mut named = Vec::new();
        let asked = ask_directory::<F, _, _>(silo, locate, times.gives_up)
            .await
            .map(|located| {
                if learns.is_some() {
                    named = others(&located, &me);
                }
                let about = (header.interface.get(), frame.key.as_ref());
                found(silo, located, about, &[&me, &from])
            });
        let Some((kept, _)) = kept else {
            let holder = match asked {
                Some(Found::At(holder)) if holder != me => holder,
                Some(Found::Draining) => return Err((Loss::Drained, false)),
                _ => return Err((Loss::Unserved, false)),
            };
            if header.kind == Kind::Send && header.hops > 0 && holder == from {
                return Err((Loss::Lost, false));
            }
            if header.hops >= limit {
                return Err((Loss::Forwarded, false));
            }
            frame.header.hops += 1;
            let times = Times {
                leave: None,
                ..times
            };
            return match Self::transmit(silo, holder, frame, times, &mut None).await {
                Handed::Taken => Ok(()),
                Handed::Unconfirmed => Err((Loss::Lost, false)),
                Handed::Busy | Handed::Refused => Err((Loss::Unreachable, false)),
            };
        };
        let holder = match asked {
            Some(Found::At(holder)) if holder != me => holder,
            other => {
                let nowhere = matches!(other, Some(Found::Draining | Found::Nowhere));
                let need = need_of::<S>(&frame);
                let done_without = nowhere
                    && need == Need::Expendable
                    && silo.network().is_some_and(Network::drains);
                let loss = match other {
                    None => kept.loss(Loss::Unreachable),
                    Some(Found::At(_) | Found::Nowhere) if !kept.drained() => Loss::Unserved,
                    Some(_) => {
                        kept.drain();
                        Loss::Drained
                    }
                };
                return Err((loss, kept.drained() && !done_without));
            }
        };
        kept.clear();
        let learns = learns.map(|learns| (learns, frame.key.clone()));
        match Self::transmit(silo, holder, frame, times, turn).await {
            Handed::Taken => {
                if let Some((learns, key)) = learns {
                    let _spawner_full = learns(silo, me, key, named);
                }
                Ok(())
            }
            Handed::Unconfirmed => Err((Loss::Lost, false)),
            Handed::Busy | Handed::Refused => Err((Loss::Unreachable, true)),
        }
    }

    /// Have the ingress keep what `retry` holds again, as it
    /// did not leave, with what is left of its `times`. It still says
    /// whether it was offered. The silo's drains wait for it through
    /// `held` all the while. Its `turn` comes back as the calls grain
    /// hears of it, which keeps its place in the order that way. An ingress
    /// that takes nothing any more, as the silo stopped, keeps nothing either:
    /// then it is [lost](lose_returned).
    pub(super) async fn keep_again(
        silo: &SiloHandle<S>,
        mut retry: Retry<BufferOf<S>, PeerOf<S>>,
        times: Times,
        held: Hold<S>,
        turn: Option<Turn<S>>,
    ) {
        let leave = retry.frame.header.leave;
        let need = need_of::<S>(&retry.frame);
        times.stamp(silo.binding().now(), &mut retry.frame.header);
        retry.frame.header.leave = leave;
        let kept = Delivery::<F>::aside(silo, None, retry, |retry| {
            Envelope::new((), retry.into(), Sink::owing(Owed::to(held, need)), None)
        });
        match kept.await {
            Ok(()) => {
                if let Some(turn) = turn {
                    turn.hand();
                }
            }
            Err(retry) => lose_returned(silo, &retry.from, &retry.frame, retry.loss),
        }
    }
}
