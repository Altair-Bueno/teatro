//! Delivering the frames that arrive for grains of a served interface.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::time::Duration;

use duplicate::duplicate;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::runtime::Acknowledgement;
use teatro::runtime::Decode;
use teatro::runtime::DecodeMail;
use teatro::runtime::DecodeRequest;
use teatro::system::Continuation;
use teatro::system::DirectoryApi;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Retry;
use teatro::system::SpawnApi;
use teatro::system::TraceContext;
use teatro::system::Wanted;

use super::Attempt;
use super::Joins;
use super::Passage;
use super::receipts::answers_for;
use super::receipts::decline;
use super::receipts::give_up;
use super::receipts::need_of;
use super::receipts::outcome_frame;
use super::receipts::respond;
use super::receipts::route_for;
use super::receipts::took;
use super::receipts::turn_until;
use super::relay::Relay;
use super::relay::answer_frame;
use super::relay::rest;
use super::requests::is_peer;
use super::requests::may_send_on;
use crate::ActivatorApi;
use crate::activator::Trust;
use crate::attempt::Attempts;
use crate::attempt::Offered;
use crate::binding::Binding;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CallsApi;
use crate::cluster::CodecOf;
use crate::cluster::Encoded;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::delivery;
use crate::delivery::Delivery;
use crate::delivery::Handed;
use crate::delivery::Need;
use crate::delivery::Patience;
use crate::delivery::Refusal;
use crate::delivery::Times;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::SendSilo;
use crate::flavor::Shared;
use crate::flavor::Spawns;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::held_back::HeldBack;
use crate::host::ChannelsOf;
use crate::host::Continue;
use crate::host::DeadlineReceiver;
use crate::host::Done;
use crate::host::Envelope;
use crate::host::Finished;
use crate::host::Hold;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::Owed;
use crate::host::Proceed;
use crate::host::ReceiptSender;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Replying;
use crate::host::Resolution;
use crate::host::Resolver;
use crate::host::Sink;
use crate::host::Stop;
use crate::spawner::spawn_detached;
use crate::spawner::try_spawn_with;

/// A frame on its way to its grain, and which attempt at that this is.
struct Arrival<S: Silo> {
    peer: PeerOf<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    receipt: Sink<S>,
    attempt: Attempt,
    times: Times,
    passage: Passage<S>,
}

/// A request `R` that arrived, and where its outcome goes.
type Asked<R, S> = (R, Sink<S>);

/// Why a grain of `I` did not get the request `R`, which it hands back.
type Undelivered<I, S, R> = Refusal<I, S, Asked<R, S>>;

/// What delivering a frame goes by, wherever its grain moves meanwhile.
struct Terms<S: Silo> {
    header: Header,
    origin: PeerOf<S>,
    need: Need,
    /// Whether the frame is needed here: the sender of one that does not wait
    /// here keeps it.
    pressing: Need,
    patience: Patience,
    /// Whether the frame waits here for its grain.
    waits: bool,
    /// Whether the peer is told that its grain has no room.
    declines: bool,
    /// Whether the peer waits to hear that this silo took the frame.
    awaited: bool,
}

impl<S: Silo> Terms<S> {
    fn of(silo: &SiloHandle<S>, arrival: &Arrival<S>) -> Self {
        let (frame, peer) = (&arrival.frame, &arrival.peer);
        let (header, need) = (frame.header, need_of::<S>(frame));
        let awaited = arrival.receipt.waiter().is_some();
        let waits = arrival.attempt.again() || !awaited;
        let foreign = silo.network().is_none_or(|network| network.me != *peer);
        let call = matches!(header.kind, Kind::Call(_));
        let declines = !waits && (call || (foreign && header.kind == Kind::Send));
        Self {
            header,
            origin: frame.peer.as_ref().unwrap_or(peer).clone(),
            need,
            pressing: match need {
                Need::Expendable if !waits => Need::Needed,
                Need::Needed | Need::Outcome | Need::Expendable => need,
            },
            patience: if declines && foreign && arrival.times.leave.is_none() {
                Patience::Hasty
            } else {
                Patience::Refuse
            },
            waits,
            declines,
            awaited,
        }
    }

    /// [Give up](give_up) the frame for `loss`.
    fn lost(&self, silo: &SiloHandle<S>, loss: Loss, sink: Sink<S>, receipt: Sink<S>) {
        let why = (self.need, loss);
        give_up(silo, (self.header, &self.origin), why, sink, receipt);
    }

    /// Whether the frame, a one-way message that was sent on, would go back to
    /// the `peer` it came from, as `holder` has its grain.
    fn returns(&self, holder: &PeerOf<S>, peer: &PeerOf<S>) -> bool {
        self.header.kind == Kind::Send && self.header.hops > 0 && holder == peer
    }

    /// Whether `peer` is to keep the frame, whose grain lives on `holder`, as
    /// this silo drains and may not send it there: it [came](Self::returns)
    /// from there, or was forwarded too often. Not one that waits here.
    fn turned_back(&self, silo: &SiloHandle<S>, holder: &PeerOf<S>, peer: &PeerOf<S>) -> bool {
        !self.waits
            && silo.network().is_some_and(|network| {
                let spent = self.header.hops >= network.max_forwards;
                network.drains() && (spent || self.returns(holder, peer))
            })
    }

    /// What to decline the frame with, and the sink of its outcome, if the
    /// `peer` it came from is to keep it after this `refusal`, which is handed
    /// back otherwise. So is one that names the silo the frame started from and
    /// is not `fresh`, as the directory is asked again first.
    fn declined<J: GrainInterface, R>(
        &self,
        silo: &SiloHandle<S>,
        refusal: Undelivered<J, S, R>,
        (peer, fresh): (&PeerOf<S>, bool),
    ) -> Result<Undelivered<J, S, R>, (crate::Declined, Sink<S>)> {
        let call = matches!(self.header.kind, Kind::Call(_));
        match refusal {
            Refusal::Remote(holder, _, (_, sink))
                if (fresh || holder != self.origin) && self.turned_back(silo, &holder, peer) =>
            {
                Err((crate::Declined::Fenced(Duration::ZERO), sink))
            }
            Refusal::Fenced(lapse_in, _, (_, sink)) if !self.waits => {
                Err((crate::Declined::Fenced(lapse_in), sink))
            }
            Refusal::Full((_, sink)) if self.declines => Err((crate::Declined::Full, sink)),
            Refusal::Refused((_, sink)) | Refusal::Full((_, sink)) | Refusal::Ended((_, sink))
                if self.awaited && (self.declines || !call) =>
            {
                Err((crate::Declined::Busy, sink))
            }
            refusal @ (Refusal::Remote(..)
            | Refusal::ByName(..)
            | Refusal::Fenced(..)
            | Refusal::Refused(_)
            | Refusal::Full(_)
            | Refusal::Ended(_)) => Ok(refusal),
        }
    }
}

/// What delivers a request, outcome or topic item for a grain of `I` that
/// arrived, or that this silo retries, as its [`Attempt`] says.
pub(crate) struct Delivering<I, S: Silo>(Arrival<S>, PhantomData<fn() -> I>, Waiting<S>);

/// What delivers a message that the calls grain [lets](Attempt::Allowed) leave
/// again to its grain of `I`: a job of its own, so that a frame that arrives
/// has no room to pay for what only this one keeps.
pub(crate) struct Leaving<I, S: Silo>(Arrival<S>, PhantomData<fn() -> I>, Waiting<S>);

/// What [hands](Deliveries::attempted) an attempt of a persistent channel,
/// which arrived when it says, to its grain of `I`.
pub(crate) struct Offering<I, S: Silo>(Arrival<S>, Duration, PhantomData<fn() -> I>, Waiting<S>);

impl<F, I, S> Job<F> for Delivering<I, S>
where
    F: Joins<S> + Reaches<I, S, Mail<I, S>>,
    I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
    S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
    CodecOf<S>: Decode<I::Key>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        Deliveries::<F, I, S>::inbound(self.2, self.0)
    }
}

impl<F, I, S> Job<F> for Leaving<I, S>
where
    F: Joins<S> + Reaches<I, S, Mail<I, S>>,
    I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
    S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
    CodecOf<S>: Decode<I::Key>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        Deliveries::<F, I, S>::allowed(self.2, self.0)
    }
}

impl<F, I, S> Job<F> for Offering<I, S>
where
    F: Joins<S> + Reaches<I, S, Mail<I, S>>,
    I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
    S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
    CodecOf<S>: Decode<I::Key>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        Deliveries::<F, I, S>::attempted(self.3, self.0, self.1)
    }
}

duplicate! {
    [
        job;
        [Delivering];
        [Leaving];
        [Offering];
    ]
    impl<I, S> Makes<job<I, S>> for Shared
    where
        I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash + Send>,
        S: SendSilo + Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<SendTask>>,
        CodecOf<S>: Decode<I::Key>,
        ChannelsOf<S>: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReceiptSender<S>: Send,
        ReplyReceiver<S>: Send,
        Finished<S>: Send,
        DeadlineReceiver<S>: Send,
        Done<S>: Send,
        Stop<S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Mailbox<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Mail<I, S>: Send,
        Envelope<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        Mailbox<I, S, Mail<I, S>>: Send,
        Mailbox<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
        Resolution<I, S, Mail<I, S>>: Send,
        Resolver<I, S, Mail<I, S>>: Send,
    {
        fn task(task: job<I, S>) -> SendTask {
            Box::pin(Job::<Self>::run(task))
        }
    }
}

/// A flavour whose silos `S` deliver what arrives for the grains of `I`.
pub(crate) trait Receives<I: GrainInterface, S: Silo>:
    Spawns<S::Binding> + Makes<Delivering<I, S>> + Makes<Leaving<I, S>> + Makes<Offering<I, S>>
{
}

impl<F, I: GrainInterface, S: Silo> Receives<I, S> for F where
    F: Spawns<S::Binding> + Makes<Delivering<I, S>> + Makes<Leaving<I, S>> + Makes<Offering<I, S>>
{
}

/// How a silo `S` of flavour `F` delivers the frames for grains of `I`.
struct Deliveries<F, I, S>(PhantomData<(F, I, S)>);

impl<F, I, S> Deliveries<F, I, S>
where
    F: Joins<S>,
    I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
    S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
    CodecOf<S>: Decode<I::Key>,
{
    /// Deliver the call or the one-way message in `frame`, for a grain of `I`,
    /// which the ingress kept since it came back from `peer`, and which the
    /// calls grain lets leave again: wherever its grain lives now, asking the
    /// directory afresh, and waiting for room until `until` at most before it
    /// may leave again.
    fn allowed(silo: Waiting<S>, arrival: Arrival<S>) -> impl Future<Output = ()> + 'static
    where
        F: Reaches<I, S, Mail<I, S>>,
    {
        let Arrival {
            peer,
            mut frame,
            receipt,
            attempt,
            times,
            passage,
        } = arrival;
        async move {
            let Some(silo) = &silo.hold() else { return };
            if times.over(silo.binding().now()) {
                let what = (receipt, passage.held);
                return Relay::<F, S>::overdue(silo, peer, frame, (attempt, times), what).await;
            }
            let header = frame.header;
            let origin = frame.peer.clone().unwrap_or_else(|| peer.clone());
            let mut turn = turn_until(silo, (&header, frame.id), &origin, times.leave);
            let until = match attempt {
                Attempt::Allowed { until, .. } => Some(until),
                Attempt::First { .. } | Attempt::Shut { .. } | Attempt::Again { .. } => {
                    times.waits_until()
                }
            };
            let mut kept = attempt.held_back();
            let need = need_of::<S>(&frame);
            let sink = Self::sink_of(silo, &frame, &origin, times.ends, passage.held.clone());
            let Some((key, request)) = Self::decoded(silo, &frame) else {
                let why = (need, Loss::Undecodable);
                return give_up(silo, (header, &origin), why, sink, receipt);
            };
            #[cfg(feature = "tracing")]
            let cause = Self::cause(&header, &origin);
            let from = Some(&peer).filter(|peer| is_peer(silo, peer));
            let delivered = Delivery::<F>::deliver_to::<I, S, _, _>(
                silo,
                crate::cluster::routed::<I, S>,
                key,
                (request, sink),
                until,
                Trust::Fresh,
                true,
                (false, from),
                (Patience::Refuse, need),
                &mut kept,
                move |key, (request, sink)| {
                    let envelope: Envelope<I, S, Mail<I, S>> =
                        Envelope::new(key, request, sink, times.deadline);
                    #[cfg(feature = "tracing")]
                    let envelope = envelope.because(cause);
                    envelope
                },
            )
            .await;
            let Err(refusal) = delivered else {
                return;
            };
            let (sink, wait, loss) = match refusal {
                Refusal::Remote(holder, at, (_, sink)) => {
                    let to = (holder, at);
                    let copy = frame.clone();
                    match Relay::<F, S>::transmit_to::<I>(silo, to, copy, times, &mut turn).await {
                        Handed::Taken => return sink.release(),
                        Handed::Unconfirmed => {
                            let why = (need, Loss::Lost);
                            return give_up(silo, (header, &origin), why, sink, receipt);
                        }
                        Handed::Busy | Handed::Refused => {}
                    }
                    (sink, Duration::ZERO, Loss::Unreachable)
                }
                Refusal::Fenced(lapse_in, _, (_, sink)) => {
                    (sink, lapse_in, kept.loss(Loss::Unreachable))
                }
                Refusal::Full((_, sink)) => {
                    // Its leave ended: it is offered no more.
                    frame.header.leave = Some(Duration::ZERO);
                    (sink, Duration::ZERO, Loss::Full)
                }
                Refusal::Refused((_, sink))
                | Refusal::Ended((_, sink))
                | Refusal::ByName(_, (_, sink)) => {
                    let why = (need, kept.loss(Loss::Refused));
                    return give_up(silo, (header, &origin), why, sink, receipt);
                }
            };
            sink.release();
            let drained = kept.drained();
            let retry = Retry {
                from: peer,
                frame,
                wait,
                loss,
                drained,
                at_once: false,
            };
            Relay::<F, S>::keep_again(silo, retry, times, passage.held, turn).await;
        }
    }

    /// What a grain traces as the cause of the message that `header` describes
    /// and `origin` sent.
    #[cfg(feature = "tracing")]
    fn cause(header: &Header, origin: &PeerOf<S>) -> crate::trace::Cause {
        let name =
            <<S as Route<I>>::Implements as DecodeMail<CodecOf<S>>>::message_name(header.message);
        crate::trace::Cause::frame(header, origin, name)
    }

    /// Deliver a request, outcome or topic item for a grain of `I` that
    /// arrived from `peer`, or that this silo retries, as `attempt` says. Once
    /// a drain is known to leave its grain without a host, a retried frame
    /// waits for one until its deadline. While this silo is fenced, a frame
    /// from a peer is declined with how long until its claims lapse, and any
    /// other waits for them to lapse, until its deadline. A frame whose grain
    /// this silo remembers on the silo it came from is not sent back there:
    /// this silo distrusts that location and asks again where the grain lives.
    /// A frame whose grain lives on a third silo is sent on, and the peer
    /// hears before it leaves that this silo answers for it. When a frame that
    /// was sent on would go back to that peer, the directory is asked once
    /// more, within the time the frame had: the peer gives a grain back before
    /// it sends messages on, and this frame may have waited for the answer to
    /// an older claim. Outside a drain, a one-way message that would still go
    /// back is given up as [lost](Loss::Lost), and a frame forwarded too often as
    /// [`Forwarded`](Loss::Forwarded). While this silo drains, the peer
    /// [keeps](Terms::turned_back) both, as it does a frame whose grain no silo
    /// hosts because of the drain, and asks again until its time runs out: the
    /// frame did not run, and the directory may not have heard of the drain.
    ///
    /// A call or a one-way message from a peer whose grain has no room is
    /// declined as [full](crate::Declined::Full), at once or, if it is offered,
    /// once its leave ended, and an outcome as [`Busy`](crate::Declined::Busy)
    /// once its deadline passed, both unanswered: that peer tells whoever waits
    /// for the outcome what became of it. A call this silo handed itself waits
    /// for room until its deadline. An outcome for a grain retiring from this
    /// silo as it drains, which cannot cross again as a request, waits for the
    /// activation to end and is sent on as it came. A frame for a stateless
    /// grain that comes straight from its sender goes to another silo that
    /// hosts it as soon as this one drains. A call held for another silo is
    /// given up in time for its caller to hear of it. While this silo drains,
    /// one that waits here and is not [needed](need_of) is given up once the
    /// directory answered that no silo can host its grain. The silo's drains
    /// wait for all of this, and for the reply it leads to, through `passage`.
    ///
    /// A frame that a drain [shut out](Self::shuts_out) is declined as if no
    /// silo hosted its grain, because of the drain, so that its sender looks
    /// for another silo that does. One this silo retries [waits](Self::rested)
    /// first, and is given up once its time ran out by then.
    fn inbound(silo: Waiting<S>, mut arrival: Arrival<S>) -> impl Future<Output = ()> + 'static
    where
        F: Reaches<I, S, Mail<I, S>>,
    {
        let (attempt, mut times) = (arrival.attempt, arrival.times);
        async move {
            let Some(silo) = &silo.hold() else { return };
            if Self::shuts_out(silo, &arrival) {
                return decline(arrival.receipt, crate::Declined::Fenced(Duration::ZERO));
            }
            if !Self::rested(silo, &mut arrival).await || times.over(silo.binding().now()) {
                let (peer, frame) = (arrival.peer, arrival.frame);
                let what = (arrival.receipt, arrival.passage.held);
                return Relay::<F, S>::overdue(silo, peer, frame, (attempt, times), what).await;
            }
            let terms = Terms::of(silo, &arrival);
            let until = delivery::until::<S>(silo, times.leaves_by());
            let held = arrival.passage.held.clone();
            let mut sink = Self::sink_of(silo, &arrival.frame, &terms.origin, times.ends, held);
            sink.answer_on(answer_of(&arrival.frame, &arrival.peer, &arrival.receipt));
            let Some((mut key, request)) = Self::decoded(silo, &arrival.frame) else {
                return terms.lost(silo, Loss::Undecodable, sink, arrival.receipt);
            };
            let peer = &arrival.peer;
            let from = Some(peer).filter(|peer| is_peer(silo, peer));
            let mut fresh = terms.header.hops > 0 || attempt.again();
            let mut doubted = from.filter(|_| terms.header.hops > 0);
            let (mut kept, mut value) = (attempt.held_back(), (request, sink));
            loop {
                let (to, asked) = ((key, value), (fresh, from));
                let delivered = Self::deliver(silo, to, &terms, times, asked, &mut kept).await;
                let Err(refusal) = delivered else {
                    return took(arrival.receipt);
                };
                if matches!(refusal, Refusal::Remote(..)) {
                    drop(arrival.passage.entering.take());
                }
                let refusal = match terms.declined(silo, refusal, (peer, fresh)) {
                    Ok(refusal) => refusal,
                    Err((why, sink)) => {
                        sink.release();
                        return decline(arrival.receipt, why);
                    }
                };
                (key, value) = match refusal {
                    Refusal::Remote(holder, at, (request, sink)) if attempt.again() => {
                        let (to, copy) = ((holder, at.clone()), arrival.frame.clone());
                        match Relay::<F, S>::transmit_to::<I>(silo, to, copy, times, &mut None)
                            .await
                        {
                            Handed::Taken => {
                                sink.release();
                                return took(arrival.receipt);
                            }
                            Handed::Unconfirmed => {
                                return terms.lost(silo, Loss::Lost, sink, arrival.receipt);
                            }
                            Handed::Busy | Handed::Refused => {}
                        }
                        if !delivery::wait_out(silo, Duration::ZERO, until).await {
                            return terms.lost(silo, Loss::Unreachable, sink, arrival.receipt);
                        }
                        (at, (request, sink))
                    }
                    Refusal::Remote(holder, at, value) if !fresh && holder == terms.origin => {
                        (at, value)
                    }
                    Refusal::Remote(holder, at, value) if doubted == Some(&holder) => {
                        doubted = None;
                        times = times.within(until);
                        (at, value)
                    }
                    Refusal::Remote(holder, _, (_, sink)) if terms.returns(&holder, peer) => {
                        return terms.lost(silo, Loss::Lost, sink, arrival.receipt);
                    }
                    Refusal::Remote(holder, at, (_, mut sink)) => {
                        sink.answer_on(None);
                        let (receipt, frame) = (answers_for(arrival.receipt), arrival.frame);
                        let (sender, to) = (terms.origin.clone(), (holder, at));
                        let sent = Relay::<F, S>::forward::<I>(silo, sender, to, frame, times);
                        if let Err(loss) = sent.await {
                            return terms.lost(silo, loss, sink, receipt);
                        }
                        sink.release();
                        return took(receipt);
                    }
                    Refusal::Fenced(lapse_in, at, (request, sink)) => {
                        if !delivery::wait_out(silo, lapse_in, until).await {
                            let loss = kept.loss(Loss::Refused);
                            return terms.lost(silo, loss, sink, arrival.receipt);
                        }
                        (at, (request, sink))
                    }
                    refusal @ (Refusal::Refused(_)
                    | Refusal::Full(_)
                    | Refusal::Ended(_)
                    | Refusal::ByName(..)) => {
                        let (loss, (_, sink)) = (refusal.loss(kept), refusal.into_value());
                        return terms.lost(silo, loss, sink, arrival.receipt);
                    }
                };
                fresh = true;
            }
        }
    }

    /// Offer the request to the grain `key`, as `terms` and `times` say: where
    /// this silo remembers the grain, or where the directory says it lives if
    /// `fresh`, but not where it came `from` if another silo serves the grain.
    /// `kept` learns what holds it back.
    fn deliver(
        silo: &SiloHandle<S>,
        (key, value): (I::Key, Asked<Mail<I, S>, S>),
        terms: &Terms<S>,
        times: Times,
        (fresh, from): (bool, Option<&PeerOf<S>>),
        kept: &mut HeldBack,
    ) -> impl Future<Output = Result<(), Undelivered<I, S, Mail<I, S>>>>
    where
        F: Reaches<I, S, Mail<I, S>>,
    {
        #[cfg(feature = "tracing")]
        let cause = Self::cause(&terms.header, &terms.origin);
        Delivery::<F>::deliver_to::<I, S, _, _>(
            silo,
            crate::cluster::routed::<I, S>,
            key,
            value,
            times.waits_until(),
            Trust::unless(fresh),
            matches!(terms.header.kind, Kind::Send | Kind::Call(_)),
            (!fresh && may_send_on(silo, &terms.origin), from),
            (terms.patience, terms.pressing),
            kept,
            move |key, (request, sink)| {
                let envelope: Envelope<I, S, Mail<I, S>> =
                    Envelope::new(key, request, sink, times.deadline);
                #[cfg(feature = "tracing")]
                let envelope = envelope.because(cause);
                envelope
            },
        )
    }

    /// Whether a drain [shut](Attempt::Shut) this silo to the frame, whose
    /// grain this silo pins, pools or hosts stateless.
    fn shuts_out(silo: &SiloHandle<S>, arrival: &Arrival<S>) -> bool {
        if !matches!(arrival.attempt, Attempt::Shut { .. }) {
            return false;
        }
        let key = silo
            .network()
            .and_then(|network| network.codec.decode(arrival.frame.key.as_ref()).ok());
        let host = crate::cluster::routed::<I, S>(silo);
        key.is_some_and(|key| host.is_some_and(|host| host.keeps(silo, &key)))
    }

    /// Wait as long as a frame that this silo [retries](Attempt::Again) does
    /// first: `false` once its time ran out by then. No other frame waits.
    async fn rested(silo: &SiloHandle<S>, arrival: &mut Arrival<S>) -> bool {
        let (attempt, times) = (arrival.attempt, arrival.times);
        if !matches!(attempt, Attempt::Again { .. }) {
            return true;
        }
        let rested = rest(silo, attempt, times.leaves_by()).await.is_ok();
        if rested {
            times.stamp(silo.binding().now(), &mut arrival.frame.header);
        }
        rested
    }

    /// Where the outcome of the request in `frame` from `origin` goes: back to
    /// a caller awaiting it until `ends`, to the grain its continuation names,
    /// or nowhere. The silo's drains wait for it through `held`.
    fn sink_of(
        silo: &SiloHandle<S>,
        frame: &Frame<BufferOf<S>, PeerOf<S>>,
        origin: &PeerOf<S>,
        ends: Option<Duration>,
        held: Hold<S>,
    ) -> Sink<S> {
        let header = frame.header;
        if need_of::<S>(frame) == Need::Expendable
            && matches!(header.kind, Kind::Outcome | Kind::NoOutcome(_))
        {
            return Sink::nobody();
        }
        match (header.kind, frame.continuation.clone()) {
            (Kind::Call(id), _) => {
                let answer: Continue<S> = Box::new(Returning::<F, S> {
                    peer: origin.clone(),
                    id,
                    header,
                    ends,
                    tasks: PhantomData,
                });
                Sink::wire(silo, answer, held)
            }
            (Kind::Send, Some(continuation)) => {
                let report = Reporting::<S> {
                    continuation,
                    trace: header.trace,
                };
                Sink::wire(silo, Box::new(report), held)
            }
            (
                Kind::Send
                | Kind::Reply(_)
                | Kind::NoReply(..)
                | Kind::Outcome
                | Kind::NoOutcome(_)
                | Kind::Moved,
                _,
            ) => Sink::ignore(),
        }
    }

    /// The key and the request of `frame`, for a grain of `I`, as the silo's
    /// codec reads them; `None` when it cannot.
    fn decoded(
        silo: &SiloHandle<S>,
        frame: &Frame<BufferOf<S>, PeerOf<S>>,
    ) -> Option<(I::Key, Mail<I, S>)> {
        let header = frame.header;
        let codec = &silo.network()?.codec;
        let key = codec.decode(frame.key.as_ref()).ok()?;
        let payload = frame.payload.as_ref();
        let to = frame.continuation.as_ref();
        let request = match (header.kind, to) {
            (Kind::Send | Kind::Call(_), _) => {
                <S as Route<I>>::Implements::decode_mail(codec, header.message, payload)
                    .map(<S as Route<I>>::mail)
            }
            (Kind::Outcome, Some(to)) => {
                I::decode_outcome(codec, header.message, to.context.as_ref(), Ok(payload))
                    .map(Mail::<I, S>::from)
            }
            (Kind::NoOutcome(error), Some(to)) => {
                I::decode_outcome(codec, header.message, to.context.as_ref(), Err(error))
                    .map(Mail::<I, S>::from)
            }
            (
                Kind::Outcome
                | Kind::NoOutcome(_)
                | Kind::Reply(_)
                | Kind::NoReply(..)
                | Kind::Moved,
                _,
            ) => return None,
        };
        Some((key, request.ok()?))
    }

    /// Hand the attempt in `frame`, which `peer` sent and which `arrived`
    /// then, to its grain of `I`, and answer how far the grain got. The peer
    /// hears at once that the frame arrived, so that a grain without room
    /// holds up none of its others, and the frame counts among those the
    /// ingress holds until its grain has it. One whose grain lives elsewhere is
    /// not sent on: `peer` hears where the grain is, and that no answer will
    /// come. The silo's drains wait for all of this through `passage`, but not
    /// for a fence to lapse or for a silo that hosts the grain.
    fn attempted(
        silo: Waiting<S>,
        arrival: Arrival<S>,
        arrived: Duration,
    ) -> impl Future<Output = ()> + 'static
    where
        F: Reaches<I, S, Mail<I, S>>,
    {
        let Arrival {
            peer,
            frame,
            receipt,
            attempt,
            times,
            passage,
        } = arrival;
        async move {
            let Some(silo) = &silo.hold() else { return };
            if times.over(silo.binding().now()) {
                let what = (receipt, passage.held);
                return Relay::<F, S>::overdue(silo, peer, frame, (attempt, times), what).await;
            }
            let header = frame.header;
            let answer = answer_of(&frame, &peer, &receipt);
            let origin = frame.peer.clone().unwrap_or(peer);
            let need = need_of::<S>(&frame);
            let mut sink = Self::sink_of(silo, &frame, &origin, times.ends, passage.held);
            sink.answer_on(answer);
            let receipt = answers_for(receipt);
            let decoded = silo.network().and_then(|network| {
                let key = network.codec.decode(frame.key.as_ref()).ok()?;
                let attempt = teatro::system::Attempt::from_bytes(frame.payload.as_ref())?;
                let decoded = crate::attempt::decode::<I, S, _>(silo, &attempt, arrived);
                Some((key, decoded))
            });
            let Some((key, decoded)) = decoded else {
                let why = (need, Loss::Undecodable);
                return give_up(silo, (header, &origin), why, sink, receipt);
            };
            let asker = Some(origin.clone());
            let offered =
                Attempts::<F, I, S>::offer(silo, key, decoded, asker, Patience::Refuse).await;
            took(receipt);
            let progress = match offered {
                Offered::Queued(answer) => crate::attempt::answered::<S>(answer).await,
                Offered::Answered(progress) => Some(progress),
                Offered::Elsewhere(holder) => {
                    // That no answer comes is told after where the grain is.
                    sink.answer_on(None);
                    let empty = BufferOf::<S>::from(Vec::new());
                    let notice = Frame::moved(header, frame.key, empty, holder);
                    let notice = Relay::<F, S>::send_frame(silo, origin, notice, Sink::nobody());
                    let _spawner_full = spawn_detached(silo, notice);
                    None
                }
                Offered::Unknown => None,
            };
            match progress {
                Some(progress) => {
                    let progress = BufferOf::<S>::from(progress.to_bytes());
                    sink.complete(Ok(Reply(Box::new(Encoded(progress)))));
                }
                None => sink.fail(CallError::NoReply),
            }
        }
    }
}

/// The reply in `outcome` as its turn encoded it for the wire. One that could
/// not be encoded is no reply: its turn ran.
fn encoded<S: Silo>(outcome: Result<Reply, CallError>) -> Result<BufferOf<S>, CallError> {
    let encoded = outcome?.0.downcast::<Encoded<BufferOf<S>>>();
    encoded
        .map(|encoded| encoded.0)
        .map_err(|_unencoded| CallError::NoReply)
}

/// Where the outcome of a request goes that carried `continuation`: as an
/// outcome frame, encoded or empty, to the grain the continuation names.
struct Reporting<S: Silo> {
    continuation: Continuation<BufferOf<S>>,
    trace: Option<TraceContext>,
}

impl<S: Silo> Proceed<S> for Reporting<S>
where
    BufferOf<S>: Send,
{
    fn proceed(
        self: Box<Self>,
        silo: &SiloHandle<S>,
        outcome: Result<Reply, CallError>,
        owed: Owed<S>,
    ) {
        let Self {
            continuation,
            trace,
        } = *self;
        let reply = match continuation.wanted {
            Wanted::Reply => encoded::<S>(outcome),
            Wanted::Acknowledgement => acknowledged::<S>(outcome),
        };
        let frame = outcome_frame::<S>(continuation, reply, trace);
        let _ingress_full = route_for(silo, frame, Sink::owing(owed));
    }

    fn continuation(&self, _: &SiloHandle<S>) -> Option<Continuation<BufferOf<S>>> {
        Some(self.continuation.clone())
    }

    fn wanted(&self) -> Wanted {
        self.continuation.wanted
    }
}

/// The acknowledgement in `outcome`, as it crosses silos.
fn acknowledged<S: Silo>(outcome: Result<Reply, CallError>) -> Result<BufferOf<S>, CallError> {
    let ended = crate::context::downcast::<Acknowledgement>(outcome?)?;
    Ok(BufferOf::<S>::from(ended.as_bytes().to_vec()))
}

/// Where the reply to the call in `frame` goes if the link that `peer` brought
/// it on waits for it with the `receipt`. The reply to a call that another silo
/// made goes to that silo instead.
fn answer_of<S: Silo>(
    frame: &Frame<BufferOf<S>, PeerOf<S>>,
    peer: &PeerOf<S>,
    receipt: &Sink<S>,
) -> Option<ReceiptSender<S>> {
    let call = matches!(frame.header.kind, Kind::Call(_));
    let from_caller = frame.peer.as_ref().is_none_or(|origin| origin == peer);
    (call && from_caller).then(|| receipt.answer()).flatten()
}

/// Send `frame`, the reply that is `owed` to a call from `peer`, across the
/// link: from a task of the silo's spawner, or, while that has no room, from
/// the silo's [ingress](respond).
fn send_back<F, S>(
    silo: &SiloHandle<S>,
    peer: PeerOf<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    owed: Owed<S>,
) where
    F: Joins<S>,
    S: Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
{
    let answer = (peer, frame, owed);
    let sent = try_spawn_with(silo, answer, |(peer, frame, owed)| {
        Relay::<F, S>::send_frame(silo, peer, frame, Sink::owing(owed))
    });
    if let Err((peer, frame, owed)) = sent {
        respond(silo, peer, frame, owed);
    }
}

/// The outcome of call `id` from `peer`, made with `header`, on its way back
/// across the link: in the answer of the link that brought the call, while that
/// waits for it, or else [in a frame of its own](send_back).
struct Returning<F, S: Silo> {
    peer: PeerOf<S>,
    id: u64,
    header: Header,
    /// When its caller stops waiting, if `header` says so.
    ends: Option<Duration>,
    tasks: PhantomData<fn() -> F>,
}

impl<F, S: Silo> Returning<F, S> {
    /// The frame carrying `outcome`, and the peer it goes to.
    fn framed(
        self,
        outcome: Result<Reply, CallError>,
    ) -> (PeerOf<S>, Frame<BufferOf<S>, PeerOf<S>>) {
        let frame = answer_frame::<S>(self.header, self.id, encoded::<S>(outcome));
        (self.peer, frame)
    }
}

impl<F, S> Proceed<S> for Returning<F, S>
where
    F: Joins<S>,
    S: Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
{
    fn proceed(
        self: Box<Self>,
        silo: &SiloHandle<S>,
        outcome: Result<Reply, CallError>,
        owed: Owed<S>,
    ) {
        let (peer, frame) = self.framed(outcome);
        send_back::<F, S>(silo, peer, frame, owed);
    }

    fn answer(
        self: Box<Self>,
        silo: &SiloHandle<S>,
        outcome: Result<Reply, CallError>,
        owed: Owed<S>,
        answer: ReceiptSender<S>,
    ) {
        if ChannelsOf::<S>::room(&answer).is_none() {
            return self.proceed(silo, outcome, owed);
        }
        let framed = self.framed(outcome);
        Replying::offer(&answer, silo, framed, owed, send_back::<F, S>);
    }

    fn continuation(&self, _: &SiloHandle<S>) -> Option<Continuation<BufferOf<S>>> {
        None
    }

    fn caller(&self) -> Option<(PeerOf<S>, u64)> {
        Some((self.peer.clone(), self.id))
    }

    fn ends(&self) -> Option<Duration> {
        self.ends
    }

    fn expendable(&self) -> bool {
        crate::reminders::is_due(self.header.message)
    }
}

/// Start `task` on the binding, or hand it to the silo's spawner, which waits
/// for room, while the binding has none. The ingress never waits for room
/// itself: it reads the replies other tasks wait for. `false` when the spawner
/// had no room either.
pub(super) fn start<F, S>(silo: &SiloHandle<S>, task: <F as Flavor>::Boxed<()>) -> bool
where
    F: Spawns<S::Binding>,
    S: Silo + Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
{
    match F::spawn(silo.binding(), task) {
        Ok(()) => true,
        Err(task) => spawn_detached(silo, task),
    }
}

/// Start the task delivering a request, outcome or topic item for a grain of
/// `I` that arrived from `peer`. Its time runs from now on, however long the
/// task waits for room before it runs.
pub(super) fn received<F, I, S>(
    silo: &SiloHandle<S>,
    peer: PeerOf<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    receipt: Sink<S>,
    attempt: Attempt,
    passage: Passage<S>,
) -> bool
where
    F: Receives<I, S>,
    I: GrainInterface,
    S: Silo + Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
{
    let origin = frame.peer.as_ref().unwrap_or(&peer);
    let times = attempt.times(silo, &frame.header, origin);
    let offers = frame.header.is_attempt() && matches!(frame.header.kind, Kind::Call(_));
    let arrival = Arrival {
        peer,
        frame,
        receipt,
        attempt,
        times,
        passage,
    };
    let kept = silo.waiting();
    let task = if offers {
        let arrived = silo.binding().now();
        F::task(Offering::<I, S>(arrival, arrived, PhantomData, kept))
    } else if matches!(attempt, Attempt::Allowed { .. }) {
        F::task(Leaving::<I, S>(arrival, PhantomData, kept))
    } else {
        F::task(Delivering::<I, S>(arrival, PhantomData, kept))
    };
    start::<F, S>(silo, task)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use teatro::system::Kind;

    use super::answer_of;
    use crate::activator::model::Node;
    use crate::binding::Channels as _;
    use crate::cluster::ingress::requests::tests::frame;
    use crate::context::WORDS_AND_REPLY;
    use crate::host::ChannelsOf;
    use crate::host::Sink;
    use crate::host::Waiter;

    const PEER: u8 = 2;
    const CALLER: u8 = 3;

    #[rstest]
    #[case::a_call(Kind::Call(7), None, true)]
    #[case::a_call_that_names_the_peer_itself(Kind::Call(7), Some(PEER), true)]
    #[case::a_call_of_another_silo(Kind::Call(7), Some(CALLER), false)]
    #[case::a_message(Kind::Send, None, false)]
    fn only_the_caller_gets_the_reply_in_an_answer(
        #[case] kind: Kind,
        #[case] origin: Option<u8>,
        #[case] answers: bool,
    ) {
        let (sender, _words) = ChannelsOf::<Node>::channel(WORDS_AND_REPLY);
        let receipt = Sink::<Node>::telling(Waiter::Answer(sender));
        let mut frame = frame(kind);
        frame.peer = origin;
        assert_eq!(answer_of(&frame, &PEER, &receipt).is_some(), answers);
    }
}
