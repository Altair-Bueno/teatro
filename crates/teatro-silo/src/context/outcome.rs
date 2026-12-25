//! Bringing the outcome of a `call_into` to the grain that hears it.

use alloc::boxed::Box;
use core::hash::Hash;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Receives;
use teatro::runtime::Acknowledgement;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::IngressApi;
use teatro::system::Kind;
use teatro::system::Loss;
use teatro::system::SpawnApi;
use teatro::system::Wanted;

use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::FrameSize;
use crate::cluster::PeerOf;
use crate::cluster::Replies;
use crate::cluster::encode;
use crate::delivery::Delivery;
use crate::delivery::Need;
use crate::delivery::Refusal;
use crate::flavor::Carries;
use crate::flavor::Job;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::ChannelsOf;
use crate::host::Continue;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Owed;
use crate::host::Proceed;
use crate::host::Reply;
use crate::host::Sink;
use crate::spawner::Underway;
use crate::spawner::try_spawn_carrying;
use crate::spawner::try_spawn_carrying_beside;

/// Encodes a reply `R` for an outcome frame; `None` when it cannot cross a
/// link.
type Encoder<S, R> = fn(&CodecOf<S>, &R, FrameSize) -> Option<BufferOf<S>>;

/// What the grain that hears the outcome of message `M` wants to learn of it,
/// and how that is encoded for an outcome frame.
#[derive_where(Clone, Copy)]
pub(crate) struct EncodeReply<S: Silo, M: Message> {
    wanted: Wanted,
    encode: Encoder<S, M::Reply>,
}

impl<S: Silo, M: Message> EncodeReply<S, M> {
    /// The reply, encoded by the [`Replies`] of the placement of the callee's
    /// interface `J`.
    pub(super) const fn replied<J: GrainInterface<Placement: Replies<S, J, M>>>() -> Self {
        Self {
            wanted: Wanted::Reply,
            encode: <J::Placement as Replies<S, J, M>>::reply,
        }
    }
}

impl<S: Silo, M: Message<Reply = Acknowledgement>> EncodeReply<S, M> {
    /// Whether the turn handled the message.
    const fn acknowledged() -> Self {
        Self {
            wanted: Wanted::Acknowledgement,
            encode: |_, ended, _| Some(BufferOf::<S>::from(ended.as_bytes().to_vec())),
        }
    }
}

/// The outcome of a call on its way to a grain of `K`, whichever message
/// asked for it and whichever brings it, so that one kind of task carries them
/// all.
pub(crate) trait Carried<S: Silo, K: GrainInterface>: Send {
    /// The grain that hears the outcome.
    fn reply_to(&self) -> &K::Key;

    /// The name of the message that brings the outcome.
    #[cfg(feature = "tracing")]
    fn name(&self) -> &'static str;

    /// The message that brings the outcome, for the mailbox of its grain.
    fn envelope(self: Box<Self>) -> Envelope<K, S>;

    /// The frame that brings the outcome to its grain on another silo, for
    /// this silo's ingress to send on: the reply encoded, or why there is
    /// none; one that cannot be encoded is no reply.
    fn frame(&self, silo: &SiloHandle<S>) -> Option<Frame<BufferOf<S>, PeerOf<S>>>;

    /// Tell the silo that it gave the outcome up for `loss`; not an
    /// acknowledgement, which its grain does without.
    fn lose(&self, silo: &SiloHandle<S>, loss: Loss);
}

/// The continuation of a [`CallInto`](teatro::CallInto): the outcome of the call becomes a
/// message `R` to `reply_to`, sent by a [task](Bringing) of flavour `F` that the
/// silo's spawner grain runs, so that waiting for room in `reply_to`'s
/// mailbox holds up neither the callee nor the caller. The silo's drains wait
/// for that task, from before the turn that led to the outcome finishes.
///
/// While the spawner's mailbox is full, the outcome goes at once to a pinned
/// or pooled grain here with room in its mailbox. For any other grain the
/// task goes into the spawner's [lane](GrainInterface::LANE). When that
/// refuses it too, as when the spawner is gone or the binding bounds the lane,
/// the outcome goes encoded to the ingress of a silo in a cluster, which
/// delivers it here or sends it on as it does any frame. When nothing took it,
/// as on a silo without a network that hosts no spawner either, the silo
/// [hears](Silo::undelivered) of it, unless it is but an
/// [acknowledgement](Wanted::Acknowledgement).
///
/// A call crossing to another silo carries it encoded, and the callee's silo
/// sends the outcome to `reply_to` itself; when the callee is here but
/// `reply_to` lives on another silo, the task encodes the outcome with `reply`
/// and sends it there in an outcome frame.
struct IntoReply<S: Silo, M: Message, K: GrainInterface, R: Outcome<M>, F> {
    reply_to: K::Key,
    context: R::Context,
    /// No reply until the call ended. It is kept here so that the task carries
    /// this box on instead of one of its own.
    outcome: Result<M::Reply, CallError>,
    reply: EncodeReply<S, M>,
    flavor: PhantomData<fn() -> F>,
}

impl<S, M, K, R, F> Proceed<S> for IntoReply<S, M, K, R, F>
where
    F: Makes<Bringing<S, K>>,
    S: Route<K> + Route<SpawnApi<F::Boxed<()>>>,
    K: Receives<R> + GrainInterface<Key: Hash + Send>,
    M: Message<Reply: Send>,
    R: Outcome<M, Context: Send>,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
{
    fn proceed(
        mut self: Box<Self>,
        silo: &SiloHandle<S>,
        outcome: Result<Reply, CallError>,
        _: Owed<S>,
    ) {
        self.outcome = outcome.and_then(|reply| Ok(downcast(reply)?));
        let wanted = self.reply.wanted;
        let carry = |outcome: Box<dyn Carried<S, K>>, underway| {
            // Made here, where the turn that ended is still the current span.
            #[cfg(feature = "tracing")]
            let span = crate::trace::detached::<K, S>(silo, outcome.reply_to(), outcome.name());
            F::task(Bringing {
                outcome,
                underway,
                #[cfg(feature = "tracing")]
                span,
                silo: silo.waiting(),
            })
        };
        let outcome: Box<dyn Carried<S, K>> = self;
        let Err(outcome) = try_spawn_carrying(silo, wanted, outcome, carry) else {
            return;
        };
        let (host, key) = (<S as Route<K>>::host(silo), outcome.reply_to().clone());
        let Err(outcome) = host.try_deliver(silo, key, outcome, |_, outcome| outcome.envelope())
        else {
            return;
        };
        let Err(outcome) = try_spawn_carrying_beside(silo, wanted, outcome, carry) else {
            return;
        };
        let frame = outcome.frame(silo);
        if !frame.is_some_and(|frame| crate::cluster::route(silo, frame)) {
            outcome.lose(silo, Loss::Refused);
        }
    }

    /// Where the outcome goes when the call crosses silos: message `R` of
    /// grain `reply_to` of `K`, with the caller's `context`, encoded.
    fn continuation(&self, silo: &SiloHandle<S>) -> Option<Continuation<BufferOf<S>>> {
        let network = silo.network()?;
        Some(Continuation {
            interface: Fingerprint::interface::<K>(),
            version: K::VERSION,
            key: encode(&network.codec, &self.reply_to, silo.config().into())?,
            message: Fingerprint::message::<R>(),
            context: encode(&network.codec, &self.context, silo.config().into())?,
            wanted: self.reply.wanted,
        })
    }

    fn wanted(&self) -> Wanted {
        self.reply.wanted
    }
}

impl<S, M, K, R, F> Carried<S, K> for IntoReply<S, M, K, R, F>
where
    Self: Proceed<S>,
    S: Silo,
    K: Receives<R>,
    M: Message,
    R: Outcome<M>,
{
    fn reply_to(&self) -> &K::Key {
        &self.reply_to
    }

    #[cfg(feature = "tracing")]
    fn name(&self) -> &'static str {
        R::NAME
    }

    fn envelope(self: Box<Self>) -> Envelope<K, S> {
        let sink = match self.reply.wanted {
            Wanted::Reply => Sink::ignore(),
            Wanted::Acknowledgement => Sink::nobody(),
        };
        let Self {
            reply_to,
            context,
            outcome,
            ..
        } = *self;
        Envelope::message(reply_to, R::from((context, outcome)), sink, None)
    }

    fn frame(&self, silo: &SiloHandle<S>) -> Option<Frame<BufferOf<S>, PeerOf<S>>> {
        let network = silo.network()?;
        let continuation = self.continuation(silo)?;
        let encoded = |reply| (self.reply.encode)(&network.codec, reply, silo.config().into());
        let reply = match &self.outcome {
            Ok(reply) => encoded(reply).ok_or(CallError::NoReply),
            Err(error) => Err(*error),
        };
        let trace = crate::cluster::sender::<S>(silo);
        Some(crate::cluster::outcome_frame::<S>(
            continuation,
            reply,
            trace,
        ))
    }

    fn lose(&self, silo: &SiloHandle<S>, loss: Loss) {
        if self.reply.wanted == Wanted::Acknowledgement {
            return;
        }
        let kind = match &self.outcome {
            Ok(_) => Kind::Outcome,
            Err(error) => Kind::NoOutcome(*error),
        };
        let header = Header {
            interface: Fingerprint::interface::<K>(),
            version: K::VERSION,
            message: Fingerprint::message::<R>(),
            kind,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: crate::cluster::sender::<S>(silo),
        };
        let origin = silo.network().map(|network| network.me.clone());
        crate::cluster::lose(silo, header, origin, (Need::Needed, loss), None);
    }
}

/// The continuation that sends the outcome of a call of `M` to `reply_to`, as
/// message `R` built from `context` and what `reply` keeps of the outcome.
pub(super) fn reply_into<S, M, K, R, F>(
    reply_to: K::Key,
    context: R::Context,
    reply: EncodeReply<S, M>,
) -> Continue<S>
where
    F: Makes<Bringing<S, K>>,
    S: Route<K> + Route<SpawnApi<F::Boxed<()>>>,
    K: Receives<R> + GrainInterface<Key: Hash + Send>,
    M: Message<Reply: Send>,
    R: Outcome<M, Context: Send>,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
{
    Box::new(IntoReply::<S, M, K, R, F> {
        reply_to,
        context,
        outcome: Err(CallError::NoReply),
        reply,
        flavor: PhantomData,
    })
}

/// [`reply_into`], for a request of which only whether a turn handled it
/// matters, whichever message it is: `M` stands for that message, and its
/// turn's reply is dropped on the silo that ran it. The grain `reply_to` must
/// send its request again when [no acknowledgement](Wanted::Acknowledgement)
/// comes.
pub(crate) fn acknowledged_into<S, M, K, R, F>(reply_to: K::Key, context: R::Context) -> Continue<S>
where
    F: Makes<Bringing<S, K>>,
    S: Route<K> + Route<SpawnApi<F::Boxed<()>>>,
    K: Receives<R> + GrainInterface<Key: Hash + Send>,
    M: Message<Reply = Acknowledgement>,
    R: Outcome<M, Context: Send>,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
{
    reply_into::<S, M, K, R, F>(reply_to, context, EncodeReply::acknowledged())
}

/// The task bringing `outcome` to its grain of `K` on this silo; or, when that
/// lives on another silo, sending it there encoded.
pub(crate) struct Bringing<S: Silo, K: GrainInterface> {
    outcome: Box<dyn Carried<S, K>>,
    underway: Underway<S>,
    #[cfg(feature = "tracing")]
    span: tracing::Span,
    silo: Waiting<S>,
}

impl<F, S, K> Job<F> for Bringing<S, K>
where
    F: Reaches<K, S, Mail<K, S>>
        + Carries<Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>
        + 'static,
    S: Route<K>,
    K: GrainInterface<Key: Hash>,
{
    type Output = ();

    async fn run(self) {
        let Self {
            outcome,
            underway,
            #[cfg(feature = "tracing")]
            span,
            silo,
        } = self;
        let Some(silo) = silo.hold() else { return };
        let silo = &silo;
        let to = outcome.reply_to().clone();
        let need = need_for(underway.wanted());
        let sending = async move {
            let sent = Delivery::<F>::deliver_told::<K, S, _>(silo, to, outcome, need, |_, msg| {
                msg.envelope()
            });
            let (outcome, loss) = match sent.await {
                Ok(()) => return underway.left(),
                Err(Refusal::Remote(_, _, outcome)) => {
                    let Some(frame) = outcome.frame(silo) else {
                        return outcome.lose(silo, Loss::Undecodable);
                    };
                    if Delivery::<F>::reroute(silo, frame, Sink::ignore()).await {
                        return underway.left();
                    }
                    (outcome, Loss::Refused)
                }
                Err(Refusal::Full(outcome)) => (outcome, Loss::Full),
                Err(
                    Refusal::Refused(outcome)
                    | Refusal::Ended(outcome)
                    | Refusal::ByName(_, outcome),
                ) => (outcome, Loss::Refused),
                Err(Refusal::Fenced(lapse_in, _, outcome)) => (outcome, Loss::held_back(lapse_in)),
            };
            outcome.lose(silo, loss);
        };
        #[cfg(feature = "tracing")]
        let sending = tracing::Instrument::instrument(sending, span);
        sending.await;
    }
}

impl<S, K> Makes<Bringing<S, K>> for Shared
where
    S: SharedRoute<K>,
    K: GrainInterface<Key: Hash + Send>,
{
    fn task(job: Bringing<S, K>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

/// Whether an outcome waits for a silo that can host its grain, or wakes it
/// on one that drains alone: not an
/// [acknowledgement](Wanted::Acknowledgement), which its grain does without.
const fn need_for(wanted: Wanted) -> Need {
    match wanted {
        Wanted::Reply => Need::Outcome,
        Wanted::Acknowledgement => Need::Expendable,
    }
}

pub(crate) fn downcast<T: 'static>(reply: Reply) -> Result<T, NoReply> {
    reply
        .0
        .downcast::<T>()
        .map(|reply| *reply)
        .map_err(|_mismatch| NoReply)
}
