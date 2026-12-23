//! Sending the outcome of a `call_into` to the grain that hears it.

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
use teatro::system::Kind;
use teatro::system::Loss;
use teatro::system::SpawnApi;
use teatro::system::Wanted;

use crate::activator::ActivatorApi;
use crate::binding::Binding;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::FrameSize;
use crate::cluster::PeerOf;
use crate::cluster::Replies;
use crate::cluster::encode;
use crate::delivery::Need;
use crate::delivery::local;
use crate::delivery::shared;
use crate::host::ChannelsOf;
use crate::host::Continue;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::Owed;
use crate::host::Proceed;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Resolution;
use crate::host::Resolver;
use crate::host::Sink;
use crate::spawner::Underway;
use crate::spawner::try_spawn_carrying;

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

/// Builds the task delivering the outcome of a [`CallInto`](teatro::CallInto) to grain
/// `reply_to` of `K`, from the caller's context and the callee's reply.
type Deliver<S, M, K, R, F> = fn(
    &'static S,
    <K as GrainInterface>::Key,
    <R as Outcome<M>>::Context,
    Result<<M as Message>::Reply, CallError>,
    EncodeReply<S, M>,
    Underway<S>,
) -> F;

/// The continuation of a [`CallInto`](teatro::CallInto): the outcome of the call becomes a
/// message `R` to `reply_to`, sent by a task that `task` builds and the
/// silo's spawner grain runs, so that waiting for room in `reply_to`'s
/// mailbox holds up neither the callee nor the caller. The silo's drains wait
/// for that task, from before the turn that led to the outcome finishes. While
/// the spawner has no room for the task, the outcome goes [without
/// one](without_task). A call crossing to another silo carries it encoded, and
/// the callee's silo sends the outcome to `reply_to` itself; when the callee is
/// here but `reply_to` lives on another silo, the task encodes the outcome with
/// `reply` and sends it there in an outcome frame.
struct IntoReply<S: Silo, M: Message, K: GrainInterface, R: Outcome<M>, F> {
    reply_to: K::Key,
    context: R::Context,
    task: Deliver<S, M, K, R, F>,
    reply: EncodeReply<S, M>,
    message: PhantomData<fn() -> M>,
}

impl<S, M, K, R, F> Proceed<S> for IntoReply<S, M, K, R, F>
where
    S: Route<K> + Route<SpawnApi<F>>,
    K: Receives<R> + GrainInterface<Key: Hash + Send>,
    M: Message,
    R: Outcome<M, Context: Send>,
    F: Future<Output = ()> + 'static,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
{
    fn proceed(self: Box<Self>, silo: &'static S, outcome: Result<Reply, CallError>, _: Owed<S>) {
        let Self {
            reply_to,
            context,
            task,
            reply,
            ..
        } = *self;
        let outcome = outcome.and_then(|reply| Ok(downcast(reply)?));
        let value = (reply_to, context, outcome);
        let started = try_spawn_carrying(
            silo,
            reply.wanted,
            value,
            |(reply_to, context, outcome), underway| {
                task(silo, reply_to, context, outcome, reply, underway)
            },
        );
        if let Err((reply_to, context, outcome)) = started {
            without_task::<S, M, K, R>(silo, reply_to, (context, outcome), reply);
        }
    }

    fn continuation(&self, silo: &'static S) -> Option<Continuation<BufferOf<S>>> {
        continuation_of::<S, M, K, R>(silo, &self.reply_to, &self.context, self.reply.wanted)
    }

    fn wanted(&self) -> Wanted {
        self.reply.wanted
    }
}

/// Where the outcome of a call goes when it crosses silos: message `R` of
/// grain `reply_to` of `K`, with the caller's `context`, encoded.
fn continuation_of<S, M, K, R>(
    silo: &'static S,
    reply_to: &K::Key,
    context: &R::Context,
    wanted: Wanted,
) -> Option<Continuation<BufferOf<S>>>
where
    S: Silo,
    M: Message,
    K: GrainInterface,
    R: Outcome<M>,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
{
    let network = silo.network()?;
    Some(Continuation {
        interface: Fingerprint::interface::<K>(),
        version: K::VERSION,
        key: encode(&network.codec, reply_to, network.frame(silo))?,
        message: Fingerprint::message::<R>(),
        context: encode(&network.codec, context, network.frame(silo))?,
        wanted,
    })
}

pub(super) fn reply_into<S, M, K, R, F>(
    reply_to: K::Key,
    context: R::Context,
    task: Deliver<S, M, K, R, F>,
    reply: EncodeReply<S, M>,
) -> Continue<S>
where
    S: Route<K> + Route<SpawnApi<F>>,
    K: Receives<R> + GrainInterface<Key: Hash + Send>,
    M: Message,
    R: Outcome<M, Context: Send>,
    F: Future<Output = ()> + 'static,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
{
    Box::new(IntoReply::<S, M, K, R, F> {
        reply_to,
        context,
        task,
        reply,
        message: PhantomData,
    })
}

/// [`reply_into`], for a request of which only whether a turn handled it
/// matters, whichever message it is: `M` stands for that message, and its
/// turn's reply is dropped on the silo that ran it. The grain `reply_to` must
/// send its request again when [no acknowledgement](Wanted::Acknowledgement)
/// comes.
pub(crate) fn acknowledged_into<S, M, K, R, F>(
    reply_to: K::Key,
    context: R::Context,
    task: Deliver<S, M, K, R, F>,
) -> Continue<S>
where
    S: Route<K> + Route<SpawnApi<F>>,
    K: Receives<R> + GrainInterface<Key: Hash + Send>,
    M: Message<Reply = Acknowledgement>,
    R: Outcome<M, Context: Send>,
    F: Future<Output = ()> + 'static,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
{
    Box::new(IntoReply::<S, M, K, R, F> {
        reply_to,
        context,
        task,
        reply: EncodeReply::acknowledged(),
        message: PhantomData,
    })
}

/// The frame carrying the outcome of a call to grain `reply_to` of `K`, which
/// lives on another silo, for this silo's ingress to send on: the reply
/// encoded with `reply`, or why there is none; one that cannot be encoded is
/// no reply.
fn outcome_elsewhere<S, M, K, R>(
    silo: &'static S,
    reply_to: &K::Key,
    context: &R::Context,
    outcome: &Result<M::Reply, CallError>,
    reply: EncodeReply<S, M>,
) -> Option<Frame<BufferOf<S>, PeerOf<S>>>
where
    S: Silo,
    M: Message,
    K: GrainInterface,
    R: Outcome<M>,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
{
    let continuation = continuation_of::<S, M, K, R>(silo, reply_to, context, reply.wanted)?;
    let reply = outcome
        .as_ref()
        .map_err(|error| *error)
        .and_then(|replied| {
            silo.network()
                .and_then(|network| (reply.encode)(&network.codec, replied, network.frame(silo)))
                .ok_or(CallError::NoReply)
        });
    let trace = crate::cluster::sender(silo);
    Some(crate::cluster::outcome_frame::<S>(
        continuation,
        reply,
        trace,
    ))
}

/// Hand on the outcome of a call to `to` at once, without a task: into its
/// mailbox when it is pinned here and has room, or else encoded with `reply`
/// to this silo's ingress, which delivers it here or sends it on as it does
/// any frame. When neither takes it, as for a grain that is not pinned on a
/// silo without a network, the silo [hears](Silo::undelivered) of it, unless
/// it is but an [acknowledgement](Wanted::Acknowledgement).
///
/// All of it happens before this returns, and so before the turn that led to
/// the outcome finishes: the silo's drains wait for that turn, and then for
/// what the ingress has queued.
fn without_task<S, M, K, R>(
    silo: &'static S,
    to: K::Key,
    value: (R::Context, Result<M::Reply, CallError>),
    reply: EncodeReply<S, M>,
) where
    S: Route<K>,
    K: Receives<R> + GrainInterface<Key: Hash>,
    M: Message,
    R: Outcome<M>,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
{
    let host = Route::<K>::host(silo);
    let delivered = host.try_deliver(silo, to.clone(), value, |key, value| {
        outcome_of::<S, M, K, R>(reply.wanted, key, value)
    });
    let Err((context, outcome)) = delivered else {
        return;
    };
    let frame = outcome_elsewhere::<S, M, K, R>(silo, &to, &context, &outcome, reply);
    if frame.is_some_and(|frame| crate::cluster::route(silo, frame)) {
        return;
    }
    lose_outcome::<S, M, K, R>(silo, reply.wanted, &outcome, Loss::Refused);
}

/// Tell the silo that it gave up, for `loss`, the `outcome` of a call, on its
/// way as message `R` to a grain of `K`; not of an acknowledgement, which its
/// grain does without.
fn lose_outcome<S, M, K, R>(
    silo: &'static S,
    wanted: Wanted,
    outcome: &Result<M::Reply, CallError>,
    loss: Loss,
) where
    S: Silo,
    M: Message,
    K: GrainInterface,
    R: Outcome<M>,
{
    if wanted == Wanted::Acknowledgement {
        return;
    }
    let kind = match outcome {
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
        trace: crate::cluster::sender(silo),
    };
    let origin = silo.network().map(|network| network.me.clone());
    crate::cluster::lose(silo, header, origin, (Need::Needed, loss), None);
}

/// A task delivering the outcome of a call to `to` on this silo, on the
/// current thread, as message `R` built from `context` and `outcome`; or,
/// when `to` lives on another silo, sending it there encoded.
pub(crate) fn send_local<S, M, K, R>(
    silo: &'static S,
    to: K::Key,
    context: R::Context,
    outcome: Result<M::Reply, CallError>,
    reply: EncodeReply<S, M>,
    underway: Underway<S>,
) -> LocalTask
where
    S: Route<K>,
    K: Receives<R> + GrainInterface<Key: Hash>,
    M: Message,
    R: Outcome<M>,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
{
    #[cfg(feature = "tracing")]
    let span = crate::trace::detached::<K, S>(silo, &to, R::NAME);
    let wanted = underway.wanted();
    let need = need_for(wanted);
    let sent =
        local::forward_to::<K, S, _>(silo, to, (context, outcome), need, move |key, value| {
            outcome_of::<S, M, K, R>(wanted, key, value)
        });
    let sending = async move {
        let (to, context, outcome) = match sent.await {
            Ok(()) => return underway.left(),
            Err(local::Refusal::Remote(_, to, (context, outcome))) => (to, context, outcome),
            Err(
                local::Refusal::Refused((_, outcome))
                | local::Refusal::Full((_, outcome))
                | local::Refusal::Ended((_, outcome)),
            ) => {
                return lose_outcome::<S, M, K, R>(silo, wanted, &outcome, Loss::Refused);
            }
            Err(local::Refusal::Fenced(lapse_in, _, (_, outcome))) => {
                return lose_outcome::<S, M, K, R>(
                    silo,
                    wanted,
                    &outcome,
                    Loss::held_back(lapse_in),
                );
            }
        };
        let Some(frame) = outcome_elsewhere::<S, M, K, R>(silo, &to, &context, &outcome, reply)
        else {
            return lose_outcome::<S, M, K, R>(silo, wanted, &outcome, Loss::Undecodable);
        };
        if local::reroute(silo, frame, Sink::ignore()).await {
            underway.left();
        } else {
            lose_outcome::<S, M, K, R>(silo, wanted, &outcome, Loss::Refused);
        }
    };
    #[cfg(feature = "tracing")]
    let sending = tracing::Instrument::instrument(sending, span);
    Box::pin(sending)
}

/// Whether an outcome waits for a silo that can host its grain: not an
/// [acknowledgement](Wanted::Acknowledgement), which its grain does without.
const fn need_for(wanted: Wanted) -> Need {
    match wanted {
        Wanted::Reply => Need::Needed,
        Wanted::Acknowledgement => Need::Expendable,
    }
}

/// The envelope carrying the outcome in `value` of a request, and the context
/// of its caller, the grain `key`, which wants to learn `wanted` of it.
fn outcome_of<S: Silo, M: Message, K: Receives<R>, R: Outcome<M>>(
    wanted: Wanted,
    key: K::Key,
    value: (R::Context, Result<M::Reply, CallError>),
) -> Envelope<K, S> {
    let sink = match wanted {
        Wanted::Reply => Sink::ignore(),
        Wanted::Acknowledgement => Sink::nobody(),
    };
    Envelope::message(key, R::from(value), sink, None)
}

/// [`send_local`], on any thread.
pub(crate) fn send_shared<S, M, K, R>(
    silo: &'static S,
    to: K::Key,
    context: R::Context,
    outcome: Result<M::Reply, CallError>,
    reply: EncodeReply<S, M>,
    underway: Underway<S>,
) -> SendTask
where
    S: Route<K> + Sync,
    K: Receives<R> + GrainInterface<Key: Hash + Send>,
    M: Message<Reply: Send>,
    R: Outcome<M, Context: Send> + Send,
    CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
    ChannelsOf<S>: SendChannels,
    Envelope<K, S, Mail<K, S>>: Send,
    Envelope<ActivatorApi<K, S, Mail<K, S>>, S>: Send,
    Mailbox<K, S, Mail<K, S>>: Send,
    Mailbox<ActivatorApi<K, S, Mail<K, S>>, S>: Send,
    Resolution<K, S, Mail<K, S>>: Send,
    Resolver<K, S, Mail<K, S>>: Send,
    <S::Binding as Binding>::Sleep: Send,
    ReplySender<S>: Send,
    ReplyReceiver<S>: Send,
{
    #[cfg(feature = "tracing")]
    let span = crate::trace::detached::<K, S>(silo, &to, R::NAME);
    let wanted = underway.wanted();
    let need = need_for(wanted);
    let sent =
        shared::forward_to::<K, S, _>(silo, to, (context, outcome), need, move |key, value| {
            outcome_of::<S, M, K, R>(wanted, key, value)
        });
    let sending = async move {
        let (to, context, outcome) = match sent.await {
            Ok(()) => return underway.left(),
            Err(shared::Refusal::Remote(_, to, (context, outcome))) => (to, context, outcome),
            Err(
                shared::Refusal::Refused((_, outcome))
                | shared::Refusal::Full((_, outcome))
                | shared::Refusal::Ended((_, outcome)),
            ) => {
                return lose_outcome::<S, M, K, R>(silo, wanted, &outcome, Loss::Refused);
            }
            Err(shared::Refusal::Fenced(lapse_in, _, (_, outcome))) => {
                return lose_outcome::<S, M, K, R>(
                    silo,
                    wanted,
                    &outcome,
                    Loss::held_back(lapse_in),
                );
            }
        };
        let Some(frame) = outcome_elsewhere::<S, M, K, R>(silo, &to, &context, &outcome, reply)
        else {
            return lose_outcome::<S, M, K, R>(silo, wanted, &outcome, Loss::Undecodable);
        };
        if shared::reroute(silo, frame, Sink::ignore()).await {
            underway.left();
        } else {
            lose_outcome::<S, M, K, R>(silo, wanted, &outcome, Loss::Refused);
        }
    };
    #[cfg(feature = "tracing")]
    let sending = tracing::Instrument::instrument(sending, span);
    Box::pin(sending)
}

pub(crate) fn downcast<T: 'static>(reply: Reply) -> Result<T, NoReply> {
    reply
        .0
        .downcast::<T>()
        .map(|reply| *reply)
        .map_err(|_mismatch| NoReply)
}
