use alloc::boxed::Box;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::pin::Pin;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::future::Either;
use futures_util::future::select;
use teatro::Accepts;
use teatro::Activation;
use teatro::CallError;
use teatro::CallInto;
use teatro::Caller;
use teatro::Capability;
use teatro::Clock;
use teatro::ForKey;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::LocalCallInto;
use teatro::LocalCaller;
use teatro::LocalForKey;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::Message;
use teatro::Messenger;
use teatro::NextTo;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Outcome;
use teatro::Persist;
use teatro::Persistence;
use teatro::Receives;
use teatro::Remote;
use teatro::SingleActivation;
use teatro::Undelivered;
use teatro::runtime::Acknowledgement;
use teatro::runtime::DecodeMail;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::Respond;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::IngressApi;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Loss;
use teatro::system::Receive;
use teatro::system::SpawnApi;
use teatro::system::Undeliverable;
use teatro::system::Wanted;

use crate::activator::ActivatorApi;
use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::Awaits;
use crate::cluster::BufferOf;
use crate::cluster::CallsApi;
use crate::cluster::CodecOf;
use crate::cluster::Encoded;
use crate::cluster::FrameSize;
use crate::cluster::PeerOf;
use crate::cluster::Replies;
use crate::cluster::Sends;
use crate::cluster::encode;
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

/// Collects the reply of a turn of a grain of interface `I` on silo `S`,
/// holding it until the turn is saved, or until it ends when it skips or
/// defers its save. A reply bound for another silo is encoded as the turn
/// gives it, by the [`Replies`] of the interface's placement, and one nobody
/// [wants](Wanted) is dropped.
pub struct Responder<S: Silo, I: GrainInterface> {
    reply: Option<Reply>,
    wire: Option<&'static S>,
    wanted: Wanted,
    interface: PhantomData<fn() -> I>,
}

impl<S: Silo, I: GrainInterface> fmt::Debug for Responder<S, I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Responder")
            .field("replied", &self.reply.is_some())
            .field("wire", &self.wire.is_some())
            .field("wanted", &self.wanted)
            .finish()
    }
}

impl<S: Silo, I: GrainInterface> Responder<S, I> {
    /// A responder for the request whose outcome goes to `sink`.
    pub(crate) fn of(silo: &'static S, sink: &Sink<S>) -> Self {
        Self {
            reply: None,
            wire: sink.is_wire().then_some(silo),
            wanted: sink.wanted(),
            interface: PhantomData,
        }
    }

    /// The outcome of the request, which its turn handled.
    pub(crate) fn take(self) -> Result<Reply, CallError> {
        match self.wanted {
            Wanted::Reply => self.reply.ok_or(CallError::NoReply),
            Wanted::Acknowledgement => Ok(Reply(Box::new(Acknowledgement::Handled))),
        }
    }

    /// The outcome of the request, whose turn failed.
    pub(crate) fn failed(self) -> Result<Reply, CallError> {
        crate::host::failed(self.wanted)
    }
}

impl<S, I, M> Respond<M> for Responder<S, I>
where
    S: Silo,
    I: GrainInterface<Placement: Replies<S, I, M>>,
    M: Message<Reply: Send>,
{
    fn respond(&mut self, reply: M::Reply) {
        if self.wanted == Wanted::Acknowledgement {
            return;
        }
        self.reply = match self.wire.map(|silo| (silo, silo.network())) {
            None => Some(Reply(Box::new(reply))),
            Some((_, None)) => None,
            Some((silo, Some(network))) => <I::Placement as Replies<S, I, M>>::reply(
                &network.codec,
                &reply,
                network.frame(silo),
            )
            .map(|encoded| Reply(Box::new(Encoded(encoded)))),
        };
    }
}

/// The context of a turn of a grain of interface `I` on silo `S`.
///
/// It offers every capability and messaging trait for which `S` routes the
/// target interface, in both their local and `Send` variants.
pub struct Cx<S: Silo, I: GrainInterface> {
    silo: &'static S,
    id: GrainId<I>,
    deadline: Option<Duration>,
    persistence: Persistence,
}

impl<S: Silo, I: GrainInterface> fmt::Debug for Cx<S, I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cx")
            .field("id", &self.id)
            .field("deadline", &self.deadline)
            .field("persistence", &self.persistence)
            .finish_non_exhaustive()
    }
}

impl<S: Silo, I: GrainInterface> Cx<S, I> {
    pub(crate) const fn new(silo: &'static S, id: GrainId<I>, deadline: Option<Duration>) -> Self {
        Self {
            silo,
            id,
            deadline,
            persistence: Persistence::Save,
        }
    }

    pub(crate) const fn persistence(&self) -> Persistence {
        self.persistence
    }

    /// The instant the message this turn handles stops being worth
    /// handling, if it has one.
    pub(crate) const fn deadline(&self) -> Option<Duration> {
        self.deadline
    }

    /// The silo running the turn.
    #[must_use]
    pub const fn silo(&self) -> &'static S {
        self.silo
    }
}

impl<S: Silo, I: GrainInterface> Activation for Cx<S, I> {
    type Interface = I;

    fn id(&self) -> &GrainId<I> {
        &self.id
    }
}

impl<S: Silo, I: GrainInterface<Placement: SingleActivation>> Persist for Cx<S, I> {
    fn persist(&mut self, persistence: Persistence) {
        self.persistence = persistence;
    }
}

impl<S: Silo + Clock, I: GrainInterface> Clock for Cx<S, I> {
    type Instant = S::Instant;

    fn now(&self) -> S::Instant {
        self.silo.now()
    }
}

/// Code outside any grain calling into the silo, such as an HTTP handler or
/// a test. It implements the messaging traits but not
/// [`Activation`](teatro::Activation).
#[derive_where(Clone, Copy)]
pub struct Client<S: Silo> {
    silo: &'static S,
}

impl<S: Silo> fmt::Debug for Client<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Client")
    }
}

impl<S: Silo> Client<S> {
    /// A client of `silo`.
    #[must_use]
    pub const fn new(silo: &'static S) -> Self {
        Self { silo }
    }

    pub(crate) const fn silo(self) -> &'static S {
        self.silo
    }
}

/// The earlier of `inherited` and the expiry of a message of type `M` sent
/// now.
pub(crate) fn deadline_of<S: Silo, M: Message>(
    silo: &S,
    inherited: Option<Duration>,
) -> Option<Duration> {
    let own = M::TTL.map(|ttl| silo.binding().now().saturating_add(ttl));
    match (own, inherited) {
        (Some(own), Some(inherited)) => Some(own.min(inherited)),
        (own, inherited) => own.or(inherited),
    }
}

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
    const fn replied<J: GrainInterface<Placement: Replies<S, J, M>>>() -> Self {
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

/// Builds the task delivering the outcome of a [`CallInto`] to grain
/// `reply_to` of `K`, from the caller's context and the callee's reply.
type Deliver<S, M, K, R, F> = fn(
    &'static S,
    <K as GrainInterface>::Key,
    <R as Outcome<M>>::Context,
    Result<<M as Message>::Reply, CallError>,
    EncodeReply<S, M>,
    Underway<S>,
) -> F;

/// The continuation of a [`CallInto`]: the outcome of the call becomes a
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

fn reply_into<S, M, K, R, F>(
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
    let delivered = host.try_deliver(silo, to.clone(), value, outcome_of::<S, M, K, R>);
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
    crate::cluster::lose(silo, header, origin, loss, None);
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
    let sent =
        local::forward_to::<K, S, _>(silo, to, (context, outcome), None, outcome_of::<S, M, K, R>);
    let wanted = underway.wanted();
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
            Err(local::Refusal::Fenced(_, _, (_, outcome))) => {
                return lose_outcome::<S, M, K, R>(silo, wanted, &outcome, Loss::Fenced);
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

/// The envelope carrying the outcome built from `context` and `outcome` to
/// grain `key`.
fn outcome_of<S: Silo, M: Message, K: Receives<R>, R: Outcome<M>>(
    key: K::Key,
    (context, outcome): (R::Context, Result<M::Reply, CallError>),
) -> Envelope<K, S> {
    let outcome = R::from((context, outcome));
    Envelope::message(key, outcome, Sink::ignore(), None)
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
    let sent =
        shared::forward_to::<K, S, _>(silo, to, (context, outcome), None, outcome_of::<S, M, K, R>);
    let wanted = underway.wanted();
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
            Err(shared::Refusal::Fenced(_, _, (_, outcome))) => {
                return lose_outcome::<S, M, K, R>(silo, wanted, &outcome, Loss::Fenced);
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

/// A reply being awaited, resolving to [`CallError::NoReply`] once the
/// silo's response timeout passed since the call was made, however much of
/// it the call spent waiting for room.
pub struct Awaiting<S: Silo, T> {
    silo: &'static S,
    receiver: ReplyReceiver<S>,
    until: Duration,
    reply: PhantomData<fn() -> T>,
    #[cfg(feature = "tracing")]
    call: tracing::Span,
}

impl<S: Silo, T> fmt::Debug for Awaiting<S, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Awaiting")
    }
}

impl<S: Silo, T: 'static> Awaiting<S, T> {
    /// A reply awaited for the silo's response timeout from now on.
    pub(crate) fn new(silo: &'static S, receiver: ReplyReceiver<S>) -> Self {
        Self::ending(silo, receiver, local::until(silo, None))
    }

    /// A reply awaited until `until`.
    pub(crate) const fn ending(
        silo: &'static S,
        receiver: ReplyReceiver<S>,
        until: Duration,
    ) -> Self {
        Self {
            silo,
            receiver,
            until,
            reply: PhantomData,
            #[cfg(feature = "tracing")]
            call: tracing::Span::none(),
        }
    }

    /// [`ending`](Self::ending), for a call whose span is the current one
    /// and lasts until the reply.
    pub(crate) fn called(silo: &'static S, receiver: ReplyReceiver<S>, until: Duration) -> Self {
        Self {
            #[cfg(feature = "tracing")]
            call: tracing::Span::current(),
            ..Self::ending(silo, receiver, until)
        }
    }

    /// Wait for the reply, until the response timeout passed since the call
    /// was made. A reply that is already here is returned even later.
    ///
    /// # Errors
    ///
    /// [`CallError::Refused`] when the call was given up and never ran, as
    /// when a grain on another silo had no room for it until the response
    /// timeout passed, or it expired before its turn. [`CallError::NoReply`]
    /// when the turn failed, the reply was lost, the response timeout passed
    /// while the call was on its way to its grain or there, or nobody knows
    /// whether the call ran.
    pub async fn reply(self) -> Result<T, CallError> {
        let reply = self.outcome().await?;
        downcast::<T>(reply).map_err(|NoReply| CallError::NoReply)
    }

    /// Wait until the grain answered, whatever its reply.
    pub(crate) async fn answered(self) -> Result<(), CallError> {
        self.outcome().await.map(drop)
    }

    async fn outcome(mut self) -> Result<Reply, CallError> {
        let wait = self.until.saturating_sub(self.silo.binding().now());
        let lapsed = pin!(self.silo.binding().sleep(wait));
        let reply = select(ChannelsOf::<S>::recv(&mut self.receiver), lapsed).await;
        let reply = match reply {
            Either::Left((reply, _)) => reply,
            Either::Right(_) if timed_out(self.silo, self.until).await => {
                ChannelsOf::<S>::try_recv(&mut self.receiver)
            }
            Either::Right(_) => None,
        };
        let reply = reply.unwrap_or(Err(CallError::NoReply));
        #[cfg(feature = "tracing")]
        self.call.record(
            "outcome",
            match reply {
                Ok(_) => "ok",
                Err(CallError::Refused) => "refused",
                Err(CallError::NoReply) => "no reply",
            },
        );
        reply
    }
}

/// Whether the calls to other silos given up by `until`, when their caller
/// stops waiting, heard how they ended: the calls grain knows whether each may
/// have run. Without a network, or when that grain has no room to be asked, as
/// on a binding that bounds its mailbox, nobody can tell.
async fn timed_out<S: Silo>(silo: &'static S, until: Duration) -> bool {
    let (answer, mut answered) = ChannelsOf::<S>::channel(Capacity::ONE);
    let asked = silo.network().is_some_and(|network| {
        let msg = crate::cluster::TimeOut { at: until };
        let asking = network.calls.try_deliver(silo, (), msg, |key, msg| {
            Envelope::new(key, msg.into(), Sink::awaiting(answer), None)
        });
        asking.is_ok()
    });
    asked && ChannelsOf::<S>::recv(&mut answered).await.is_some()
}

async fn ask<S: Silo, T: 'static, M>(
    awaiting: impl Future<Output = Result<Awaiting<S, T>, Undelivered<M>>>,
) -> Result<T, CallError> {
    match awaiting.await {
        Ok(awaiting) => awaiting.reply().await,
        Err(undelivered) => Err(undelivered.error()),
    }
}

/// Future of a reply awaited through [`LocalCaller`].
pub type LocalPending<T> = Pin<Box<dyn Future<Output = Result<T, CallError>>>>;

/// Future of a reply awaited through [`Caller`].
pub type SendPending<T> = Pin<Box<dyn Future<Output = Result<T, CallError>> + Send>>;

macro_rules! messaging {
    ($ty:ident [$($param:ident),*], $deadline:expr) => {
        impl<S, $($param,)* J, M> LocalMessenger<J, M> for $ty<S, $($param),*>
        where
            S: Route<J>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M>, Key: Hash>,
            M: Message,
        {
            fn send(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> {
                local::send::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg)
            }
        }

        impl<S, $($param,)* J, M> Messenger<J, M> for $ty<S, $($param),*>
        where
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M>, Key: Hash>,
            M: Message + Send,
            S: Route<J> + Sync,
            ChannelsOf<S>: SendChannels,
            J::Key: Send,
            Envelope<J, S, Mail<J, S>>: Send,
            Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
            Mailbox<J, S, Mail<J, S>>: Send,
            Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
            <S::Binding as Binding>::Sleep: Send,
            ReplySender<S>: Send,
            ReplyReceiver<S>: Send,
            Mailbox<CallsApi<S>, S>: Send,
            Envelope<CallsApi<S>, S>: Send,
            Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
            Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        {
            fn send(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send {
                shared::send::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg)
            }
        }

        impl<S, $($param,)* J, M> LocalCaller<J, M> for $ty<S, $($param),*>
        where
            S: Route<J>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M> + Awaits<S, J, M>, Key: Hash>,
            M: Message<Reply: Send>,
        {
            type Pending = LocalPending<M::Reply>;

            fn call(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> {
                let called = local::call::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg);
                async move {
                    called
                        .await
                        .map(|awaiting| -> Self::Pending { Box::pin(awaiting.reply()) })
                }
            }
        }

        impl<S, $($param,)* J, M> Caller<J, M> for $ty<S, $($param),*>
        where
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M> + Awaits<S, J, M>, Key: Hash>,
            M: Message<Reply: Send> + Send,
            ReplyReceiver<S>: Send,
            S: Route<J> + Sync,
            ChannelsOf<S>: SendChannels,
            J::Key: Send,
            Envelope<J, S, Mail<J, S>>: Send,
            Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
            Mailbox<J, S, Mail<J, S>>: Send,
            Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
            <S::Binding as Binding>::Sleep: Send,
            ReplySender<S>: Send,
            ReplyReceiver<S>: Send,
            Mailbox<CallsApi<S>, S>: Send,
            Envelope<CallsApi<S>, S>: Send,
            Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
            Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        {
            type Pending = SendPending<M::Reply>;

            fn call(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> + Send {
                let called = shared::call::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg);
                async move {
                    called
                        .await
                        .map(|awaiting| -> Self::Pending { Box::pin(awaiting.reply()) })
                }
            }
        }

        impl<S, $($param,)* J, M, K, R> LocalCallInto<J, M, K, R> for $ty<S, $($param),*>
        where
            S: Route<J> + Route<K> + Route<SpawnApi<LocalTask>>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M> + Replies<S, J, M>, Key: Hash>,
            K: Receives<R> + GrainInterface<Placement: Remote, Key: Hash + Send>,
            M: Message,
            R: Outcome<M, Context: Send>,
            CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
        {
            fn call_into(
                &mut self,
                to: &GrainId<J>,
                msg: M,
                reply_to: &GrainId<K>,
                context: R::Context,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> {
                let then = reply_into::<S, M, K, R, LocalTask>(
                    reply_to.key().clone(),
                    context,
                    send_local::<S, M, K, R>,
                    EncodeReply::replied::<J>(),
                );
                local::call_then::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg, then)
            }
        }

        impl<S, $($param,)* J, M, K, R> CallInto<J, M, K, R> for $ty<S, $($param),*>
        where
            S: Route<K> + Route<SpawnApi<SendTask>>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M> + Replies<S, J, M>, Key: Hash>,
            K: Receives<R> + GrainInterface<Placement: Remote, Key: Hash + Send>,
            M: Message<Reply: Send> + Send,
            R: Outcome<M, Context: Send> + Send,
            CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
            Envelope<K, S, Mail<K, S>>: Send,
            Envelope<ActivatorApi<K, S, Mail<K, S>>, S>: Send,
            Mailbox<K, S, Mail<K, S>>: Send,
            Mailbox<ActivatorApi<K, S, Mail<K, S>>, S>: Send,
            Resolution<K, S, Mail<K, S>>: Send,
            Resolver<K, S, Mail<K, S>>: Send,
            S: Route<J> + Sync,
            ChannelsOf<S>: SendChannels,
            J::Key: Send,
            Envelope<J, S, Mail<J, S>>: Send,
            Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
            Mailbox<J, S, Mail<J, S>>: Send,
            Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
            <S::Binding as Binding>::Sleep: Send,
            ReplySender<S>: Send,
            ReplyReceiver<S>: Send,
            Mailbox<CallsApi<S>, S>: Send,
            Envelope<CallsApi<S>, S>: Send,
            Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
            Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        {
            fn call_into(
                &mut self,
                to: &GrainId<J>,
                msg: M,
                reply_to: &GrainId<K>,
                context: R::Context,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send {
                let then = reply_into::<S, M, K, R, SendTask>(
                    reply_to.key().clone(),
                    context,
                    send_shared::<S, M, K, R>,
                    EncodeReply::replied::<J>(),
                );
                shared::call_then::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg, then)
            }
        }
    };
}

messaging!(Cx[I], |cx: &Self| cx.deadline);
messaging!(Client [], |_: &Self| None);

impl<S, I, C, M> LocalOnSilo<C, M> for Cx<S, I>
where
    S: Route<C>,
    I: GrainInterface,
    C: Capability<Key: Hash> + Accepts<M>,
    M: Message<Reply: Send>,
{
    fn call_local(
        &mut self,
        key: &C::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> {
        ask(local::call::<S, C, M>(
            self.silo,
            self.deadline,
            key.clone(),
            msg,
        ))
    }
}

impl<S, I, C, M> OnSilo<C, M> for Cx<S, I>
where
    I: GrainInterface,
    C: Capability<Key: Hash> + Accepts<M>,
    M: Message<Reply: Send> + Send,
    S: Route<C> + Sync,
    ChannelsOf<S>: SendChannels,
    C::Key: Send,
    Envelope<C, S, Mail<C, S>>: Send,
    Envelope<ActivatorApi<C, S, Mail<C, S>>, S>: Send,
    Mailbox<C, S, Mail<C, S>>: Send,
    Mailbox<ActivatorApi<C, S, Mail<C, S>>, S>: Send,
    Resolution<C, S, Mail<C, S>>: Send,
    Resolver<C, S, Mail<C, S>>: Send,
    <S::Binding as Binding>::Sleep: Send,
    ReplySender<S>: Send,
    ReplyReceiver<S>: Send,
    Mailbox<CallsApi<S>, S>: Send,
    Envelope<CallsApi<S>, S>: Send,
    Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
{
    fn call_local(
        &mut self,
        key: &C::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send {
        ask(shared::call::<S, C, M>(
            self.silo,
            self.deadline,
            key.clone(),
            msg,
        ))
    }
}

impl<S, I, C, M> LocalForKey<C, M> for Cx<S, I>
where
    S: Route<C>,
    I: GrainInterface<Placement = NextTo<C>>,
    C: Capability<Key = I::Key> + Accepts<M>,
    C::Key: Hash,
    M: Message<Reply: Send>,
{
    fn call_colocated(&mut self, msg: M) -> impl Future<Output = Result<M::Reply, CallError>> {
        ask(local::call::<S, C, M>(
            self.silo,
            self.deadline,
            self.id.key().clone(),
            msg,
        ))
    }
}

impl<S, I, C, M> ForKey<C, M> for Cx<S, I>
where
    I: GrainInterface<Placement = NextTo<C>>,
    C: Capability<Key = I::Key> + Accepts<M>,
    C::Key: Hash,
    M: Message<Reply: Send> + Send,
    S: Route<C> + Sync,
    ChannelsOf<S>: SendChannels,
    C::Key: Send,
    Envelope<C, S, Mail<C, S>>: Send,
    Envelope<ActivatorApi<C, S, Mail<C, S>>, S>: Send,
    Mailbox<C, S, Mail<C, S>>: Send,
    Mailbox<ActivatorApi<C, S, Mail<C, S>>, S>: Send,
    Resolution<C, S, Mail<C, S>>: Send,
    Resolver<C, S, Mail<C, S>>: Send,
    <S::Binding as Binding>::Sleep: Send,
    ReplySender<S>: Send,
    ReplyReceiver<S>: Send,
    Mailbox<CallsApi<S>, S>: Send,
    Envelope<CallsApi<S>, S>: Send,
    Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
{
    fn call_colocated(
        &mut self,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send {
        ask(shared::call::<S, C, M>(
            self.silo,
            self.deadline,
            self.id.key().clone(),
            msg,
        ))
    }
}

/// Queue `msg` with `sink` for the grain `key` of `J`, only if it lives on
/// this silo, waiting while its mailbox is full and `deadline` allows.
macro_rules! to_this_silo {
    ($flavor:ident, $grains:ty, $silo:ident, $key:ident, $msg:ident, $sink:expr, $deadline:ident) => {
        $flavor::deliver::<$grains, S, _>(
            $silo,
            $key,
            ($msg, $sink),
            $deadline,
            |key, (msg, sink)| Envelope::message(key, msg, sink, $deadline),
        )
        .await
        .map_err(|(msg, _sink)| Undelivered::new(msg, CallError::Refused))
    };
}

impl<S: Silo> Client<S> {
    /// Send `msg` one way to `to`, waiting while its mailbox is full, as a
    /// future that stays on the current thread.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it: no grain serves `to`
    /// here, or its mailbox closed or stayed full until the response
    /// timeout; and when the link to another silo never confirmed taking
    /// it, although `msg` may then still arrive, which
    /// [`Undelivered::error`] tells.
    pub fn post_local<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + use<S, J, M>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M>>,
        M: Message,
    {
        local::send::<S, J, M>(self.silo, None, to.key().clone(), msg)
    }

    /// Queue an already built request for `to`, waiting while its mailbox
    /// is full, as a future that stays on the current thread.
    ///
    /// # Errors
    ///
    /// Hands `request` back when the silo cannot take it.
    pub fn deliver_local<J>(
        &self,
        to: &GrainId<J>,
        request: J::Request,
    ) -> impl Future<Output = Result<(), J::Request>> + use<S, J>
    where
        S: Route<J>,
        J: GrainInterface<Key: Hash>,
    {
        local::deliver::<J, S, _>(self.silo, to.key().clone(), request, None, ignored)
    }

    /// [`deliver_local`](Self::deliver_local), for a call: hand `msg` to `to`
    /// only if the grain lives on this silo, and never to another one. One
    /// response timeout from when the future is first polled covers the wait
    /// for room and the reply.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it, as when another silo
    /// holds the grain: the call never runs.
    pub fn deliver_call_local<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<Awaiting<S, M::Reply>, Undelivered<M>>> + use<S, J, M>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Awaits<S, J, M>>,
        M: Message<Reply: Send>,
    {
        let (silo, key) = (self.silo, to.key().clone());
        async move {
            let (sink, awaiting, deadline) = calling::<S, J, M>(silo);
            to_this_silo!(local, J, silo, key, msg, sink, deadline)?;
            Ok(awaiting)
        }
    }

    /// [`deliver_call_local`](Self::deliver_call_local), one way: it too
    /// reaches only a grain on this silo. `msg` expires after its
    /// [`TTL`](Message::TTL), which also bounds the wait for room.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it, as when another silo
    /// holds the grain.
    pub fn deliver_post_local<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + use<S, J, M>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash>,
        M: Message,
    {
        let (silo, key) = (self.silo, to.key().clone());
        async move {
            let deadline = deadline_of::<S, M>(silo, None);
            to_this_silo!(local, J, silo, key, msg, Sink::ignore(), deadline)
        }
    }

    /// [`deliver_local`](Self::deliver_local), for a request already in
    /// what grains of `J` take on this silo, such as a message of another
    /// interface the grain implements.
    ///
    /// # Errors
    ///
    /// Hands `request` back when the silo cannot take it.
    pub fn deliver_mail_local<J>(
        &self,
        to: &GrainId<J>,
        request: Mail<J, S>,
    ) -> impl Future<Output = Result<(), Mail<J, S>>> + use<S, J>
    where
        S: Route<J>,
        J: GrainInterface<Key: Hash>,
    {
        local::deliver_mail::<J, S>(self.silo, to.key().clone(), request, None)
    }

    /// Call `to` with `msg`, also reaching capabilities and other interfaces
    /// grains cannot message directly, waiting while its mailbox is full, as
    /// a future that stays on the current thread. The call is made when the
    /// future is first polled, and from then on one response timeout covers
    /// that wait and the reply.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it: the call never runs.
    /// One that may have left resolves to [`CallError::NoReply`] instead.
    pub fn request_local<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<Awaiting<S, M::Reply>, Undelivered<M>>> + use<S, J, M>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
        M: Message<Reply: Send>,
    {
        local::call::<S, J, M>(self.silo, None, to.key().clone(), msg)
    }

    /// [`post_local`](Self::post_local), as a future that moves between
    /// threads.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it.
    pub fn post<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send + use<S, J, M>
    where
        J: Receives<M>,
        M: Message + Send,
        S: Route<J> + Sync,
        J: GrainInterface<Key: Hash + Send, Placement: Sends<S, J, M>>,
        ChannelsOf<S>: SendChannels,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Mailbox<J, S, Mail<J, S>>: Send,
        Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    {
        shared::send::<S, J, M>(self.silo, None, to.key().clone(), msg)
    }

    /// [`deliver_local`](Self::deliver_local), as a future that moves
    /// between threads.
    ///
    /// # Errors
    ///
    /// Hands `request` back when the silo cannot take it.
    pub fn deliver<J>(
        &self,
        to: &GrainId<J>,
        request: J::Request,
    ) -> impl Future<Output = Result<(), J::Request>> + Send + use<S, J>
    where
        J::Request: Send,
        S: Route<J> + Sync,
        J: GrainInterface<Key: Hash + Send>,
        ChannelsOf<S>: SendChannels,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Mailbox<J, S, Mail<J, S>>: Send,
        Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
    {
        shared::deliver::<J, S, _>(self.silo, to.key().clone(), request, None, ignored)
    }

    /// [`deliver_call_local`](Self::deliver_call_local), as a future that
    /// moves between threads.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it.
    pub fn deliver_call<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<Awaiting<S, M::Reply>, Undelivered<M>>> + Send + use<S, J, M>
    where
        J: Receives<M>,
        M: Message<Reply: Send> + Send,
        S: Route<J> + Sync,
        J: GrainInterface<Key: Hash + Send, Placement: Awaits<S, J, M>>,
        ChannelsOf<S>: SendChannels,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Mailbox<J, S, Mail<J, S>>: Send,
        Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
    {
        let (silo, key) = (self.silo, to.key().clone());
        async move {
            let (sink, awaiting, deadline) = calling::<S, J, M>(silo);
            to_this_silo!(shared, J, silo, key, msg, sink, deadline)?;
            Ok(awaiting)
        }
    }

    /// [`deliver_post_local`](Self::deliver_post_local), as a future that
    /// moves between threads.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it.
    pub fn deliver_post<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send + use<S, J, M>
    where
        J: Receives<M>,
        M: Message + Send,
        S: Route<J> + Sync,
        J: GrainInterface<Key: Hash + Send>,
        ChannelsOf<S>: SendChannels,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Mailbox<J, S, Mail<J, S>>: Send,
        Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
    {
        let (silo, key) = (self.silo, to.key().clone());
        async move {
            let deadline = deadline_of::<S, M>(silo, None);
            to_this_silo!(shared, J, silo, key, msg, Sink::ignore(), deadline)
        }
    }

    /// [`deliver_mail_local`](Self::deliver_mail_local), as a future that
    /// moves between threads.
    ///
    /// # Errors
    ///
    /// Hands `request` back when the silo cannot take it.
    pub fn deliver_mail<J>(
        &self,
        to: &GrainId<J>,
        request: Mail<J, S>,
    ) -> impl Future<Output = Result<(), Mail<J, S>>> + Send + use<S, J>
    where
        Mail<J, S>: Send,
        S: Route<J> + Sync,
        J: GrainInterface<Key: Hash + Send>,
        ChannelsOf<S>: SendChannels,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Mailbox<J, S, Mail<J, S>>: Send,
        Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
    {
        shared::deliver_mail::<J, S>(self.silo, to.key().clone(), request, None)
    }

    /// [`request_local`](Self::request_local), as a future that moves
    /// between threads.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it.
    pub fn request<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<Awaiting<S, M::Reply>, Undelivered<M>>> + Send + use<S, J, M>
    where
        J: Receives<M>,
        M: Message<Reply: Send> + Send,
        ReplyReceiver<S>: Send,
        S: Route<J> + Sync,
        J: GrainInterface<Key: Hash + Send, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
        ChannelsOf<S>: SendChannels,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Mailbox<J, S, Mail<J, S>>: Send,
        Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    {
        shared::call::<S, J, M>(self.silo, None, to.key().clone(), msg)
    }

    /// Deliver message `M`, stored encoded as `payload`, such as a
    /// reminder's, to `to`. A silo routing `J` to a grain that implements
    /// other interfaces too decodes it into what the grain takes, so `M` may
    /// belong to any of them; the silo that holds the grain receives it as
    /// stored. Resolves once the grain answered, as a future that stays on
    /// the current thread.
    ///
    /// # Errors
    ///
    /// [`CallError::Refused`] when this silo's route of `J` does not decode
    /// `M`, or it reached no grain and never will. [`CallError::NoReply`]
    /// when the turn failed, the response timeout elapsed first, or nobody
    /// knows whether it reached the grain.
    pub fn request_encoded_local<J, M>(
        &self,
        to: &GrainId<J>,
        payload: BufferOf<S>,
    ) -> impl Future<Output = Result<(), CallError>> + use<S, J, M>
    where
        S: Route<J, Implements: DecodeMail<CodecOf<S>>>,
        J: GrainInterface<Key: Hash>,
        M: Message,
        CodecOf<S>: Encode<J::Key>,
    {
        let called = local::call_encoded::<S, J, M>(self.silo, to.key().clone(), payload);
        async move { called.await?.answered().await }
    }

    /// [`request_encoded_local`](Self::request_encoded_local), as a future
    /// that moves between threads.
    ///
    /// # Errors
    ///
    /// As [`request_encoded_local`](Self::request_encoded_local).
    pub fn request_encoded<J, M>(
        &self,
        to: &GrainId<J>,
        payload: BufferOf<S>,
    ) -> impl Future<Output = Result<(), CallError>> + Send + use<S, J, M>
    where
        S: Route<J, Implements: DecodeMail<CodecOf<S>>> + Sync,
        J: GrainInterface<Key: Hash + Send>,
        M: Message,
        CodecOf<S>: Encode<J::Key>,
        Mail<J, S>: Send,
        ReplyReceiver<S>: Send,
        ChannelsOf<S>: SendChannels,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Mailbox<J, S, Mail<J, S>>: Send,
        Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    {
        let called = shared::call_encoded::<S, J, M>(self.silo, to.key().clone(), payload);
        async move { called.await?.answered().await }
    }
}

/// The silo did not take a frame from a peer. The peer learns why, as the
/// link's [`Fate`](teatro::system::Fate).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Declined {
    /// It cannot take the frame, which certainly reached no mailbox: no
    /// grain here serves its key, no activation could be started, or its
    /// ingress had no room for a call as that arrived; or its ingress or the
    /// grain had no room for any other frame until its deadline or the
    /// response timeout. The peer learns the frame was
    /// [declined](teatro::system::Fate::Declined).
    Busy,
    /// The mailbox of the grain that a call is for is open and has no room,
    /// or had none for an offered call until its
    /// [leave](teatro::system::Header::leave) ended:
    /// the call was certainly not queued. The peer learns that the grain is
    /// [full](teatro::system::Fate::Full), and keeps the call until it is its
    /// turn to be offered to the grain, or its time runs out.
    Full,
    /// The silo is fenced and claims nothing until it renewed its lease;
    /// its claims lapse this long from now, when another silo may take the
    /// grain over. Zero when no silo hosts the grain because of a drain
    /// instead. The peer learns it is
    /// [fenced](teatro::system::Fate::Fenced) and sends the frame again
    /// once the claims lapsed.
    Fenced(Duration),
    /// Nobody can tell whether the silo took it: the task that was to
    /// deliver it ended without a word, as when the silo's executor is gone,
    /// so it may have reached its grain or another silo. The peer learns that
    /// its fate is [unknown](teatro::system::Fate::Unknown), and never sends
    /// it again.
    Unknown,
}

/// The instant a frame with `header` received now on `silo` stops being
/// worth delivering.
fn deadline_of_frame<S: Silo>(silo: &S, header: &Header) -> Option<Duration> {
    header
        .ttl
        .map(|ttl| silo.binding().now().saturating_add(ttl))
}

/// Where the silo tells whether it took a frame: room for both the word of a
/// task that drops its receipt, and of the ingress, which then says why.
pub(crate) fn receipt_for_drop_and_decline<S: Silo>() -> (ReplySender<S>, ReplyReceiver<S>) {
    ChannelsOf::<S>::channel(Capacity::from_const(2))
}

/// Whether the sender of a frame waiting on `receipt`, a `call` or not,
/// learnt that the silo took it. When the task delivering the frame ended
/// without telling, and nobody else says why, it may have reached its grain:
/// nobody can tell of a one-way frame, and the caller of a call hears that
/// from the silo itself.
pub(crate) async fn taken<S: Silo>(
    mut receipt: ReplyReceiver<S>,
    call: bool,
) -> Result<(), Declined> {
    loop {
        match ChannelsOf::<S>::recv(&mut receipt).await {
            Some(Ok(reply)) => {
                return reply
                    .0
                    .downcast::<Declined>()
                    .map_or(Ok(()), |declined| Err(*declined));
            }
            Some(Err(_)) => {}
            None if call => return Ok(()),
            None => return Err(Declined::Unknown),
        }
    }
}

macro_rules! links_side {
    (
        $receive:ident, $settle:ident, $settle_answered:ident, $flavor:ident,
        [$($send:tt)*], [$($bounds:tt)*], [$($settles:tt)*]
    ) => {
        impl<S: Silo> Client<S> {
            /// Hand a frame a link read from `from` to the silo's ingress
            /// grain, and wait until the silo took it: until the mailbox of
            /// the grain it is for holds it, or the silo answers for it from
            /// now on, as before it sends it on to the silo that holds the
            /// grain, or when it reports it undelivered.
            /// While the ingress or that grain has no room, a call is declined
            /// at once, unless it comes with
            /// [leave](teatro::system::Header::leave) to wait for room at the
            /// grain, and any other frame waits until its deadline or the
            /// response timeout, in a queue of the silo, which a drain waits
            /// for: dropping the future does not take it back. Links call it
            /// from the task that reads their transport, one per frame, and
            /// answer the peer once it returns.
            ///
            /// # Errors
            ///
            /// [`Declined::Busy`] when the silo cannot take the frame: it has
            /// no network, does not host the grain or could not start it, its
            /// ingress was full, for a call, or its ingress or the grain
            /// stayed full until the deadline of any other frame or the
            /// response timeout. [`Declined::Full`] when the grain had no
            /// room for a call, at once or until its leave ended: the peer then
            /// keeps the call for its next turn. When it gives a frame up, the
            /// peer reports it refused, and tells whoever waits for the reply
            /// or the outcome of a call that it never ran, which this silo
            /// does not, so a link that lost this answer must not say so
            /// itself.
            /// [`Declined::Unknown`] when nobody can tell whether the silo
            /// took a frame that is no call.
            /// [`Declined::Fenced`] when the silo is fenced and
            /// claims the grain no more: the peer then sends the frame
            /// again once the silo's claims lapsed. With a duration of zero,
            /// no silo is known to host the grain because of a drain: the
            /// peer then sends the frame again until a silo does, or the
            /// frame's deadline passed.
            pub fn $receive(
                &self,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
            ) -> impl Future<Output = Result<(), Declined>> $($send)* + use<S>
            where
                $($bounds)*
            {
                let silo = self.silo;
                let deadline = deadline_of_frame(silo, &frame.header);
                let call = matches!(frame.header.kind, Kind::Call(_));
                let (sender, receipt) = receipt_for_drop_and_decline::<S>();
                let until = $flavor::until(silo, deadline);
                let queued = $flavor::admit(silo, from, frame, sender, until);
                async move {
                    if !queued.await {
                        return Err(Declined::Busy);
                    }
                    taken::<S>(receipt, call).await
                }
            }

            /// Tell the silo how `frame`, which its link to `to` took
            /// `elapsed` ago, fared there. Every link calls it once for
            /// each frame it took, once the peer answered or never will:
            /// the request that frame carried gives its place among those
            /// on their way to `to` to the next one, and the silo hears
            /// what [`Fate::aftermath`](teatro::system::Fate::aftermath)
            /// says it must. It does not wait until a request to be sent
            /// again was. A one-way request or an outcome keeps its place
            /// until the silo heard all that, so that a drain of the silo
            /// misses none, and so does a call that was offered to a full grain
            /// with its turn, which goes to the next call for that grain.
            ///
            /// A link whose peer's answer brought the outcome of the request
            /// calls [`settle_answered`](Self::settle_answered) instead.
            pub fn $settle(
                &self,
                to: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                fate: teatro::system::Fate,
                elapsed: Duration,
            ) -> impl Future<Output = ()> $($send)* + use<S>
            where
                $($bounds)*
                $($settles)*
            {
                let silo = self.silo;
                let kind = frame.header.kind;
                let boarded = crate::cluster::boards(silo, kind).then(|| {
                    let outcome = crate::cluster::is_outcome(kind);
                    crate::cluster::Berth { peer: to.clone(), outcome }
                });
                let mut frame = frame;
                let origin = frame.peer.as_ref().or_else(|| silo.network().map(|network| &network.me));
                let turn = origin.and_then(|origin| crate::cluster::turn_of(silo, &frame.header, origin));
                let retried = match fate {
                    teatro::system::Fate::Fenced(_) | teatro::system::Fate::Unreachable | teatro::system::Fate::Gone => true,
                    teatro::system::Fate::Full => frame.header.waits.is_none(),
                    teatro::system::Fate::Arrived | teatro::system::Fate::Declined | teatro::system::Fate::Unknown => false,
                };
                if retried && crate::cluster::for_grain(frame.header.kind) {
                    frame.header.ttl = frame.header.ttl.or(Some(silo.config().response_timeout));
                }
                let aftermath = silo.network().map(|network| {
                    let empty = BufferOf::<S>::from(alloc::vec::Vec::new());
                    fate.aftermath(network.me.clone(), to, frame, empty, elapsed)
                });
                async move {
                    let returned = aftermath
                        .as_ref()
                        .is_some_and(|aftermath| aftermath.retry.is_some() || aftermath.lost.is_some());
                    let _given_back_last =
                        boarded.map(|berth| crate::delivery::Place::settling(silo, berth, returned));
                    let mut turn = turn;
                    let Some(teatro::system::Aftermath { forget, unanswered, lost, retry }) = aftermath else {
                        return;
                    };
                    if let Some((from, frame, wait, loss)) = retry {
                        $flavor::retry(silo, from, frame, wait, loss).await;
                        // The turn comes back as the calls grain hears of the
                        // call.
                        if let Some(turn) = turn.take() {
                            turn.hand();
                        }
                    }
                    if let Some((from, frame)) = forget {
                        let _ingress_gone = $flavor::aside(silo, None, Receive { from, frame }, |msg| {
                            Envelope::internal((), msg.into())
                        })
                        .await;
                    }
                    if let Some((origin, frame)) = unanswered {
                        $flavor::unanswered(silo, origin, frame).await;
                    }
                    if let Some(lost) = lost {
                        crate::cluster::lose(silo, lost.header, lost.origin, lost.loss, None);
                    }
                    if let Some(turn) = turn.filter(|_| fate == teatro::system::Fate::Unknown) {
                        turn.lose();
                    }
                }
            }

            /// [`settle`](Self::settle) a one-way request that the peer `to`
            /// took, and whose answer brought `outcome`, the frame for the
            /// grain that made the request, and hand that to the silo. The
            /// request gives its place to the next one as soon as the outcome
            /// has one among outcomes, while the outcome may wait for room in
            /// its grain's mailbox: the turn that makes that room may be
            /// waiting to send another request. A drain of the silo waits for
            /// the one and then for the other. An
            /// outcome that the silo cannot take now, as while it is fenced, is
            /// sent to the grain again, or reported lost.
            pub fn $settle_answered(
                &self,
                to: PeerOf<S>,
                outcome: Frame<BufferOf<S>, PeerOf<S>>,
            ) -> impl Future<Output = ()> $($send)* + use<S>
            where
                $($bounds)*
                $($settles)*
            {
                let client = Client::new(self.silo);
                async move {
                    let place = $flavor::turn(client.silo, to.clone()).await;
                    let received = client.$receive(to.clone(), outcome.clone()).await;
                    let fate = match received {
                        Ok(()) => return drop(place),
                        Err(Declined::Fenced(lapse_in)) => teatro::system::Fate::Fenced(lapse_in),
                        Err(Declined::Busy) => teatro::system::Fate::Declined,
                        Err(Declined::Full) => teatro::system::Fate::Full,
                        Err(Declined::Unknown) => teatro::system::Fate::Unknown,
                    };
                    let _given_back_as_it_settles = place.hand();
                    // No time passed since the outcome got here.
                    client.$settle(to, outcome, fate, Duration::ZERO).await;
                }
            }
        }
    };
}

links_side!(
    receive_local,
    settle_local,
    settle_answered_local,
    local,
    [],
    [],
    []
);

links_side!(
    receive,
    settle,
    settle_answered,
    shared,
    [+ Send],
    [
        S: Sync,
        ChannelsOf<S>: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Mailbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
    ],
    [
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ]
);

impl<S: Silo> Client<S> {
    /// Tell the silo of a frame a link took but could not carry, as
    /// [`Silo::undelivered`] hears of it.
    pub fn undelivered(&self, undeliverable: &Undeliverable<PeerOf<S>>) {
        let Undeliverable {
            header,
            origin,
            loss,
        } = undeliverable;
        crate::cluster::lose(self.silo, *header, origin.clone(), *loss, None);
    }
}

/// Where the outcome of a call of `J` with `M` made now goes, its reply to
/// await, and the instant the call expires, if it does.
fn calling<S, J, M>(silo: &'static S) -> (Sink<S>, Awaiting<S, M::Reply>, Option<Duration>)
where
    S: Silo,
    J: GrainInterface<Placement: Awaits<S, J, M>>,
    M: Message<Reply: Send>,
{
    let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
    let ends = local::until(silo, None);
    let sink = Sink::calling(sender, crate::cluster::decoder::<S, J, M>(), ends);
    let awaiting = Awaiting::ending(silo, receiver, ends);
    (sink, awaiting, deadline_of::<S, M>(silo, None))
}

/// A request nobody awaits the outcome of.
fn ignored<I: GrainInterface, S: Silo>(key: I::Key, request: I::Request) -> Envelope<I, S> {
    Envelope::request(key, request, None)
}
