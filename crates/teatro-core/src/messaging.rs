use core::error::Error;
use core::fmt;
use core::future::Future;

use crate::Accepts;
use crate::GrainId;
use crate::GrainInterface;
use crate::Message;
use crate::Receives;
use crate::Remote;

/// A message the framework could not take responsibility for, handed back to
/// its sender so it can be retried or published elsewhere without cloning.
///
/// Why it was not delivered is the framework's concern and is reported
/// through the runtime's own diagnostics, not to business code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Undelivered<M>(M);

impl<M> Undelivered<M> {
    /// Hand `message` back to its sender.
    pub const fn new(message: M) -> Self {
        Self(message)
    }

    /// The undelivered message.
    pub const fn message(&self) -> &M {
        &self.0
    }

    /// Take the undelivered message back.
    pub fn into_message(self) -> M {
        self.0
    }
}

impl<M> fmt::Display for Undelivered<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("message not delivered")
    }
}

impl<M: fmt::Debug> Error for Undelivered<M> {}

/// A call that produced no reply: the target turn failed, or the reply could
/// not travel back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NoReply;

impl fmt::Display for NoReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("no reply")
    }
}

impl Error for NoReply {}

/// Capability: send message `M` one way to grains of interface `I`.
///
/// `Ok` means the framework took responsibility for the message: it reached
/// the target or a durable queue holds it. The envelope carries no reply-to
/// address. Whether `M` is moved, sent to another thread or encoded depends
/// on the transport behind the context, which adds its own bounds on `M`.
pub trait LocalMessenger<I: Accepts<M> + GrainInterface<Placement: Remote>, M: Message> {
    /// Hand `msg` to the framework.
    fn send(&mut self, to: &GrainId<I>, msg: M)
    -> impl Future<Output = Result<(), Undelivered<M>>>;
}

/// [`LocalMessenger`] for work-stealing executors.
pub trait Messenger<I: Accepts<M> + GrainInterface<Placement: Remote>, M: Message> {
    /// Hand `msg` to the framework.
    fn send(
        &mut self,
        to: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send;
}

/// Capability: send message `M` to grains of interface `I` and receive its
/// reply.
///
/// `call` resolves once the framework took responsibility for the message.
/// Awaiting the returned [`Pending`](LocalCaller::Pending) waits for the
/// reply inside the current turn; dropping it ignores the reply. A reply is
/// only sent once the target turn has been saved, and a reply that does not
/// arrive within the runtime's response timeout becomes [`NoReply`].
///
/// Awaiting replies belongs in stateless grains and clients. A stateful grain
/// that awaits a call which cycles back to it waits for the whole timeout;
/// see the crate documentation on call cycles, and prefer [`LocalCallInto`].
pub trait LocalCaller<I: Accepts<M> + GrainInterface<Placement: Remote>, M: Message> {
    /// Future resolving to the reply.
    type Pending: Future<Output = Result<M::Reply, NoReply>>;

    /// Hand `msg` to the framework with a reply-to address.
    fn call(
        &mut self,
        to: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>>;
}

/// [`LocalCaller`] for work-stealing executors.
pub trait Caller<I: Accepts<M> + GrainInterface<Placement: Remote>, M: Message> {
    /// Future resolving to the reply.
    type Pending: Future<Output = Result<M::Reply, NoReply>> + Send;

    /// Hand `msg` to the framework with a reply-to address.
    fn call(
        &mut self,
        to: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> + Send;
}

/// A message that carries the outcome of a call of message `M`, together
/// with the context its caller attached, so it can be handled later in a turn
/// of its own.
///
/// Built with `From` from the context and the outcome. On the wire the two
/// travel separately, each in its own encoding, so the message itself needs
/// no encoding.
pub trait Outcome<M: Message>: Message + From<(Self::Context, Result<M::Reply, NoReply>)> {
    /// What the caller attaches to the call to recognise its outcome, such as
    /// the id of the grain it asked.
    type Context;
}

/// Capability: call grains of interface `I` with message `M` and receive the
/// outcome later, as message `R`, at a grain of interface `J`.
///
/// Nothing waits inside the caller's turn, so the call survives the caller
/// being deactivated or moved, and suits durable queues where a reply may
/// take hours. Failure arrives too, as `R` built from `Err(NoReply)` with the
/// same context.
pub trait LocalCallInto<I, M, J, R>
where
    I: Accepts<M> + GrainInterface<Placement: Remote>,
    M: Message,
    J: Receives<R> + GrainInterface<Placement: Remote>,
    R: Outcome<M>,
{
    /// Hand `msg` to the framework; its outcome will arrive at `reply_to`
    /// together with `context`.
    fn call_into(
        &mut self,
        to: &GrainId<I>,
        msg: M,
        reply_to: &GrainId<J>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<M>>>;
}

/// [`LocalCallInto`] for work-stealing executors.
pub trait CallInto<I, M, J, R>
where
    I: Accepts<M> + GrainInterface<Placement: Remote>,
    M: Message,
    J: Receives<R> + GrainInterface<Placement: Remote>,
    R: Outcome<M>,
{
    /// Hand `msg` to the framework; its outcome will arrive at `reply_to`
    /// together with `context`.
    fn call_into(
        &mut self,
        to: &GrainId<I>,
        msg: M,
        reply_to: &GrainId<J>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send;
}
