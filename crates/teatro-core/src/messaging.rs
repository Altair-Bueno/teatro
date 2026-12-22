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
/// through the runtime's own diagnostics, not to business code, which learns
/// only [whether it may still run](Self::error).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Undelivered<M> {
    message: M,
    error: CallError,
}

impl<M> Undelivered<M> {
    /// Hand `message` back to its sender, `error` telling whether it may
    /// have run.
    pub const fn new(message: M, error: CallError) -> Self {
        Self { message, error }
    }

    /// The undelivered message.
    pub const fn message(&self) -> &M {
        &self.message
    }

    /// Whether the message may have run, and nothing about why it came back:
    /// [`CallError::Refused`] when it certainly never did and never will, so
    /// that sending it again cannot run it twice, and
    /// [`CallError::NoReply`] when nobody can tell, as for a one-way message
    /// whose link to another silo never confirmed taking it.
    pub const fn error(&self) -> CallError {
        self.error
    }

    /// Take the undelivered message back.
    pub fn into_message(self) -> M {
        self.message
    }
}

impl<M> fmt::Display for Undelivered<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("message not delivered")
    }
}

impl<M: fmt::Debug> Error for Undelivered<M> {}

/// A call that got no reply: the target turn failed, the reply could not
/// travel back, or nobody knows whether the turn ran.
///
/// It is also what a turn fails with when a call it depended on did, for
/// whatever reason: that turn did start, so whoever called it must not take
/// it for [refused](CallError::Refused).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NoReply;

impl fmt::Display for NoReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("no reply")
    }
}

impl Error for NoReply {}

impl From<CallError> for NoReply {
    fn from(_: CallError) -> Self {
        Self
    }
}

/// A turn that failed may have done something, whatever failed it.
impl From<NoReply> for CallError {
    fn from(_: NoReply) -> Self {
        Self::NoReply
    }
}

/// Why a call has no reply: whether it may have run decides whether its
/// caller can make it again without running it twice.
///
/// Both cases mean the same wherever the grain lives. A call its own silo
/// cannot take comes back as [`Undelivered`], with its message: at once, or,
/// when the grain has no room, once it waited for some until its deadline or
/// the silo's response timeout. One that already left, encoded, for a grain
/// on another silo is reported refused here, without it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CallError {
    /// The call never reached its grain's mailbox and never will: its turn
    /// did not start, so making the call again cannot run it twice. The
    /// grain had no room for it, for example.
    Refused,
    /// The call got no reply, and may have run: its turn failed, its reply
    /// was lost or late, or nobody knows whether it reached its grain. It
    /// is also what a call gets that expired in its grain's mailbox, or
    /// whose silo cannot tell for certain that it was refused. Only a
    /// message that may be handled twice is safe to send again.
    NoReply,
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Refused => "call refused",
            Self::NoReply => "no reply",
        })
    }
}

impl Error for CallError {}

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
/// arrive within the runtime's response timeout, which runs from when the
/// call was made, becomes [`CallError::NoReply`].
///
/// A call handed back as [`Undelivered`] never left and never runs, and
/// neither does one whose reply resolves to [`CallError::Refused`], as when
/// a grain on another silo had no room for it: both are safe to make again.
///
/// Awaiting replies belongs in stateless grains and clients. A stateful grain
/// that awaits a call which cycles back to it waits for the whole timeout;
/// see the crate documentation on call cycles, and prefer [`LocalCallInto`].
pub trait LocalCaller<I: Accepts<M> + GrainInterface<Placement: Remote>, M: Message> {
    /// Future resolving to the reply.
    type Pending: Future<Output = Result<M::Reply, CallError>>;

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
    type Pending: Future<Output = Result<M::Reply, CallError>> + Send;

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
pub trait Outcome<M: Message>:
    Message + From<(Self::Context, Result<M::Reply, CallError>)>
{
    /// What the caller attaches to the call to recognise its outcome, such as
    /// the id of the grain it asked.
    type Context;
}

/// Capability: call grains of interface `I` with message `M` and receive the
/// outcome later, as message `R`, at a grain of interface `J`.
///
/// Nothing waits inside the caller's turn, so the call survives the caller
/// being deactivated or moved, and suits durable queues where a reply may
/// take hours. Failure arrives too, as `R` built from the [`CallError`] with
/// the same context: a call that could not be taken at all comes back as
/// [`Undelivered`] instead, and one taken and given up later arrives as
/// [`CallError::Refused`] when it certainly never ran.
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
