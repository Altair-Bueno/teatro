//! Messages between grains: how to send them, and what a failure means.
//!
//! A grain sends through its context, and code outside any grain through a
//! client. Both give a [reference](Reference) to a grain, by its interface and
//! key, with a method for each message a caller may send. To call a grain and
//! wait for its reply, write
//! `cx.grain::<LampApi>(1_u8).lit().await?`. Do so in stateless grains and in
//! clients, but [not in a write turn](#waiting-for-a-reply) of another grain.
//!
//! | You want                         | Use                                                            |
//! | -------------------------------- | -------------------------------------------------------------- |
//! | to wait for the reply            | [the message's method](#waiting-for-a-reply) of the reference  |
//! | to wait for it later, or never   | [`request`](#waiting-for-a-reply) of the reference             |
//! | to tell a grain something        | [`post`](#sending-one-way) of the reference                    |
//! | its reply as a message, later on | [`call_into`](#getting-the-outcome-later) of [`LocalCallInto`] |
//! | to do work that holds its thread | [`blocking`](#work-that-holds-its-thread) of [`LocalBlocking`] |
//!
//! See [`GrainContext::grain`] for the key, and [`Referable`] for the type of
//! the reference.
//!
//! A handler names the interface and the message in the bound on its context:
//! [`LocalCaller`] to wait for the reply, and [`LocalMessenger`] to send one
//! way, as in `C: LocalMessenger<LampApi, Switch>`. A reference is built on
//! these two.
//!
//! [`Caller`], [`Messenger`] and [`CallInto`] are the same with `Send` futures,
//! for grains that run on several threads. A context bounded by them gives no
//! reference yet. Use their methods, which take a [`GrainId`]:
//! `cx.call(&GrainId::new(1), Lit).await` gives the future of the reply, and
//! `cx.send(&GrainId::new(1), Switch { on }).await` sends one way.
//!
//! A grain that serves only its own silo, such as a bus, is reached by
//! reference from the grains of that silo: see
//! [capabilities](crate::placement#capabilities). A client has no such
//! reference, and asks it with its `request_local`.
//!
//! # Waiting for a reply
//!
//! The method of a message, such as `cx.grain::<LampApi>(1_u8).lit().await`,
//! hands the message over and awaits the reply. To do the two apart,
//! `request` takes the message and gives a future of the reply once teatro has
//! taken charge of it. Await it in the same turn, or drop it to ignore the
//! reply. The reply leaves once the turn of the other grain is over and its
//! state is saved, unless that turn [chose otherwise](crate::persistence). The
//! page of [stateless grains](crate::grain#stateless-grains) has an example.
//!
//! Wait for other grains in stateless grains and in clients, not in a write
//! turn of a virtual or pinned grain. A [capability](crate::placement#capabilities)
//! is the exception: it never waits for the grains it serves, so no circle of
//! calls closes through it. A write turn holds its grain until it ends, so:
//!
//! - Every other message to the grain waits as well.
//! - A call that comes back to the grain cannot be let in. Both wait until the
//!   response timeout, and the caller hears [`CallError::NoReply`].
//!
//! The response timeout is `SiloConfig::response_timeout` of teatro-silo, 30
//! seconds by default. It runs from when the call was made, so its wait for
//! room in a full mailbox counts.
//!
//! # Work that holds its thread
//!
//! A turn that computes for long, or reads a file, holds its thread, and with
//! it the other grains there. Hand such work to `blocking` as a closure, and
//! await its value. The silo must host the pool that runs it, `local::blocking`
//! or `shared::blocking` of teatro-silo. What the closure needs moves into it.
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, Stateless};
//! # use teatro::placement::Worker;
//! # #[teatro::interface(name = "doc.sums", version = 1, key = (), placement = Worker)]
//! # pub trait SumsApi {
//! #     #[query]
//! #     fn sum(up_to: u64) -> u64;
//! # }
//! # impl Grain for Sums { type Interface = SumsApi; type Error = NoReply; }
//! # impl Stateless for Sums {}
//! use teatro::grain::LocalQuery;
//! use teatro::messaging::{LocalBlocking, NoReply};
//!
//! #[derive(Default, LocalDispatch)]
//! pub struct Sums;
//!
//! impl<C: LocalBlocking> LocalQuery<Sum, C> for Sums {
//!     async fn query(&self, Sum { up_to }: Sum, cx: &mut C) -> Result<u64, NoReply> {
//!         let sum = cx.blocking(move || (0..up_to).sum()).await?;
//!         Ok(sum)
//!     }
//! }
//! ```
//!
//! - **The limit** on how much runs at once is `PoolConfig::members` of the
//!   pool, and `PoolConfig::mailbox` how much may queue behind that. While the
//!   mailbox is full, `blocking` waits for room, for the response timeout at
//!   most, and then fails with [`Refusal::Full`].
//! - **No timeout** applies once the work is queued, though whoever called the
//!   grain waits no longer for that. If the message that the turn handles has a
//!   [time to live](Message::TTL), work still queued when that passed never
//!   runs, and fails with [`Refusal::Other`].
//! - **It can wait for ever** if the closure itself waits for other work of the
//!   same pool while all members do so, or if nothing drives the silo's
//!   executor any more.
//! - **It cannot be cancelled.** Dropping the future of work that is queued or
//!   running only ignores its value.
//! - **A panic** in the closure is [`CallError::NoReply`] for its caller where
//!   the executor catches it, as tokio does. Elsewhere it is a panic in a
//!   grain, which ends the process.
//! - **A drain** of the silo waits for the turn that awaits the work, and so
//!   for the work, as long as it waits for any turn of that kind of grain: for
//!   a virtual grain until the window passes, and for the others, and for work
//!   of a client, without a window only while something ends within each
//!   response timeout.
//! - **On embassy it runs on the same thread**, as with any binding of
//!   teatro-silo that keeps the provided `Binding::block`. Nothing warns of it.
//!   Until the closure returns, it holds up every grain and timer of that
//!   executor, and the renewals of the silo's lease: a silo in a cluster can
//!   lose its lease that way. Keep such work shorter than the lease, or cut it
//!   into pieces.
//!
//! # Sending one way
//!
//! `post` returns once teatro has taken charge of the message: `Ok` means that
//! it reached the mailbox of its grain, was taken by the link, the connection
//! to another silo, or is kept by a
//! [persistent channel](crate::persistence#persistent-channels). It does not
//! mean that it was handled, and the sender does not hear if that fails. If the
//! message is lost before its turn, the silo that gave it up hears of it in
//! `Silo::undelivered` of teatro-silo, unless a crash took it or a drain was
//! cut short while it still waited to be sent again.
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, Virtual};
//! # use teatro::placement::Anywhere;
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # pub trait LampApi {
//! #     fn switch(on: bool);
//! # }
//! # #[teatro::interface(name = "doc.button", version = 1, key = u8, placement = Anywhere)]
//! # pub trait ButtonApi {
//! #     fn press();
//! # }
//! # impl Grain for Button { type Interface = ButtonApi; type Error = NoReply; }
//! # impl Virtual for Button {}
//! use teatro::grain::LocalHandle;
//! use teatro::messaging::{LocalMessenger, NoReply};
//!
//! #[derive(Default, LocalDispatch)]
//! pub struct Button {
//!     on: bool,
//! }
//!
//! impl<C: LocalMessenger<LampApi, Switch>> LocalHandle<Press, C> for Button {
//!     async fn handle(&mut self, _: Press, cx: &mut C) -> Result<(), NoReply> {
//!         let on = !self.on;
//!         cx.grain::<LampApi>(1_u8)
//!             .post(Switch { on })
//!             .await
//!             .map_err(|_undelivered| NoReply)?;
//!         self.on = on;
//!         Ok(())
//!     }
//! }
//! ```
//!
//! # Getting the outcome later
//!
//! With `call_into` the outcome of a call arrives as a message of its own, at
//! the grain you name. No turn waits for it. The call goes on when its caller
//! is deactivated or moves, so it suits a device that takes hours to answer.
//!
//! Declare the message in the interface that gets it, with `#[outcome(..)]`,
//! and implement [`Outcome`] and [`From`] for it. It has two arguments: a
//! context, which you attach to the call to recognise its outcome, and the
//! result.
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::interface;
//! # use teatro::placement::Anywhere;
//! # #[interface(name = "doc.meter", version = 1, key = u8, placement = Anywhere)]
//! # pub trait MeterApi {
//! #     #[query]
//! #     fn power() -> u32;
//! # }
//! # impl Grain for Panel { type Interface = PanelApi; type Error = NoReply; }
//! # impl Virtual for Panel {}
//! use teatro::grain::{Activation, Grain, GrainId, LocalHandle, Virtual};
//! use teatro::messaging::{CallError, LocalCallInto, NoReply, Outcome};
//!
//! #[interface(name = "doc.panel", version = 1, key = u8, placement = Anywhere)]
//! pub trait PanelApi {
//!     fn refresh(meter: u8);
//!     // The outcome of the call `Power`, whose reply is a `u32`.
//!     #[outcome(Power)]
//!     fn measured(meter: u8, watts: Result<u32, CallError>);
//! }
//!
//! // What the caller attaches to recognise the outcome: the key of the meter.
//! impl Outcome<Power> for Measured {
//!     type Context = u8;
//! }
//!
//! impl From<(u8, Result<u32, CallError>)> for Measured {
//!     fn from((meter, watts): (u8, Result<u32, CallError>)) -> Self {
//!         Self { meter, watts }
//!     }
//! }
//!
//! #[derive(Default, LocalDispatch)]
//! pub struct Panel {
//!     last: Option<(u8, u32)>,
//! }
//!
//! impl<C> LocalHandle<Refresh, C> for Panel
//! where
//!     C: Activation<Interface = PanelApi> + LocalCallInto<MeterApi, Power, PanelApi, Measured>,
//! {
//!     async fn handle(&mut self, Refresh { meter }: Refresh, cx: &mut C) -> Result<(), NoReply> {
//!         let me = cx.id().clone();
//!         cx.call_into(&GrainId::new(meter), Power, &me, meter)
//!             .await
//!             .map_err(|_undelivered| NoReply)
//!     }
//! }
//!
//! impl<C> LocalHandle<Measured, C> for Panel {
//!     async fn handle(&mut self, outcome: Measured, _: &mut C) -> Result<(), NoReply> {
//!         let Measured { meter, watts } = outcome;
//!         if let Ok(watts) = watts {
//!             self.last = Some((meter, watts));
//!         }
//!         Ok(())
//!     }
//! }
//! ```
//!
//! Do not count on exactly one outcome:
//!
//! - **None** arrives if a silo that holds the call or its outcome crashes, if
//!   the outcome is lost on its way to another silo, or if the grain that waits
//!   for it cannot take it in time, as when its mailbox stays full. A grain
//!   that must not wait for ever sets a reminder.
//! - **Two** can arrive if a connection broke. The first is
//!   [`CallError::NoReply`], as the silo cannot tell whether the call reached
//!   its grain. The second has the same context, and says what became of it:
//!   its reply, or another [`CallError`].
//!
//! # What a failure means
//!
//! You learn whether a message may have run. Of one that did not, a
//! [`Refusal`] can say that the reason was a grain without room, and
//! [`Refusal::Other`] does not rule that out. `Silo::undelivered` tells the
//! silo why a one-way message was lost.
//!
//! | You get                | It ran                                | What to do                              |
//! | ---------------------- | ------------------------------------- | --------------------------------------- |
//! | [`CallError::Refused`] | no, nor will it                       | send it again if it still matters       |
//! | [`CallError::NoReply`] | perhaps                               | send it again only if twice is harmless |
//! | [`Undelivered`]        | see its [`error`](Undelivered::error) | the same; it holds the message          |
//!
//! To decide whether to send it again, ask [`CallError::never_ran`] instead of
//! comparing with one value: it holds whatever the [`Refusal`] says. A
//! [`Refusal::Full`] adds that waiting before sending again helps.
//!
//! [`Undelivered`] can come at once, or after a wait: for room at the grain,
//! for a silo to host it during a drain, or for the link to another silo to
//! answer. Together these waits last up to the response timeout, counted from
//! when the message was sent, and the turn that sends waits with them. With
//! `call` and `request` its error is [`CallError::Refused`]. The method of a
//! message gives that error alone, without the message: use `request` to get
//! it back. With `send`, `post` and `call_into` it can be
//! [`CallError::NoReply`]: the link to another silo never said whether it took
//! the message, and may still deliver it.
//!
//! A message that must take effect once although it is sent twice needs an id
//! of your own, by which its receiver recognises it.
//!
//! Whether it may have run is told the same wherever the grain lives, but it
//! is the word of the silo that hosts it. A silo outside your cluster may claim
//! that it refused a call which ran. Why it was refused is told only as far as
//! whoever carries the answer says it.
//!
//! In a handler, turn a failed call into the failure of the turn: `?` makes a
//! [`NoReply`] of a [`CallError`]. It is never passed on as `Refused`, since
//! the turn that made the call did run.
//!
//! # Clients
//!
//! Code outside any grain, such as an HTTP handler, calls grains through a
//! client, `teatro_silo::Client`. Such a context has the messaging traits but
//! not [`Activation`](crate::grain::Activation). A client has no address, so
//! nothing can be sent to it: to get messages pushed, host a grain and
//! subscribe it to a topic.

use core::error::Error;
use core::fmt;
use core::future::Future;

use crate::grain::Accepts;
use crate::grain::GrainId;
use crate::grain::GrainInterface;
use crate::grain::Message;
use crate::grain::Receives;
use crate::placement::Remote;
pub use crate::reference::GrainContext;
pub use crate::reference::Referable;
pub use crate::reference::Reference;

/// A message that teatro could not take charge of, handed back to its sender.
///
/// Send it again or put it elsewhere, without a clone. [`error`](Self::error)
/// says whether it may have run; why it came back is in the diagnostics of the
/// silo. See [what a failure means](crate::messaging#what-a-failure-means).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Undelivered<M> {
    message: M,
    error: CallError,
}

impl<M> Undelivered<M> {
    /// Hand `message` back to its sender. `error` says whether it may have run.
    pub const fn new(message: M, error: CallError) -> Self {
        Self { message, error }
    }

    /// The message that came back.
    pub const fn message(&self) -> &M {
        &self.message
    }

    /// Whether the message may have run.
    ///
    /// [`CallError::Refused`] means that it did not and never will, and
    /// [`CallError::never_ran`] says whether this is one.
    /// [`CallError::NoReply`] means that nobody can tell, as when the link to
    /// another silo never said whether it took a one-way message.
    pub const fn error(&self) -> CallError {
        self.error
    }

    /// Take the message back.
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

/// The error of a turn that failed because a call it needed did.
///
/// It fits [`Grain::Error`](crate::grain::Grain::Error) when callers need no
/// more, and `?` makes one of a [`CallError`]. It does not say whether the call
/// was refused: the turn itself ran, so its caller must not take it for
/// [refused](CallError::Refused).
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

/// Why a call has no reply: whether it may have run.
///
/// This decides whether you can make the call again without running it twice.
/// See [what a failure means](crate::messaging#what-a-failure-means).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CallError {
    /// The call never ran and never will, so it is safe to make it again. For
    /// example, its grain had no room, no silo could host it, or it expired
    /// before its turn.
    Refused(Refusal),
    /// The call may have run. Its turn failed, its reply was lost or late, or
    /// nobody can tell whether it reached its grain. In doubt it is this one.
    /// Make the call again only if it may run twice.
    NoReply,
}

impl CallError {
    /// Whether the call certainly never ran and never will, whatever refused
    /// it. This is what decides whether it is safe to make it again.
    #[must_use]
    pub const fn never_ran(self) -> bool {
        matches!(self, Self::Refused(_))
    }
}

/// Why a call was [refused](CallError::Refused). Either way it never ran and
/// never will.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Refusal {
    /// The grain, or the persistent channel that keeps its messages, had no
    /// room for it until the sender's time ran out. Waiting before sending
    /// again helps.
    Full,
    /// Anything else, which includes that nobody said that it was for want of
    /// room, as of a full ingress or executor of a peer, or of an older peer.
    Other,
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Refused(Refusal::Full) => "call refused: no room",
            Self::Refused(Refusal::Other) => "call refused",
            Self::NoReply => "no reply",
        })
    }
}

impl Error for CallError {}

/// Context: send message `M` to grains of interface `I`, without a reply.
///
/// See [sending one way](crate::messaging#sending-one-way). [`Messenger`] is
/// the same with `Send` futures.
pub trait LocalMessenger<I: Accepts<M> + GrainInterface<Placement: Remote>, M: Message>:
    GrainContext
{
    /// Send `msg`. `Ok` means that teatro has taken charge of it, not that it
    /// was handled.
    fn send(&mut self, to: &GrainId<I>, msg: M)
    -> impl Future<Output = Result<(), Undelivered<M>>>;
}

/// [`LocalMessenger`] with `Send` futures, for an executor of several threads.
pub trait Messenger<I: Accepts<M> + GrainInterface<Placement: Remote>, M: Message> {
    /// Send `msg`, as [`LocalMessenger::send`].
    fn send(
        &mut self,
        to: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send;
}

/// Context: send message `M` to grains of interface `I` and get its reply.
///
/// Where to wait for it:
/// [waiting for a reply](crate::messaging#waiting-for-a-reply). [`Caller`] is
/// the same with `Send` futures.
pub trait LocalCaller<I: Accepts<M> + GrainInterface<Placement: Remote>, M: Message>:
    GrainContext
{
    /// The future of the reply. It gives [`CallError::NoReply`] if none arrived
    /// by the response timeout. Drop it to ignore the reply.
    type Pending: Future<Output = Result<M::Reply, CallError>>;

    /// Send `msg`, and get a future of its reply once teatro has taken charge
    /// of it.
    fn call(
        &mut self,
        to: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>>;
}

/// [`LocalCaller`] with `Send` futures, for an executor of several threads.
pub trait Caller<I: Accepts<M> + GrainInterface<Placement: Remote>, M: Message> {
    /// The future of the reply, as [`LocalCaller::Pending`].
    type Pending: Future<Output = Result<M::Reply, CallError>> + Send;

    /// Send `msg` and get a future of its reply, as [`LocalCaller::call`].
    fn call(
        &mut self,
        to: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> + Send;
}

/// A message that carries the outcome of a call of message `M`.
///
/// `#[outcome(M)]` in an interface declares one. It is built with `From`, from
/// the context its caller attached and the result. The two cross silos apart,
/// so the message itself needs no encoding. See
/// [getting the outcome later](crate::messaging#getting-the-outcome-later).
pub trait Outcome<M: Message>:
    Message + From<(Self::Context, Result<M::Reply, CallError>)>
{
    /// What the caller attaches to recognise the outcome, such as the key of
    /// the grain it asked.
    type Context;
}

/// Context: call grains of interface `I` with message `M`, and get the outcome
/// as message `R` at a grain of interface `J`.
///
/// No turn waits for it. A failure arrives as well, but sometimes nothing
/// does, and after [`CallError::NoReply`] a second outcome can follow: see
/// [getting the outcome later](crate::messaging#getting-the-outcome-later).
/// [`CallInto`] is the same with `Send` futures.
pub trait LocalCallInto<I, M, J, R>
where
    I: Accepts<M> + GrainInterface<Placement: Remote>,
    M: Message,
    J: Receives<R> + GrainInterface<Placement: Remote>,
    R: Outcome<M>,
{
    /// Send `msg` to `to`. Its outcome goes to `reply_to`, with `context`. If
    /// teatro cannot take charge of the call it comes back as [`Undelivered`]:
    /// an outcome then follows only if the [error](Undelivered::error) is
    /// [`CallError::NoReply`], and perhaps not even then.
    fn call_into(
        &mut self,
        to: &GrainId<I>,
        msg: M,
        reply_to: &GrainId<J>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<M>>>;
}

/// [`LocalCallInto`] with `Send` futures, for an executor of several threads.
pub trait CallInto<I, M, J, R>
where
    I: Accepts<M> + GrainInterface<Placement: Remote>,
    M: Message,
    J: Receives<R> + GrainInterface<Placement: Remote>,
    R: Outcome<M>,
{
    /// Send `msg` to `to`, and its outcome to `reply_to`, as
    /// [`LocalCallInto::call_into`].
    fn call_into(
        &mut self,
        to: &GrainId<I>,
        msg: M,
        reply_to: &GrainId<J>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send;
}

/// Context: do work that holds its thread, away from the grains where the
/// silo's executor can.
///
/// See [work that holds its thread](crate::messaging#work-that-holds-its-thread),
/// also for what it holds up on embassy. [`Blocking`] is the same with `Send`
/// futures.
pub trait LocalBlocking {
    /// Run `work` once the silo has room for it, and give its value.
    ///
    /// On a silo of several threads a virtual grain cannot hand over a
    /// `Box<dyn FnOnce()>`, nor a closure that holds one: rustc then says that
    /// an "implementation of `Send` is not general enough" for the grain's
    /// task. Put the box in a struct with a method that takes `self` and calls
    /// it, and hand over `move || work.run()`. A closure that calls the field,
    /// as `move || (work.0)()`, holds the box alone and fails as before.
    ///
    /// # Errors
    ///
    /// [`CallError::Refused`] when it never ran, with [`Refusal::Full`] when
    /// the silo had no room for it in time. [`CallError::NoReply`] when it gave
    /// no value and may have run, as when it panicked.
    fn blocking<T, W>(&mut self, work: W) -> impl Future<Output = Result<T, CallError>>
    where
        T: Send + 'static,
        W: FnOnce() -> T + Send + 'static;
}

/// [`LocalBlocking`] with `Send` futures, for an executor of several threads.
pub trait Blocking {
    /// Run `work`, as [`LocalBlocking::blocking`].
    ///
    /// # Errors
    ///
    /// As [`LocalBlocking::blocking`].
    fn blocking<T, W>(&mut self, work: W) -> impl Future<Output = Result<T, CallError>> + Send
    where
        T: Send + 'static,
        W: FnOnce() -> T + Send + 'static;
}
