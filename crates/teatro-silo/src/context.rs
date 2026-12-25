mod awaiting;
mod client;
mod frames;
mod messaging;
mod outcome;

use alloc::boxed::Box;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

pub use awaiting::Awaiting;
pub(crate) use awaiting::Called;
pub use awaiting::Pending;
pub(crate) use awaiting::ask;
use derive_where::derive_where;
pub use frames::Answering;
pub use frames::Declined;
#[cfg(test)]
pub(crate) use frames::WORDS_AND_REPLY;
pub(crate) use frames::receipt_for_drop_and_decline;
pub(crate) use frames::taken;
#[cfg(test)]
pub(crate) use frames::taken_or_answered;
pub(crate) use outcome::Bringing;
pub(crate) use outcome::acknowledged_into;
pub(crate) use outcome::downcast;
use teatro::Activation;
use teatro::CallError;
use teatro::Clock;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Persist;
use teatro::Persistence;
use teatro::SingleActivation;
use teatro::messaging::Referable;
use teatro::messaging::Reference;
use teatro::runtime::Acknowledgement;
use teatro::runtime::Respond;
use teatro::system::Wanted;

use crate::binding::Binding as _;
use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::Encoded;
use crate::cluster::Replies;
use crate::handle::Held;
use crate::host::Reply;
use crate::host::Sink;

/// Collects the reply of a turn of a grain of interface `I` on silo `S`,
/// holding it until the turn is saved, or until it ends when it skips or
/// defers its save. A reply bound for another silo is encoded as the turn
/// gives it, by the [`Replies`] of the interface's placement, and one nobody
/// [wants](Wanted) is dropped.
pub struct Responder<S: Silo, I: GrainInterface> {
    reply: Option<Reply>,
    wanted: Wanted,
    interface: PhantomData<fn() -> I>,
    /// The silo, whose codec encodes a reply bound for another one.
    wire: Option<Held<S>>,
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
    pub(crate) fn of(silo: &Held<S>, sink: &Sink<S>) -> Self {
        Self {
            reply: None,
            wanted: sink.wanted(),
            interface: PhantomData,
            wire: sink.is_wire().then(|| silo.clone()),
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
        self.reply = match self.wire.as_ref().map(|silo| (silo, silo.network())) {
            None => Some(Reply(Box::new(reply))),
            Some((_, None)) => None,
            Some((silo, Some(network))) => <I::Placement as Replies<S, I, M>>::reply(
                &network.codec,
                &reply,
                silo.config().into(),
            )
            .map(|encoded| Reply(Box::new(Encoded(encoded)))),
        };
    }
}

/// The context of a turn of a grain of interface `I` on silo `S`.
///
/// It offers every capability and messaging trait for which `S` routes the
/// target interface.
pub struct Cx<S: Silo, I: GrainInterface> {
    id: GrainId<I>,
    deadline: Option<Duration>,
    persistence: Persistence,
    silo: Held<S>,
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
    pub(crate) const fn new(silo: Held<S>, id: GrainId<I>, deadline: Option<Duration>) -> Self {
        Self {
            id,
            deadline,
            persistence: Persistence::Save,
            silo,
        }
    }

    /// The context that an activation keeps in `kept`, ready for a turn of the
    /// grain `id`: only the first turn clones the handle of the `silo`.
    pub(crate) fn turn<'a>(
        kept: &'a mut Option<Self>,
        silo: &Held<S>,
        id: GrainId<I>,
        deadline: Option<Duration>,
    ) -> &'a mut Self {
        let silo = match kept.take() {
            Some(before) => before.silo,
            None => silo.clone(),
        };
        kept.insert(Self::new(silo, id, deadline))
    }

    pub(crate) const fn persistence(&self) -> Persistence {
        self.persistence
    }

    /// The instant the message this turn handles stops being worth
    /// handling, if it has one.
    pub(crate) const fn deadline(&self) -> Option<Duration> {
        self.deadline
    }

    /// The grain `key` of the interface `J`, to call it from this turn.
    ///
    /// As [`Client::grain`], for a handler written for one silo. A handler
    /// generic over its context has the same method through its bounds, by
    /// [`GrainContext`](teatro::messaging::GrainContext).
    #[must_use = "a reference sends nothing by itself"]
    pub fn grain<J: Referable>(&mut self, key: impl Into<J::Key>) -> J::Ref<&mut Self>
    where
        S: Route<J>,
    {
        J::refer(Reference::new(GrainId::new(key.into()), self))
    }

    /// The silo running the turn.
    #[must_use]
    pub fn silo(&self) -> &S {
        &self.silo
    }

    /// The silo running the turn, for what borrows nothing of the context, as
    /// while the turn sends through it.
    #[must_use]
    pub const fn share_silo(&self) -> &'static S {
        self.silo.leaked()
    }

    /// The handle of the silo running the turn.
    pub(crate) const fn held(&self) -> &Held<S> {
        &self.silo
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
///
/// Lend it where you can, and clone it for a task that outlives it.
#[derive_where(Clone)]
pub struct Client<S: Silo> {
    silo: Held<S>,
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
        Self {
            silo: Held::of(silo),
        }
    }

    /// A client of the silo that `silo` holds.
    pub(crate) fn of(silo: &Held<S>) -> Self {
        Self { silo: silo.clone() }
    }

    /// The grain `key` of the interface `J`, to call it from outside any
    /// grain.
    ///
    /// The reference has a method for each message, and borrows the client:
    ///
    /// ```
    /// # use teatro::messaging::{CallError, Caller};
    /// # use teatro::placement::Anywhere;
    /// # use teatro_silo::silo::{Client, Route};
    /// #[teatro::interface(name = "doc.lamp", version = 1, key = String, placement = Anywhere)]
    /// trait LampApi {
    ///     fn dim(percent: u8);
    /// }
    ///
    /// async fn dim_desk<S: Route<LampApi>>(client: &Client<S>) -> Result<(), CallError>
    /// where
    ///     for<'a> &'a Client<S>: Caller<LampApi, Dim>,
    /// {
    ///     client.grain::<LampApi>("desk").dim(20).await
    /// }
    /// ```
    ///
    /// The key is anything that converts into that of `J`. An integer literal
    /// needs its suffix, as in `1_u8`: without one it is an `i32`.
    ///
    /// A silo that does not host the interface is a compile error, which names
    /// both:
    ///
    /// ```compile_fail,E0277
    /// # use teatro::placement::Anywhere;
    /// # use teatro_silo::silo::{Client, Route};
    /// # #[teatro::interface(name = "doc.lamp", version = 1, key = String, placement = Anywhere)]
    /// # trait LampApi {
    /// #     fn dim(percent: u8);
    /// # }
    /// #[teatro::interface(name = "doc.fan", version = 1, key = String, placement = Anywhere)]
    /// trait FanApi {}
    ///
    /// fn fan<S: Route<LampApi>>(client: &Client<S>) {
    ///     let _ = client.grain::<FanApi>("desk");
    /// }
    /// ```
    ///
    /// A call borrows its reference, so a future made in one statement with it
    /// can't leave the statement. To spawn the call, clone the client and make
    /// the reference inside:
    /// `async move { client.grain::<LampApi>("desk").dim(20).await }`. That
    /// future is `Send` where the type of the silo is named and it is a shared
    /// one, so it can be spawned on an executor of several threads. Code
    /// generic over a [`SharedRoute`](crate::SharedRoute) can't rely on that: use
    /// [`request`](Self::request), [`request_into`](Self::request_into) or
    /// [`request_blocking`](Self::request_blocking) there. On a local silo, spawn
    /// it with something like tokio's `spawn_local`.
    #[must_use = "a reference sends nothing by itself"]
    pub fn grain<J: Referable>(&self, key: impl Into<J::Key>) -> J::Ref<&Self>
    where
        S: Route<J>,
    {
        J::refer(Reference::new(GrainId::new(key.into()), self))
    }

    /// The handle of its silo.
    pub(crate) const fn held(&self) -> &Held<S> {
        &self.silo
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
